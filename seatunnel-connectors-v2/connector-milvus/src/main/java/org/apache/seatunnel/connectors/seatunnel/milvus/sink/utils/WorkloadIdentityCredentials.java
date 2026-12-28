package org.apache.seatunnel.connectors.seatunnel.milvus.sink.utils;

import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectionErrorCode;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectorException;
import org.apache.seatunnel.connectors.seatunnel.milvus.external.dto.StageBucket;

import org.w3c.dom.Document;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.UserDelegationKey;
import com.azure.storage.blob.sas.BlobContainerSasPermission;
import com.azure.storage.blob.sas.BlobServiceSasSignatureValues;
import com.azure.storage.common.sas.SasProtocol;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import io.minio.credentials.Credentials;
import io.minio.credentials.Jwt;
import io.minio.credentials.Provider;
import io.minio.credentials.WebIdentityProvider;
import lombok.ToString;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;

import javax.xml.parsers.DocumentBuilderFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Bridges the workload identity of the cluster the writer runs in into object-storage access, so
 * migrations never have to handle static access keys:
 *
 * <ul>
 *   <li>AWS write path: {@link #awsWebIdentityProvider(String)} hands the bulk writer a minio
 *       {@link WebIdentityProvider} that exchanges the pod's IRSA token (AWS_ROLE_ARN /
 *       AWS_WEB_IDENTITY_TOKEN_FILE) for session credentials and refreshes them automatically
 *       before expiry, so long-running jobs never hit an expired session.
 *   <li>AWS import path: {@link #assumeAwsRoleWithWebIdentity(String, Integer)} mints one session
 *       triple that is forwarded to the control plane, whose environment sits outside the
 *       identity's trust boundary. Its lifetime is fixed at mint time, so the caller passes it
 *       explicitly (the stage bucket config handed down by the control plane); absent means 1h, the
 *       IAM role default that stock roles accept.
 *   <li>GCP: {@link #fetchGcpAccessToken()} fetches an OAuth2 access token from the GKE metadata
 *       server for the import path; the write path uses the bulk writer's self-refreshing GCP
 *       provider instead.
 *   <li>Azure: the writer uses DefaultAzureCredential; the import path mints a read/list user
 *       delegation SAS for the target container using the same pod identity.
 * </ul>
 */
@Slf4j
public class WorkloadIdentityCredentials {

    private static final int HTTP_TIMEOUT_MS = 10_000;
    private static final String GCP_TOKEN_URL =
            "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";
    private static final String DEFAULT_ALI_STS_ENDPOINT = "https://sts.aliyuncs.com";
    private static final String DEFAULT_TC_STS_ENDPOINT = "https://sts.tencentcloudapi.com";
    private static final Duration PROVIDER_REFRESH_BUFFER = Duration.ofMinutes(5);
    private static final Duration FALLBACK_SESSION_TTL = Duration.ofMinutes(30);
    // 1h matches the IAM role default MaxSessionDuration, so stock BYOC roles work
    // unmodified; raise via the stage bucket config only when the target role allows a
    // longer MaxSessionDuration
    public static final int DEFAULT_AWS_SESSION_DURATION_SECONDS = 3600;

    @Value
    public static class AwsSessionCredentials {
        @ToString.Exclude String accessKey;
        @ToString.Exclude String secretKey;
        @ToString.Exclude String sessionToken;
        String expiration;
    }

    @Value
    public static class AzureSasCredentials {
        String accountName;
        @ToString.Exclude String sasToken;
    }

    @Value
    private static class AwsWebIdentityEnv {
        String roleArn;
        String tokenFile;
        String sessionName;
        String stsEndpoint;
    }

    @Value
    static class AliWebIdentityEnv {
        String roleArn;
        String oidcProviderArn;
        String tokenFile;
        String sessionName;
        String stsEndpoint;
    }

    @Value
    static class TcWebIdentityEnv {
        String region;
        String providerId;
        String roleArn;
        String tokenFile;
        String sessionName;
        String stsEndpoint;
    }

    static final class RefreshingSessionProvider implements Provider {
        private final Supplier<AwsSessionCredentials> fetcher;
        private final Supplier<Instant> clock;
        private Credentials cached;
        private Instant expiresAt;

        RefreshingSessionProvider(Supplier<AwsSessionCredentials> fetcher) {
            this(fetcher, Instant::now);
        }

        RefreshingSessionProvider(
                Supplier<AwsSessionCredentials> fetcher, Supplier<Instant> clock) {
            this.fetcher = fetcher;
            this.clock = clock;
        }

        @Override
        public synchronized Credentials fetch() {
            Instant now = clock.get();
            if (cached != null
                    && expiresAt != null
                    && now.plus(PROVIDER_REFRESH_BUFFER).isBefore(expiresAt)) {
                return cached;
            }
            AwsSessionCredentials fresh = fetcher.get();
            cached =
                    new Credentials(
                            fresh.getAccessKey(),
                            fresh.getSecretKey(),
                            fresh.getSessionToken(),
                            null);
            expiresAt = parseExpiration(fresh.getExpiration(), now);
            return cached;
        }

        private static Instant parseExpiration(String expiration, Instant now) {
            if (!isEmpty(expiration)) {
                try {
                    return Instant.parse(expiration);
                } catch (Exception ignored) {
                    // Fall back to a conservative TTL when STS omits or formats expiration
                    // unexpectedly.
                }
            }
            return now.plus(FALLBACK_SESSION_TTL);
        }
    }

    /**
     * Builds the self-refreshing credentials provider for the bulk writer's S3 client.
     * DurationSeconds is deliberately omitted from the STS request (jwt expiry 0 plus a null
     * durationSeconds), so STS grants the role's default session duration and every customer role
     * works regardless of its MaxSessionDuration; the provider re-assumes the role before each
     * session expires.
     */
    public static Provider awsWebIdentityProvider(String region) {
        AwsWebIdentityEnv env = awsWebIdentityEnv(region);
        return new WebIdentityProvider(
                () -> new Jwt(readTokenFile(env.getTokenFile()), 0),
                env.getStsEndpoint(),
                null,
                null,
                env.getRoleArn(),
                env.getSessionName(),
                null);
    }

    /**
     * Mints one session triple for the import path, where the credentials must cross into the
     * control plane and are consumed asynchronously. durationSeconds comes from the stage bucket
     * config; null falls back to the IAM role default (1h).
     */
    public static AwsSessionCredentials assumeAwsRoleWithWebIdentity(
            String region, Integer durationSeconds) {
        AwsWebIdentityEnv env = awsWebIdentityEnv(region);
        int duration = validateSessionDurationSeconds(durationSeconds);
        try {
            String webIdentityToken = readTokenFile(env.getTokenFile());
            String body =
                    "Action=AssumeRoleWithWebIdentity&Version=2011-06-15"
                            + "&RoleArn="
                            + urlEncode(env.getRoleArn())
                            + "&RoleSessionName="
                            + urlEncode(env.getSessionName())
                            + "&WebIdentityToken="
                            + urlEncode(webIdentityToken)
                            + "&DurationSeconds="
                            + duration;
            String response =
                    httpRequest(
                            "POST",
                            env.getStsEndpoint(),
                            "application/x-www-form-urlencoded",
                            Collections.emptyMap(),
                            body);
            AwsSessionCredentials credentials =
                    new AwsSessionCredentials(
                            xmlTagValue(response, "AccessKeyId"),
                            xmlTagValue(response, "SecretAccessKey"),
                            xmlTagValue(response, "SessionToken"),
                            xmlTagValue(response, "Expiration"));
            log.info(
                    "Obtained AWS session credentials via web identity, roleArn={}, durationSeconds={}, expiration={}",
                    env.getRoleArn(),
                    duration,
                    credentials.getExpiration());
            return credentials;
        } catch (MilvusConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to assume role via web identity: " + e.getMessage(),
                    e);
        }
    }

    private static AwsWebIdentityEnv awsWebIdentityEnv(String region) {
        String roleArn = System.getenv("AWS_ROLE_ARN");
        String tokenFile = System.getenv("AWS_WEB_IDENTITY_TOKEN_FILE");
        if (isEmpty(roleArn) || isEmpty(tokenFile)) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "use_workload_identity is set but AWS_ROLE_ARN/AWS_WEB_IDENTITY_TOKEN_FILE are not present; "
                            + "the writer pod is not running with an IRSA-enabled service account");
        }
        String sessionName = System.getenv("AWS_ROLE_SESSION_NAME");
        if (isEmpty(sessionName)) {
            sessionName = "vts-bulk-writer";
        }
        // regional STS endpoint, matching the AWS_STS_REGIONAL_ENDPOINTS=regional the pod
        // spec injects; cn-* regions belong to the AWS China partition (.amazonaws.com.cn).
        String stsEndpoint = awsStsEndpoint(region);
        return new AwsWebIdentityEnv(roleArn, tokenFile, sessionName, stsEndpoint);
    }

    static String awsStsEndpoint(String region) {
        String suffix =
                (!isEmpty(region) && region.toLowerCase(Locale.ROOT).startsWith("cn-"))
                        ? ".amazonaws.com.cn"
                        : ".amazonaws.com";
        return "https://sts." + region + suffix;
    }

    public static Provider aliWebIdentityProvider(String region) {
        AliWebIdentityEnv env = aliWebIdentityEnv(region);
        return new RefreshingSessionProvider(() -> assumeAliRoleWithOidc(env, null));
    }

    public static AwsSessionCredentials assumeAliRoleWithOidc(
            String region, Integer durationSeconds) {
        return assumeAliRoleWithOidc(aliWebIdentityEnv(region), durationSeconds);
    }

    static AwsSessionCredentials assumeAliRoleWithOidc(
            AliWebIdentityEnv env, Integer durationSeconds) {
        int duration = validateSessionDurationSeconds(durationSeconds);
        try {
            String oidcToken = readTokenFile(env.getTokenFile());
            String timestamp =
                    DateTimeFormatter.ISO_INSTANT.format(
                            Instant.now().truncatedTo(ChronoUnit.SECONDS));
            String body =
                    "Action=AssumeRoleWithOIDC&Version=2015-04-01&Format=XML"
                            + "&Timestamp="
                            + urlEncode(timestamp)
                            + "&SignatureNonce="
                            + urlEncode(UUID.randomUUID().toString())
                            + "&RoleArn="
                            + urlEncode(env.getRoleArn())
                            + "&OIDCProviderArn="
                            + urlEncode(env.getOidcProviderArn())
                            + "&OIDCToken="
                            + urlEncode(oidcToken)
                            + "&RoleSessionName="
                            + urlEncode(env.getSessionName())
                            + "&DurationSeconds="
                            + duration;
            String response =
                    httpRequest(
                            "POST",
                            env.getStsEndpoint(),
                            "application/x-www-form-urlencoded",
                            Collections.emptyMap(),
                            body);
            AwsSessionCredentials credentials =
                    new AwsSessionCredentials(
                            xmlTagValue(response, "AccessKeyId"),
                            xmlTagValue(response, "AccessKeySecret"),
                            xmlTagValue(response, "SecurityToken"),
                            xmlTagValue(response, "Expiration"));
            log.info(
                    "Obtained Aliyun session credentials via RRSA OIDC, roleArn={}, durationSeconds={}, expiration={}",
                    env.getRoleArn(),
                    duration,
                    credentials.getExpiration());
            return credentials;
        } catch (MilvusConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to assume Aliyun role via OIDC: " + e.getMessage(),
                    e);
        }
    }

    private static AliWebIdentityEnv aliWebIdentityEnv(String region) {
        String roleArn = System.getenv("ALIBABA_CLOUD_ROLE_ARN");
        String oidcProviderArn = System.getenv("ALIBABA_CLOUD_OIDC_PROVIDER_ARN");
        String tokenFile = System.getenv("ALIBABA_CLOUD_OIDC_TOKEN_FILE");
        if (isEmpty(roleArn) || isEmpty(oidcProviderArn) || isEmpty(tokenFile)) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "use_workload_identity is set but ALIBABA_CLOUD_ROLE_ARN/ALIBABA_CLOUD_OIDC_PROVIDER_ARN/"
                            + "ALIBABA_CLOUD_OIDC_TOKEN_FILE are not present; the writer pod is not running with RRSA");
        }
        String sessionName = System.getenv("ALIBABA_CLOUD_ROLE_SESSION_NAME");
        if (isEmpty(sessionName)) {
            sessionName = "vts-bulk-writer";
        }
        String stsEndpoint = System.getenv("ALIBABA_CLOUD_STS_ENDPOINT");
        if (isEmpty(stsEndpoint)) {
            stsEndpoint = DEFAULT_ALI_STS_ENDPOINT;
        } else if (!stsEndpoint.startsWith("http://") && !stsEndpoint.startsWith("https://")) {
            stsEndpoint = "https://" + stsEndpoint;
        }
        return new AliWebIdentityEnv(roleArn, oidcProviderArn, tokenFile, sessionName, stsEndpoint);
    }

    public static Provider tcWebIdentityProvider(String region) {
        TcWebIdentityEnv env = tcWebIdentityEnv(region);
        return new RefreshingSessionProvider(() -> assumeTcRoleWithWebIdentity(env, null));
    }

    public static AwsSessionCredentials assumeTcRoleWithWebIdentity(
            String region, Integer durationSeconds) {
        return assumeTcRoleWithWebIdentity(tcWebIdentityEnv(region), durationSeconds);
    }

    static AwsSessionCredentials assumeTcRoleWithWebIdentity(
            TcWebIdentityEnv env, Integer durationSeconds) {
        int duration = validateSessionDurationSeconds(durationSeconds);
        try {
            String webIdentityToken = readTokenFile(env.getTokenFile());
            JsonObject payload = new JsonObject();
            payload.addProperty("ProviderId", env.getProviderId());
            payload.addProperty("WebIdentityToken", webIdentityToken);
            payload.addProperty("RoleArn", env.getRoleArn());
            payload.addProperty("RoleSessionName", env.getSessionName());
            payload.addProperty("DurationSeconds", duration);

            Map<String, String> headers = new LinkedHashMap<>();
            headers.put("X-TC-Action", "AssumeRoleWithWebIdentity");
            headers.put("X-TC-Version", "2018-08-13");
            headers.put("X-TC-Timestamp", String.valueOf(Instant.now().getEpochSecond()));
            headers.put("X-TC-Region", env.getRegion());
            headers.put("Authorization", "SKIP");

            String response =
                    httpRequest(
                            "POST",
                            env.getStsEndpoint(),
                            "application/json",
                            headers,
                            new Gson().toJson(payload));
            JsonObject root = new Gson().fromJson(response, JsonObject.class);
            JsonObject body =
                    root != null && root.has("Response") && root.get("Response").isJsonObject()
                            ? root.getAsJsonObject("Response")
                            : null;
            if (body == null) {
                throw new MilvusConnectorException(
                        MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                        "Tencent STS response is missing Response object");
            }
            if (body.has("Error") && body.get("Error").isJsonObject()) {
                JsonObject err = body.getAsJsonObject("Error");
                String code = err.has("Code") ? err.get("Code").getAsString() : "Unknown";
                String message =
                        err.has("Message") ? err.get("Message").getAsString() : "unknown error";
                throw new MilvusConnectorException(
                        MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                        "Tencent STS AssumeRoleWithWebIdentity failed (" + code + "): " + message);
            }
            JsonObject creds =
                    body.has("Credentials") && body.get("Credentials").isJsonObject()
                            ? body.getAsJsonObject("Credentials")
                            : null;
            if (creds == null
                    || !creds.has("TmpSecretId")
                    || !creds.has("TmpSecretKey")
                    || !creds.has("Token")) {
                throw new MilvusConnectorException(
                        MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                        "Tencent STS response is missing Credentials fields");
            }
            String expiration = null;
            if (body.has("Expiration") && !body.get("Expiration").isJsonNull()) {
                expiration = body.get("Expiration").getAsString();
            } else if (body.has("ExpiredTime") && !body.get("ExpiredTime").isJsonNull()) {
                expiration = Instant.ofEpochSecond(body.get("ExpiredTime").getAsLong()).toString();
            }
            AwsSessionCredentials credentials =
                    new AwsSessionCredentials(
                            creds.get("TmpSecretId").getAsString(),
                            creds.get("TmpSecretKey").getAsString(),
                            creds.get("Token").getAsString(),
                            expiration);
            log.info(
                    "Obtained Tencent session credentials via TKE OIDC, roleArn={}, durationSeconds={}, expiration={}",
                    env.getRoleArn(),
                    duration,
                    credentials.getExpiration());
            return credentials;
        } catch (MilvusConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to assume Tencent role via web identity: " + e.getMessage(),
                    e);
        }
    }

    private static TcWebIdentityEnv tcWebIdentityEnv(String region) {
        String tkeRegion = System.getenv("TKE_REGION");
        if (isEmpty(tkeRegion)) {
            tkeRegion = region;
        }
        String providerId = System.getenv("TKE_PROVIDER_ID");
        String roleArn = System.getenv("TKE_ROLE_ARN");
        String tokenFile = System.getenv("TKE_WEB_IDENTITY_TOKEN_FILE");
        if (isEmpty(tkeRegion) || isEmpty(providerId) || isEmpty(roleArn) || isEmpty(tokenFile)) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "use_workload_identity is set but TKE_REGION/TKE_PROVIDER_ID/TKE_ROLE_ARN/"
                            + "TKE_WEB_IDENTITY_TOKEN_FILE are not present; the writer pod is not running with TKE OIDC");
        }
        String sessionName = "vts-bulk-writer";
        return new TcWebIdentityEnv(
                tkeRegion, providerId, roleArn, tokenFile, sessionName, DEFAULT_TC_STS_ENDPOINT);
    }

    static int validateSessionDurationSeconds(Integer durationSeconds) {
        if (durationSeconds == null) {
            return DEFAULT_AWS_SESSION_DURATION_SECONDS;
        }
        if (durationSeconds <= 0) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "session_duration_seconds must be a positive integer, got: " + durationSeconds);
        }
        return durationSeconds;
    }

    private static String readTokenFile(String tokenFile) {
        try {
            return new String(Files.readAllBytes(Paths.get(tokenFile)), StandardCharsets.UTF_8)
                    .trim();
        } catch (IOException e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to read the web identity token file "
                            + tokenFile
                            + ": "
                            + e.getMessage(),
                    e);
        }
    }

    public static String fetchGcpAccessToken() {
        try {
            String response =
                    httpRequest(
                            "GET",
                            GCP_TOKEN_URL,
                            null,
                            Collections.singletonMap("Metadata-Flavor", "Google"),
                            null);
            JsonObject json = new Gson().fromJson(response, JsonObject.class);
            log.info(
                    "Obtained GCP access token from metadata server, expiresIn={}s",
                    json.get("expires_in").getAsString());
            return json.get("access_token").getAsString();
        } catch (Exception e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to fetch an access token from the GKE metadata server; "
                            + "the writer pod may not be bound to a workload identity: "
                            + e.getMessage(),
                    e);
        }
    }

    public static AzureSasCredentials fetchAzureSasCredentials(StageBucket stageBucket) {
        String accountUrl = StorageConnectParamFactory.azureAccountUrl(stageBucket);
        try {
            BlobServiceClient client =
                    new BlobServiceClientBuilder()
                            .endpoint(accountUrl)
                            .credential(new DefaultAzureCredentialBuilder().build())
                            .buildClient();
            OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
            // Backdate the start for clock skew; mint at import time, not writer startup.
            OffsetDateTime start = now.minusMinutes(5);
            OffsetDateTime expiry = now.plusHours(1);
            UserDelegationKey key = client.getUserDelegationKey(start, expiry);
            BlobServiceSasSignatureValues signature =
                    new BlobServiceSasSignatureValues(
                                    expiry,
                                    new BlobContainerSasPermission()
                                            .setReadPermission(true)
                                            .setListPermission(true))
                            .setStartTime(start)
                            .setProtocol(SasProtocol.HTTPS_ONLY);
            String sasToken =
                    client.getBlobContainerClient(stageBucket.getBucketName())
                            .generateUserDelegationSas(signature, key);
            return new AzureSasCredentials(client.getAccountName(), sasToken);
        } catch (Exception e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to obtain Azure user delegation SAS for bulk import",
                    e);
        }
    }

    private static String httpRequest(
            String method, String url, String contentType, Map<String, String> headers, String body)
            throws IOException {
        HttpURLConnection conn = (HttpURLConnection) new URL(url).openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(HTTP_TIMEOUT_MS);
        conn.setReadTimeout(HTTP_TIMEOUT_MS);
        if (contentType != null) {
            conn.setRequestProperty("Content-Type", contentType);
        }
        if (headers != null) {
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                conn.setRequestProperty(entry.getKey(), entry.getValue());
            }
        }
        if (body != null) {
            conn.setDoOutput(true);
            try (OutputStream os = conn.getOutputStream()) {
                os.write(body.getBytes(StandardCharsets.UTF_8));
            }
        }
        int status = conn.getResponseCode();
        String response;
        try (InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream()) {
            response = new String(readAll(stream), StandardCharsets.UTF_8);
        }
        if (status >= 400) {
            throw new IOException("http " + status + " from " + url + ": " + response);
        }
        return response;
    }

    private static byte[] readAll(InputStream stream) throws IOException {
        if (stream == null) {
            return new byte[0];
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[4096];
        int n;
        while ((n = stream.read(buffer)) != -1) {
            out.write(buffer, 0, n);
        }
        return out.toByteArray();
    }

    private static String xmlTagValue(String xml, String tag) {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            Document doc =
                    factory.newDocumentBuilder()
                            .parse(
                                    new InputSource(
                                            new ByteArrayInputStream(
                                                    xml.getBytes(StandardCharsets.UTF_8))));
            NodeList nodes = doc.getElementsByTagName(tag);
            if (nodes.getLength() == 0) {
                throw new MilvusConnectorException(
                        MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                        "STS response is missing " + tag + ": " + xml);
            }
            return nodes.item(0).getTextContent();
        } catch (MilvusConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to parse the STS response: " + e.getMessage(),
                    e);
        }
    }

    private static String urlEncode(String value) throws IOException {
        return URLEncoder.encode(value, StandardCharsets.UTF_8.name());
    }

    private static boolean isEmpty(String value) {
        return value == null || value.trim().isEmpty();
    }
}

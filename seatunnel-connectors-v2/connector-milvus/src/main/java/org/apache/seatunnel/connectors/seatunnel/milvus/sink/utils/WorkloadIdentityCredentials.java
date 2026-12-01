package org.apache.seatunnel.connectors.seatunnel.milvus.sink.utils;

import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.UserDelegationKey;
import com.azure.storage.blob.sas.BlobContainerSasPermission;
import com.azure.storage.blob.sas.BlobServiceSasSignatureValues;
import com.azure.storage.common.sas.SasProtocol;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import io.minio.credentials.Jwt;
import io.minio.credentials.Provider;
import io.minio.credentials.WebIdentityProvider;
import lombok.ToString;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectionErrorCode;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectorException;
import org.apache.seatunnel.connectors.seatunnel.milvus.external.dto.StageBucket;
import org.w3c.dom.Document;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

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
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

/**
 * Bridges the workload identity of the cluster the writer runs in into object-storage
 * access, so migrations never have to handle static access keys:
 *
 * <ul>
 *   <li>AWS write path: {@link #awsWebIdentityProvider(String)} hands the bulk writer a
 *       minio {@link WebIdentityProvider} that exchanges the pod's IRSA token
 *       (AWS_ROLE_ARN / AWS_WEB_IDENTITY_TOKEN_FILE) for session credentials and
 *       refreshes them automatically before expiry, so long-running jobs never hit an
 *       expired session.</li>
 *   <li>AWS import path: {@link #assumeAwsRoleWithWebIdentity(String, Integer)} mints one
 *       session triple that is forwarded to the control plane, whose environment sits
 *       outside the identity's trust boundary. Its lifetime is fixed at mint time, so the
 *       caller passes it explicitly (the stage bucket config handed down by the control
 *       plane); absent means 1h, the IAM role default that stock roles accept.</li>
 *   <li>GCP: {@link #fetchGcpAccessToken()} fetches an OAuth2 access token from the GKE
 *       metadata server for the import path; the write path uses the bulk writer's
 *       self-refreshing GCP provider instead.</li>
 *   <li>Azure: the writer uses DefaultAzureCredential; the import path mints a read/list
 *       user delegation SAS for the target container using the same pod identity.</li>
 * </ul>
 */
@Slf4j
public class WorkloadIdentityCredentials {

    private static final int HTTP_TIMEOUT_MS = 10_000;
    private static final String GCP_TOKEN_URL =
            "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";
    // 1h matches the IAM role default MaxSessionDuration, so stock BYOC roles work
    // unmodified; raise via the stage bucket config only when the target role allows a
    // longer MaxSessionDuration
    public static final int DEFAULT_AWS_SESSION_DURATION_SECONDS = 3600;

    @Value
    public static class AwsSessionCredentials {
        String accessKey;
        String secretKey;
        String sessionToken;
        String expiration;
    }

    @Value
    public static class AzureSasCredentials {
        String accountName;
        @ToString.Exclude
        String sasToken;
    }

    @Value
    private static class AwsWebIdentityEnv {
        String roleArn;
        String tokenFile;
        String sessionName;
        String stsEndpoint;
    }

    /**
     * Builds the self-refreshing credentials provider for the bulk writer's S3 client.
     * DurationSeconds is deliberately omitted from the STS request (jwt expiry 0 plus a
     * null durationSeconds), so STS grants the role's default session duration and every
     * customer role works regardless of its MaxSessionDuration; the provider re-assumes
     * the role before each session expires.
     */
    public static Provider awsWebIdentityProvider(String region) {
        AwsWebIdentityEnv env = awsWebIdentityEnv(region);
        return new WebIdentityProvider(
                () -> new Jwt(readTokenFile(env.getTokenFile()), 0),
                env.getStsEndpoint(), null, null, env.getRoleArn(), env.getSessionName(), null);
    }

    /**
     * Mints one session triple for the import path, where the credentials must cross
     * into the control plane and are consumed asynchronously. durationSeconds comes from
     * the stage bucket config; null falls back to the IAM role default (1h).
     */
    public static AwsSessionCredentials assumeAwsRoleWithWebIdentity(String region, Integer durationSeconds) {
        AwsWebIdentityEnv env = awsWebIdentityEnv(region);
        int duration = validateSessionDurationSeconds(durationSeconds);
        try {
            String webIdentityToken = readTokenFile(env.getTokenFile());
            String body = "Action=AssumeRoleWithWebIdentity&Version=2011-06-15"
                    + "&RoleArn=" + urlEncode(env.getRoleArn())
                    + "&RoleSessionName=" + urlEncode(env.getSessionName())
                    + "&WebIdentityToken=" + urlEncode(webIdentityToken)
                    + "&DurationSeconds=" + duration;
            String response = httpRequest("POST", env.getStsEndpoint(),
                    "application/x-www-form-urlencoded", null, body);
            AwsSessionCredentials credentials = new AwsSessionCredentials(
                    xmlTagValue(response, "AccessKeyId"),
                    xmlTagValue(response, "SecretAccessKey"),
                    xmlTagValue(response, "SessionToken"),
                    xmlTagValue(response, "Expiration"));
            log.info("Obtained AWS session credentials via web identity, roleArn={}, durationSeconds={}, expiration={}",
                    env.getRoleArn(), duration, credentials.getExpiration());
            return credentials;
        } catch (MilvusConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to assume role via web identity: " + e.getMessage(), e);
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
        // spec injects; deliberately not configurable — nothing injects such an override
        // today, and an unused knob is worse than adding one back when a real VPC-endpoint
        // case shows up
        String stsEndpoint = "https://sts." + region + ".amazonaws.com";
        return new AwsWebIdentityEnv(roleArn, tokenFile, sessionName, stsEndpoint);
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
            return new String(Files.readAllBytes(Paths.get(tokenFile)), StandardCharsets.UTF_8).trim();
        } catch (IOException e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to read the web identity token file " + tokenFile + ": " + e.getMessage(), e);
        }
    }

    public static String fetchGcpAccessToken() {
        try {
            String response = httpRequest("GET", GCP_TOKEN_URL, null,
                    "Metadata-Flavor: Google", null);
            JsonObject json = new Gson().fromJson(response, JsonObject.class);
            log.info("Obtained GCP access token from metadata server, expiresIn={}s",
                    json.get("expires_in").getAsString());
            return json.get("access_token").getAsString();
        } catch (Exception e) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to fetch an access token from the GKE metadata server; "
                            + "the writer pod may not be bound to a workload identity: " + e.getMessage(), e);
        }
    }

    public static AzureSasCredentials fetchAzureSasCredentials(StageBucket stageBucket) {
        String accountUrl = StorageConnectParamFactory.azureAccountUrl(stageBucket);
        try {
            BlobServiceClient client = new BlobServiceClientBuilder()
                    .endpoint(accountUrl)
                    .credential(new DefaultAzureCredentialBuilder().build())
                    .buildClient();
            OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
            // Backdate the start for clock skew; mint at import time, not writer startup.
            OffsetDateTime start = now.minusMinutes(5);
            OffsetDateTime expiry = now.plusHours(1);
            UserDelegationKey key = client.getUserDelegationKey(start, expiry);
            BlobServiceSasSignatureValues signature = new BlobServiceSasSignatureValues(expiry,
                    new BlobContainerSasPermission().setReadPermission(true).setListPermission(true))
                    .setStartTime(start)
                    .setProtocol(SasProtocol.HTTPS_ONLY);
            String sasToken = client.getBlobContainerClient(stageBucket.getBucketName())
                    .generateUserDelegationSas(signature, key);
            return new AzureSasCredentials(client.getAccountName(), sasToken);
        } catch (Exception e) {
            throw new MilvusConnectorException(MilvusConnectionErrorCode.INIT_WRITER_ERROR,
                    "failed to obtain Azure user delegation SAS for bulk import", e);
        }
    }

    private static String httpRequest(String method, String url, String contentType,
                                      String header, String body) throws IOException {
        HttpURLConnection conn = (HttpURLConnection) new URL(url).openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(HTTP_TIMEOUT_MS);
        conn.setReadTimeout(HTTP_TIMEOUT_MS);
        if (contentType != null) {
            conn.setRequestProperty("Content-Type", contentType);
        }
        if (header != null) {
            int split = header.indexOf(':');
            conn.setRequestProperty(header.substring(0, split).trim(), header.substring(split + 1).trim());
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
            Document doc = factory.newDocumentBuilder()
                    .parse(new InputSource(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))));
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
                    "failed to parse the STS response: " + e.getMessage(), e);
        }
    }

    private static String urlEncode(String value) throws IOException {
        return URLEncoder.encode(value, StandardCharsets.UTF_8.name());
    }

    private static boolean isEmpty(String value) {
        return value == null || value.trim().isEmpty();
    }
}

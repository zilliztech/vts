package org.apache.seatunnel.connectors.seatunnel.milvus.sink.utils;

import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectorException;
import org.apache.seatunnel.connectors.seatunnel.milvus.external.dto.InnerImportRequest;
import org.apache.seatunnel.connectors.seatunnel.milvus.external.dto.StageBucket;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.sun.net.httpserver.HttpServer;
import io.milvus.bulkwriter.connect.GcpMetadataServerCredentialsProvider;
import io.milvus.bulkwriter.connect.S3ConnectParam;
import io.milvus.bulkwriter.connect.StorageConnectParam;
import io.minio.credentials.Credentials;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class WorkloadIdentityCredentialsTest {

    @Test
    public void sessionDurationDefaultsToOneHour() {
        Assertions.assertEquals(
                3600, WorkloadIdentityCredentials.validateSessionDurationSeconds(null));
    }

    @Test
    public void sessionDurationAcceptsPositiveInteger() {
        Assertions.assertEquals(
                7200, WorkloadIdentityCredentials.validateSessionDurationSeconds(7200));
    }

    @Test
    public void sessionDurationRejectsNonPositive() {
        Assertions.assertThrows(
                MilvusConnectorException.class,
                () -> WorkloadIdentityCredentials.validateSessionDurationSeconds(0));
        Assertions.assertThrows(
                MilvusConnectorException.class,
                () -> WorkloadIdentityCredentials.validateSessionDurationSeconds(-100));
    }

    @Test
    public void gcpWorkloadIdentityUsesMetadataServerProvider() {
        StageBucket stageBucket =
                StageBucket.builder()
                        .cloudId("gcp")
                        .regionId("us-west1")
                        .bucketName("bucket")
                        .minioUrl("storage.googleapis.com")
                        .useWorkloadIdentity(true)
                        .build();
        StorageConnectParam param = StorageConnectParamFactory.create(stageBucket);
        Assertions.assertTrue(param instanceof S3ConnectParam);
        Assertions.assertTrue(
                ((S3ConnectParam) param).getCredentialsProvider()
                        instanceof GcpMetadataServerCredentialsProvider);
    }

    @Test
    public void awsWorkloadIdentityFailsFastWithoutIrsaEnv() {
        // no AWS_ROLE_ARN/AWS_WEB_IDENTITY_TOKEN_FILE in the test environment
        StageBucket stageBucket =
                StageBucket.builder()
                        .cloudId("aws")
                        .regionId("us-west-2")
                        .bucketName("bucket")
                        .minioUrl("s3.us-west-2.amazonaws.com")
                        .useWorkloadIdentity(true)
                        .build();
        Assertions.assertThrows(
                MilvusConnectorException.class,
                () -> StorageConnectParamFactory.create(stageBucket));
    }

    @Test
    public void stageBucketCarriesSessionDurationFromJobConfig() {
        StageBucket withValue =
                new Gson()
                        .fromJson(
                                "{\"cloud_id\":\"aws\",\"bucket_name\":\"b\",\"session_duration_seconds\":7200}",
                                StageBucket.class);
        Assertions.assertEquals(7200, withValue.getSessionDurationSeconds());

        StageBucket absent =
                new Gson()
                        .fromJson(
                                "{\"cloud_id\":\"aws\",\"bucket_name\":\"b\"}", StageBucket.class);
        Assertions.assertNull(absent.getSessionDurationSeconds());
    }

    @Test
    public void credentialsNeverLeakIntoToString() {
        StageBucket stageBucket =
                StageBucket.builder()
                        .cloudId("aws")
                        .bucketName("bucket")
                        .accessKey("secret-ak")
                        .secretKey("secret-sk")
                        .apiKey("secret-api-key")
                        .build();
        String rendered = stageBucket.toString();
        Assertions.assertFalse(rendered.contains("secret-ak"));
        Assertions.assertFalse(rendered.contains("secret-sk"));
        Assertions.assertFalse(rendered.contains("secret-api-key"));

        InnerImportRequest importRequest =
                InnerImportRequest.builder()
                        .accessKey("secret-ak")
                        .secretKey("secret-sk")
                        .token("secret-token")
                        .apiKey("secret-api-key")
                        .objectUrl("https://bucket.s3.us-west-2.amazonaws.com/path")
                        .build();
        String renderedRequest = importRequest.toString();
        Assertions.assertFalse(renderedRequest.contains("secret-ak"));
        Assertions.assertFalse(renderedRequest.contains("secret-sk"));
        Assertions.assertFalse(renderedRequest.contains("secret-token"));
        Assertions.assertFalse(renderedRequest.contains("secret-api-key"));
    }

    @Test
    public void staticKeysStillWork() {
        StageBucket stageBucket =
                StageBucket.builder()
                        .cloudId("aws")
                        .regionId("us-west-2")
                        .bucketName("bucket")
                        .minioUrl("s3.us-west-2.amazonaws.com")
                        .accessKey("ak")
                        .secretKey("sk")
                        .build();
        S3ConnectParam param = (S3ConnectParam) StorageConnectParamFactory.create(stageBucket);
        Assertions.assertNull(param.getCredentialsProvider());
        Assertions.assertEquals("ak", param.getAccessKey());
        Assertions.assertEquals("sk", param.getSecretKey());
    }

    @Test
    public void awsStsEndpointUsesChinaPartitionForCnRegions() {
        Assertions.assertEquals(
                "https://sts.cn-northwest-1.amazonaws.com.cn",
                WorkloadIdentityCredentials.awsStsEndpoint("cn-northwest-1"));
        Assertions.assertEquals(
                "https://sts.cn-north-1.amazonaws.com.cn",
                WorkloadIdentityCredentials.awsStsEndpoint("cn-north-1"));
        Assertions.assertEquals(
                "https://sts.us-west-2.amazonaws.com",
                WorkloadIdentityCredentials.awsStsEndpoint("us-west-2"));
    }

    @Test
    public void aliAndTcWorkloadIdentityFailFastWithoutPodEnv() {
        StageBucket aliBucket =
                StageBucket.builder()
                        .cloudId("ali")
                        .regionId("cn-hangzhou")
                        .bucketName("bucket")
                        .minioUrl("oss-cn-hangzhou.aliyuncs.com")
                        .useWorkloadIdentity(true)
                        .build();
        Assertions.assertThrows(
                MilvusConnectorException.class, () -> StorageConnectParamFactory.create(aliBucket));

        StageBucket tcBucket =
                StageBucket.builder()
                        .cloudId("tc")
                        .regionId("ap-beijing")
                        .bucketName("bucket")
                        .minioUrl("cos.ap-beijing.myqcloud.com")
                        .useWorkloadIdentity(true)
                        .build();
        Assertions.assertThrows(
                MilvusConnectorException.class, () -> StorageConnectParamFactory.create(tcBucket));
    }

    @Test
    public void assumeAliRoleWithOidcSendsFormRequestAndRefreshesFromTokenFile(
            @TempDir Path tempDir) throws Exception {
        Path tokenFile = tempDir.resolve("ali-oidc-token");
        Files.write(tokenFile, "  jwt-token-v1 \n".getBytes(StandardCharsets.UTF_8));

        AtomicInteger calls = new AtomicInteger();
        AtomicReference<Map<String, String>> lastForm = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    int n = calls.incrementAndGet();
                    String raw = readBody(exchange.getRequestBody());
                    lastForm.set(parseForm(raw));
                    String xml =
                            "<AssumeRoleWithOIDCResponse><Credentials>"
                                    + "<AccessKeyId>STS.ALI-"
                                    + n
                                    + "</AccessKeyId>"
                                    + "<AccessKeySecret>ali-sk-"
                                    + n
                                    + "</AccessKeySecret>"
                                    + "<SecurityToken>ali-tok-"
                                    + n
                                    + "</SecurityToken>"
                                    + "<Expiration>2026-12-28T05:00:00Z</Expiration>"
                                    + "</Credentials></AssumeRoleWithOIDCResponse>";
                    byte[] bytes = xml.getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                    exchange.close();
                });
        server.start();
        try {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            WorkloadIdentityCredentials.AliWebIdentityEnv env =
                    new WorkloadIdentityCredentials.AliWebIdentityEnv(
                            "acs:ram::123:role/vts",
                            "acs:ram::123:oidc-provider/ack",
                            tokenFile.toString(),
                            "vts-bulk-writer",
                            endpoint);

            AtomicReference<Instant> clock =
                    new AtomicReference<>(Instant.parse("2026-12-28T04:00:00Z"));
            WorkloadIdentityCredentials.RefreshingSessionProvider provider =
                    new WorkloadIdentityCredentials.RefreshingSessionProvider(
                            () -> WorkloadIdentityCredentials.assumeAliRoleWithOidc(env, 3600),
                            clock::get);

            Credentials c1 = provider.fetch();
            Assertions.assertEquals("STS.ALI-1", c1.accessKey());
            Assertions.assertEquals("ali-sk-1", c1.secretKey());
            Assertions.assertEquals("ali-tok-1", c1.sessionToken());
            Assertions.assertEquals("AssumeRoleWithOIDC", lastForm.get().get("Action"));
            Assertions.assertEquals("2015-04-01", lastForm.get().get("Version"));
            Assertions.assertEquals("XML", lastForm.get().get("Format"));
            Assertions.assertEquals("jwt-token-v1", lastForm.get().get("OIDCToken"));
            Assertions.assertTrue(lastForm.get().get("Timestamp").endsWith("Z"));

            // Cached fetch does not call STS again.
            Credentials c2 = provider.fetch();
            Assertions.assertEquals("STS.ALI-1", c2.accessKey());
            Assertions.assertEquals(1, calls.get());

            // Within 5m refresh buffer, re-reads rotated token file and refreshes.
            Files.write(tokenFile, "jwt-token-v2".getBytes(StandardCharsets.UTF_8));
            clock.set(Instant.parse("2026-12-28T04:56:00Z"));
            Credentials c3 = provider.fetch();
            Assertions.assertEquals("STS.ALI-2", c3.accessKey());
            Assertions.assertEquals("jwt-token-v2", lastForm.get().get("OIDCToken"));
            Assertions.assertEquals(2, calls.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void assumeTcRoleWithWebIdentitySendsSkipSignHeadersAndHandlesErrors(
            @TempDir Path tempDir) throws Exception {
        Path tokenFile = tempDir.resolve("tc-oidc-token");
        Files.write(tokenFile, "tc-jwt-v1\n".getBytes(StandardCharsets.UTF_8));

        AtomicReference<String> authHeader = new AtomicReference<>();
        AtomicReference<String> actionHeader = new AtomicReference<>();
        AtomicReference<String> regionHeader = new AtomicReference<>();
        AtomicReference<JsonObject> lastPayload = new AtomicReference<>();
        AtomicInteger calls = new AtomicInteger();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    int n = calls.incrementAndGet();
                    authHeader.set(exchange.getRequestHeaders().getFirst("Authorization"));
                    actionHeader.set(exchange.getRequestHeaders().getFirst("X-TC-Action"));
                    regionHeader.set(exchange.getRequestHeaders().getFirst("X-TC-Region"));
                    lastPayload.set(
                            new Gson()
                                    .fromJson(
                                            readBody(exchange.getRequestBody()), JsonObject.class));
                    String json =
                            n == 1
                                    ? "{\"Response\":{\"Credentials\":{\"TmpSecretId\":\"TC-AK-1\",\"TmpSecretKey\":\"TC-SK-1\","
                                            + "\"Token\":\"TC-TOK-1\"},\"Expiration\":\"2026-12-28T06:00:00Z\",\"RequestId\":\"req-1\"}}"
                                    : "{\"Response\":{\"Error\":{\"Code\":\"InvalidParameter\",\"Message\":\"bad token\"},\"RequestId\":\"req-2\"}}";
                    byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                    exchange.close();
                });
        server.start();
        try {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            WorkloadIdentityCredentials.TcWebIdentityEnv env =
                    new WorkloadIdentityCredentials.TcWebIdentityEnv(
                            "ap-beijing",
                            "tke-provider",
                            "qcs::cam::uin/123:roleName/vts",
                            tokenFile.toString(),
                            "vts-bulk-writer",
                            endpoint);

            WorkloadIdentityCredentials.AwsSessionCredentials creds =
                    WorkloadIdentityCredentials.assumeTcRoleWithWebIdentity(env, 7200);
            Assertions.assertEquals("TC-AK-1", creds.getAccessKey());
            Assertions.assertEquals("TC-SK-1", creds.getSecretKey());
            Assertions.assertEquals("TC-TOK-1", creds.getSessionToken());
            Assertions.assertEquals("2026-12-28T06:00:00Z", creds.getExpiration());
            Assertions.assertEquals("SKIP", authHeader.get());
            Assertions.assertEquals("AssumeRoleWithWebIdentity", actionHeader.get());
            Assertions.assertEquals("ap-beijing", regionHeader.get());
            Assertions.assertEquals(
                    "tc-jwt-v1", lastPayload.get().get("WebIdentityToken").getAsString());
            Assertions.assertEquals(7200, lastPayload.get().get("DurationSeconds").getAsInt());

            MilvusConnectorException ex =
                    Assertions.assertThrows(
                            MilvusConnectorException.class,
                            () ->
                                    WorkloadIdentityCredentials.assumeTcRoleWithWebIdentity(
                                            env, 3600));
            Assertions.assertTrue(ex.getMessage().contains("InvalidParameter"));
        } finally {
            server.stop(0);
        }
    }

    private static String readBody(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[1024];
        int n;
        while ((n = in.read(buf)) != -1) {
            out.write(buf, 0, n);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    private static Map<String, String> parseForm(String raw) throws IOException {
        Map<String, String> map = new HashMap<>();
        for (String pair : raw.split("&")) {
            String[] kv = pair.split("=", 2);
            map.put(
                    URLDecoder.decode(kv[0], "UTF-8"),
                    kv.length > 1 ? URLDecoder.decode(kv[1], "UTF-8") : "");
        }
        return map;
    }
}

package org.apache.seatunnel.connectors.seatunnel.milvus.sink.utils;

import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectionErrorCode;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectorException;
import org.apache.seatunnel.connectors.seatunnel.milvus.external.dto.StageBucket;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.sun.net.httpserver.HttpServer;
import io.milvus.bulkwriter.connect.AzureConnectParam;

import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;

class MilvusImportCredentialsTest {
    private HttpServer server;
    private String baseUrl;
    private final List<JsonObject> requests = Collections.synchronizedList(new ArrayList<>());
    private final AtomicReference<String> authorization = new AtomicReference<>();

    @BeforeEach
    void startImportEndpoint() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/v2/vectordb/jobs/import/create",
                exchange -> {
                    ByteArrayOutputStream body = new ByteArrayOutputStream();
                    byte[] buffer = new byte[1024];
                    int count;
                    while ((count = exchange.getRequestBody().read(buffer)) != -1) {
                        body.write(buffer, 0, count);
                    }
                    requests.add(
                            new Gson()
                                    .fromJson(
                                            new String(body.toByteArray(), StandardCharsets.UTF_8),
                                            JsonObject.class));
                    authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
                    byte[] response =
                            "{\"code\":0,\"data\":{\"jobId\":\"import-job\"}}"
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                    exchange.close();
                });
        server.start();
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stopImportEndpoint() {
        server.stop(0);
    }

    @ParameterizedTest
    @ValueSource(strings = {"az", "azure"})
    void azureIdentityImportSendsFreshSasAndAccountNameWithoutAccountKey(String cloud) {
        StageBucket stage = stage(cloud, true);
        try (MockedStatic<WorkloadIdentityCredentials> credentials =
                mockStatic(WorkloadIdentityCredentials.class)) {
            credentials
                    .when(() -> WorkloadIdentityCredentials.fetchAzureSasCredentials(stage))
                    .thenReturn(
                            new WorkloadIdentityCredentials.AzureSasCredentials(
                                    "testaccount", "sas-first"),
                            new WorkloadIdentityCredentials.AzureSasCredentials(
                                    "testaccount", "sas-second"));
            MilvusImport importer = importer(stage);
            importer.importFolder("job/first");
            importer.importFolder("job/second");
            importer.importFolder("job/first");

            assertEquals(2, requests.size());
            assertEquals("sas-first", requests.get(0).get("token").getAsString());
            assertEquals("sas-second", requests.get(1).get("token").getAsString());
            assertEquals("testaccount", requests.get(0).get("accessKey").getAsString());
            assertFalse(requests.get(0).has("secretKey"));
            assertEquals(
                    "https://testaccount.blob.core.windows.net/stage-container/job/first",
                    requests.get(0).get("objectUrl").getAsString());
            assertEquals("target-db", requests.get(0).get("dbName").getAsString());
            assertEquals("target-partition", requests.get(0).get("partitionName").getAsString());
            assertTrue(requests.get(0).get("innerCall").getAsBoolean());
            assertEquals("Bearer test-api-key", authorization.get());
            assertEquals(2, importer.getImportJobCount());
            credentials.verify(
                    () -> WorkloadIdentityCredentials.fetchAzureSasCredentials(stage), times(2));
            credentials.verifyNoMoreInteractions();
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "https://testaccount.blob.core.windows.net",
                "https://testaccount.blob.core.windows.net/"
            })
    void azureIdentityImportUsesAccountUrlWhenAccountNameIsNotInConfig(String accountUrl) {
        StageBucket stage = stage("azure", true);
        stage.setAccessKey(null);
        stage.setMinioUrl(accountUrl);
        try (MockedStatic<WorkloadIdentityCredentials> credentials =
                mockStatic(WorkloadIdentityCredentials.class)) {
            credentials
                    .when(() -> WorkloadIdentityCredentials.fetchAzureSasCredentials(stage))
                    .thenReturn(
                            new WorkloadIdentityCredentials.AzureSasCredentials(
                                    "testaccount", "sas-token"));
            importer(stage).importFolder("job/data");
            assertEquals(
                    "https://testaccount.blob.core.windows.net/stage-container/job/data",
                    requests.get(0).get("objectUrl").getAsString());
            assertEquals("testaccount", requests.get(0).get("accessKey").getAsString());
        }
    }

    @ParameterizedTest
    @MethodSource("staticCredentials")
    void staticKeyImportKeepsOriginalCredentialsAndDoesNotRequestIdentity(
            String cloud, Boolean identity) {
        StageBucket stage = stage(cloud, identity);
        try (MockedStatic<WorkloadIdentityCredentials> credentials =
                mockStatic(WorkloadIdentityCredentials.class)) {
            importer(stage).importFolder("job/data");
            assertEquals("testaccount", requests.get(0).get("accessKey").getAsString());
            assertEquals("account-key", requests.get(0).get("secretKey").getAsString());
            assertFalse(requests.get(0).has("token"));
            credentials.verifyNoInteractions();
            if ("az".equals(cloud) || "azure".equals(cloud)) {
                AzureConnectParam upload =
                        (AzureConnectParam) StorageConnectParamFactory.create(stage);
                assertTrue(upload.getConnStr().contains("AccountKey=account-key;"));
                assertNull(upload.getCredential());
            }
        }
    }

    static Stream<Arguments> staticCredentials() {
        return Stream.of("az", "azure", "aws", "gcp")
                .flatMap(cloud -> Stream.of(Arguments.of(cloud, null), Arguments.of(cloud, false)));
    }

    @Test
    void awsIdentityImportStillSendsTheSessionTriple() {
        StageBucket stage = stage("aws", true);
        try (MockedStatic<WorkloadIdentityCredentials> credentials =
                mockStatic(WorkloadIdentityCredentials.class)) {
            credentials
                    .when(
                            () ->
                                    WorkloadIdentityCredentials.assumeAwsRoleWithWebIdentity(
                                            "us-west-2", null))
                    .thenReturn(
                            new WorkloadIdentityCredentials.AwsSessionCredentials(
                                    "sts-ak", "sts-sk", "sts-token", "expiry"));
            importer(stage).importFolder("job/data");
            assertEquals("sts-ak", requests.get(0).get("accessKey").getAsString());
            assertEquals("sts-sk", requests.get(0).get("secretKey").getAsString());
            assertEquals("sts-token", requests.get(0).get("token").getAsString());
            credentials.verify(
                    () ->
                            WorkloadIdentityCredentials.assumeAwsRoleWithWebIdentity(
                                    "us-west-2", null));
            credentials.verifyNoMoreInteractions();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ali", "alicloud", "alibaba"})
    void aliyunIdentityImportSendsSessionTriple(String cloud) {
        StageBucket stage = stage(cloud, true);
        stage.setRegionId("cn-hangzhou");
        stage.setMinioUrl("oss-cn-hangzhou.aliyuncs.com");
        try (MockedStatic<WorkloadIdentityCredentials> credentials =
                mockStatic(WorkloadIdentityCredentials.class)) {
            credentials
                    .when(
                            () ->
                                    WorkloadIdentityCredentials.assumeAliRoleWithOidc(
                                            "cn-hangzhou", null))
                    .thenReturn(
                            new WorkloadIdentityCredentials.AwsSessionCredentials(
                                    "ali-ak", "ali-sk", "ali-token", "expiry"));
            importer(stage).importFolder("job/data");
            assertEquals("ali-ak", requests.get(0).get("accessKey").getAsString());
            assertEquals("ali-sk", requests.get(0).get("secretKey").getAsString());
            assertEquals("ali-token", requests.get(0).get("token").getAsString());
            assertEquals(
                    "https://stage-container.oss-cn-hangzhou.aliyuncs.com/job/data",
                    requests.get(0).get("objectUrl").getAsString());
            credentials.verify(
                    () -> WorkloadIdentityCredentials.assumeAliRoleWithOidc("cn-hangzhou", null));
            credentials.verifyNoMoreInteractions();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"tc", "tencent"})
    void tencentIdentityImportSendsSessionTriple(String cloud) {
        StageBucket stage = stage(cloud, true);
        stage.setRegionId("ap-beijing");
        stage.setMinioUrl("cos.ap-beijing.myqcloud.com");
        try (MockedStatic<WorkloadIdentityCredentials> credentials =
                mockStatic(WorkloadIdentityCredentials.class)) {
            credentials
                    .when(
                            () ->
                                    WorkloadIdentityCredentials.assumeTcRoleWithWebIdentity(
                                            "ap-beijing", null))
                    .thenReturn(
                            new WorkloadIdentityCredentials.AwsSessionCredentials(
                                    "tc-ak", "tc-sk", "tc-token", "expiry"));
            importer(stage).importFolder("job/data");
            assertEquals("tc-ak", requests.get(0).get("accessKey").getAsString());
            assertEquals("tc-sk", requests.get(0).get("secretKey").getAsString());
            assertEquals("tc-token", requests.get(0).get("token").getAsString());
            assertEquals(
                    "https://stage-container.cos.ap-beijing.myqcloud.com/job/data",
                    requests.get(0).get("objectUrl").getAsString());
            credentials.verify(
                    () ->
                            WorkloadIdentityCredentials.assumeTcRoleWithWebIdentity(
                                    "ap-beijing", null));
            credentials.verifyNoMoreInteractions();
        }
    }

    @Test
    void gcpIdentityImportStillSendsOnlyTheBearerToken() {
        StageBucket stage = stage("gcp", true);
        try (MockedStatic<WorkloadIdentityCredentials> credentials =
                mockStatic(WorkloadIdentityCredentials.class)) {
            credentials
                    .when(WorkloadIdentityCredentials::fetchGcpAccessToken)
                    .thenReturn("gcp-token");
            importer(stage).importFolder("job/data");
            assertEquals("gcp-token", requests.get(0).get("token").getAsString());
            assertFalse(requests.get(0).has("accessKey"));
            assertFalse(requests.get(0).has("secretKey"));
            credentials.verify(WorkloadIdentityCredentials::fetchGcpAccessToken);
            credentials.verifyNoMoreInteractions();
        }
    }

    @Test
    void sasFailureDoesNotSubmitImportOrMarkItImported() {
        StageBucket stage = stage("azure", true);
        MilvusConnectorException denied =
                new MilvusConnectorException(
                        MilvusConnectionErrorCode.INIT_WRITER_ERROR, "delegation denied");
        try (MockedStatic<WorkloadIdentityCredentials> credentials =
                mockStatic(WorkloadIdentityCredentials.class)) {
            credentials
                    .when(() -> WorkloadIdentityCredentials.fetchAzureSasCredentials(stage))
                    .thenThrow(denied);
            MilvusImport importer = importer(stage);
            assertSame(
                    denied,
                    assertThrows(
                            MilvusConnectorException.class,
                            () -> importer.importFolder("job/data")));
            assertTrue(requests.isEmpty());
            assertEquals(0, importer.getImportJobCount());
        }
    }

    private StageBucket stage(String cloud, Boolean identity) {
        return StageBucket.builder()
                .cloudId(cloud)
                .regionId("us-west-2")
                .bucketName("stage-container")
                .accessKey("testaccount")
                .secretKey("account-key")
                .minioUrl("s3.us-west-2.amazonaws.com")
                .useWorkloadIdentity(identity)
                .instanceId("target-instance")
                .apiKey("test-api-key")
                .innerCall(true)
                .cloudApiUrl(baseUrl)
                .build();
    }

    private MilvusImport importer(StageBucket stage) {
        return new MilvusImport(
                "https://unused-public-api.example",
                "target-db",
                "target-collection",
                "target-partition",
                stage);
    }
}

package org.apache.seatunnel.connectors.seatunnel.milvus.sink.utils;

import com.azure.core.credential.TokenCredential;
import com.azure.identity.DefaultAzureCredential;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.UserDelegationKey;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectorException;
import org.apache.seatunnel.connectors.seatunnel.milvus.external.dto.StageBucket;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;

import java.net.URLDecoder;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AzureImportCredentialsTest {

    @Test
    void issuesReadListHttpsSasForOnlyTheStageContainerAndRefreshesAtEachImport() throws Exception {
        BlobServiceClient service = mock(BlobServiceClient.class);
        OffsetDateTime before = OffsetDateTime.now(ZoneOffset.UTC);
        UserDelegationKey key = new UserDelegationKey()
                .setSignedObjectId("11111111-1111-1111-1111-111111111111")
                .setSignedTenantId("22222222-2222-2222-2222-222222222222")
                .setSignedStart(before.minusMinutes(5))
                .setSignedExpiry(before.plusHours(2))
                .setSignedService("b")
                .setSignedVersion("2023-11-03")
                .setValue(Base64.getEncoder().encodeToString(new byte[32]));
        // Use the real SDK signer: the test checks the resulting SAS, not mocked signature values.
        BlobContainerClient container = new BlobContainerClientBuilder()
                .endpoint("https://testaccount.blob.core.windows.net/stage-container")
                .buildClient();
        when(service.getUserDelegationKey(any(), any())).thenReturn(key);
        when(service.getBlobContainerClient("stage-container")).thenReturn(container);
        when(service.getAccountName()).thenReturn("testaccount");

        try (MockedConstruction<BlobServiceClientBuilder> builders = buildersReturning(service)) {
            StageBucket stage = StageBucket.builder().cloudId("azure").accessKey("testaccount")
                    .bucketName("stage-container").useWorkloadIdentity(true).build();
            WorkloadIdentityCredentials.AzureSasCredentials credentials =
                    WorkloadIdentityCredentials.fetchAzureSasCredentials(stage);
            WorkloadIdentityCredentials.fetchAzureSasCredentials(stage);
            OffsetDateTime after = OffsetDateTime.now(ZoneOffset.UTC);

            assertEquals("testaccount", credentials.getAccountName());
            Map<String, String> sas = queryParameters(credentials.getSasToken());
            assertEquals("rl", sas.get("sp"));
            assertEquals("https", sas.get("spr"));
            assertEquals("c", sas.get("sr"));
            assertFalse(sas.get("sig").isEmpty());
            OffsetDateTime start = OffsetDateTime.parse(sas.get("st"));
            OffsetDateTime expiry = OffsetDateTime.parse(sas.get("se"));
            assertTrue(start.isBefore(before));
            assertTrue(start.isAfter(before.minusMinutes(6)));
            assertTrue(expiry.isAfter(before.plusMinutes(59)));
            assertTrue(expiry.isBefore(after.plusHours(1)));
            assertFalse(credentials.toString().contains(credentials.getSasToken()));

            ArgumentCaptor<OffsetDateTime> starts = ArgumentCaptor.forClass(OffsetDateTime.class);
            ArgumentCaptor<OffsetDateTime> expiries = ArgumentCaptor.forClass(OffsetDateTime.class);
            verify(service, times(2)).getUserDelegationKey(starts.capture(), expiries.capture());
            assertTrue(starts.getValue().isBefore(before));
            assertTrue(expiries.getValue().isAfter(before.plusMinutes(59)));
            verify(service, times(2)).getBlobContainerClient("stage-container");
            assertEquals(2, builders.constructed().size());
            for (BlobServiceClientBuilder builder : builders.constructed()) {
                verify(builder).endpoint("https://testaccount.blob.core.windows.net");
                ArgumentCaptor<TokenCredential> identity = ArgumentCaptor.forClass(TokenCredential.class);
                verify(builder).credential(identity.capture());
                assertTrue(identity.getValue() instanceof DefaultAzureCredential);
            }
        }
    }

    @Test
    void delegationFailureDoesNotFallBackToAccountKey() {
        BlobServiceClient service = mock(BlobServiceClient.class);
        RuntimeException denied = new RuntimeException("delegation denied");
        when(service.getUserDelegationKey(any(), any())).thenThrow(denied);
        try (MockedConstruction<BlobServiceClientBuilder> ignored = buildersReturning(service)) {
            StageBucket stage = StageBucket.builder().cloudId("az").accessKey("testaccount")
                    .secretKey("must-not-be-used").bucketName("stage-container")
                    .useWorkloadIdentity(true).build();
            MilvusConnectorException error = assertThrows(MilvusConnectorException.class,
                    () -> WorkloadIdentityCredentials.fetchAzureSasCredentials(stage));
            assertTrue(error.getMessage().contains("failed to obtain Azure user delegation SAS"));
            assertSame(denied, error.getCause());
        }
    }

    private MockedConstruction<BlobServiceClientBuilder> buildersReturning(BlobServiceClient service) {
        return mockConstruction(BlobServiceClientBuilder.class, (builder, context) -> {
            when(builder.endpoint(anyString())).thenReturn(builder);
            when(builder.credential(any(TokenCredential.class))).thenReturn(builder);
            when(builder.buildClient()).thenReturn(service);
        });
    }

    private Map<String, String> queryParameters(String token) throws Exception {
        Map<String, String> values = new HashMap<>();
        for (String parameter : token.split("&")) {
            String[] pair = parameter.split("=", 2);
            values.put(pair[0], URLDecoder.decode(pair[1], "UTF-8"));
        }
        return values;
    }
}

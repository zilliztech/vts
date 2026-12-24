package org.apache.seatunnel.connectors.seatunnel.milvus.sink.utils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.azure.core.credential.TokenRequestContext;
import com.azure.core.exception.ClientAuthenticationException;
import com.azure.identity.WorkloadIdentityCredential;
import com.azure.identity.WorkloadIdentityCredentialBuilder;
import reactor.core.publisher.Mono;

import java.nio.file.NoSuchFileException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AzureWorkloadIdentityLinkageTest {

    @TempDir Path temporaryDirectory;

    @Test
    void initializesWorkloadIdentityBeforeReadingTheAssertionFile() {
        Path assertion = temporaryDirectory.resolve("missing-assertion.jwt");
        WorkloadIdentityCredential credential =
                new WorkloadIdentityCredentialBuilder()
                        .tenantId("11111111-1111-1111-1111-111111111111")
                        .clientId("22222222-2222-2222-2222-222222222222")
                        .tokenFilePath(assertion.toString())
                        .disableInstanceDiscovery()
                        .httpClient(
                                request ->
                                        Mono.error(
                                                new AssertionError(
                                                        "Unexpected identity HTTP request")))
                        .build();

        // Initialize the real identity client, then fail locally before any token exchange.
        Throwable failure =
                assertThrows(
                        ClientAuthenticationException.class,
                        () ->
                                credential.getTokenSync(
                                        new TokenRequestContext()
                                                .addScopes("https://storage.azure.com/.default")));
        while (failure.getCause() != null) {
            failure = failure.getCause();
        }
        assertInstanceOf(NoSuchFileException.class, failure);
    }
}

package com.smartcontext.controller;

import com.smartcontext.config.AppProperties;
import com.smartcontext.dto.DocumentUploadResponse;
import com.smartcontext.filter.ApiKeyWebFilter;
import com.smartcontext.service.DocumentService;
import com.smartcontext.service.RateLimitService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.web.reactive.ReactiveMultipartAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.MediaType;
import org.springframework.http.client.MultipartBodyBuilder;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.BodyInserters;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.UUID;

@WebFluxTest(controllers = {DocumentController.class, RestExceptionHandler.class})
@Import(ApiKeyWebFilter.class)
@ImportAutoConfiguration(ReactiveMultipartAutoConfiguration.class)
@EnableConfigurationProperties(AppProperties.class)
class ErrorHandlingTest {

    private static final String ID = "11111111-1111-1111-1111-111111111111";
    private static final int MEGABYTE = 1024 * 1024;

    @Autowired
    private WebTestClient client;

    @MockitoBean
    private DocumentService documentService;

    @MockitoBean
    private RateLimitService rateLimitService;

    @BeforeEach
    void allowRequests() {
        Mockito.when(rateLimitService.allow(Mockito.any())).thenReturn(Mono.just(true));
        client = client.mutate().responseTimeout(Duration.ofSeconds(30)).build();
    }

    @Test
    void unknownPathReturns404() {
        client.get().uri("/v1/nope")
                .exchange()
                .expectStatus().isNotFound()
                .expectBody().jsonPath("$.error").isEqualTo("not found");
    }

    @Test
    void wrongMethodReturns405() {
        client.put().uri("/v1/documents/{id}", ID)
                .exchange()
                .expectStatus().isEqualTo(405)
                .expectHeader().exists("Allow")
                .expectBody().jsonPath("$.error").isEqualTo("method not allowed");
    }

    @Test
    void wrongContentTypeReturns415() {
        client.post().uri("/v1/documents")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus().isEqualTo(415)
                .expectBody().jsonPath("$.error").isEqualTo("unsupported media type");
    }

    @Test
    void invalidUuidReturns400() {
        client.get().uri("/v1/documents/not-a-uuid")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody().jsonPath("$.error").isEqualTo("document id must be a UUID (36 characters, no braces)");
    }

    @Test
    void unexpectedErrorsDoNotLeakDetails() {
        Mockito.when(documentService.getStatus(Mockito.any()))
                .thenReturn(Mono.error(new RuntimeException("password authentication failed at 127.0.0.1:5433")));

        client.get().uri("/v1/documents/{id}", ID)
                .exchange()
                .expectStatus().isEqualTo(500)
                .expectBody()
                .jsonPath("$.error").isEqualTo("internal server error");
    }

    @Test
    void oversizedUploadReturns413() {
        upload(21 * MEGABYTE)
                .expectStatus().isEqualTo(413)
                .expectBody().jsonPath("$.error").isEqualTo("upload is too large");

        Mockito.verifyNoInteractions(documentService);
    }

    @Test
    void uploadUnderTheLimitIsAccepted() {
        Mockito.when(documentService.upload(Mockito.any()))
                .thenReturn(Mono.just(new DocumentUploadResponse(UUID.fromString(ID), "ACCEPTED")));

        upload(5 * MEGABYTE)
                .expectStatus().isOk()
                .expectBody().jsonPath("$.status").isEqualTo("ACCEPTED");
    }

    private WebTestClient.ResponseSpec upload(int bytes) {
        MultipartBodyBuilder body = new MultipartBodyBuilder();
        body.part("file", new ByteArrayResource(new byte[bytes]) {
            @Override
            public String getFilename() {
                return "big.txt";
            }
        });
        return client.post().uri("/v1/documents")
                .body(BodyInserters.fromMultipartData(body.build()))
                .exchange();
    }
}

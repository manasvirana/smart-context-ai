package com.smartcontext.controller;

import com.smartcontext.config.AppProperties;
import com.smartcontext.model.Chunk;
import com.smartcontext.repository.ChunkRepository;
import com.smartcontext.service.OpenAiService;
import com.smartcontext.service.RateLimitService;
import com.smartcontext.service.SearchService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;

@WebFluxTest(controllers = {SearchController.class, RestExceptionHandler.class})
@Import(SearchService.class)
@EnableConfigurationProperties(AppProperties.class)
@TestPropertySource(properties = "app.security.api-keys=")
class SearchApiTest {

    @Autowired
    private WebTestClient client;

    @Autowired
    private AppProperties properties;

    @MockitoBean
    private ChunkRepository chunks;

    @MockitoBean
    private OpenAiService openAi;

    @MockitoBean
    private RateLimitService rateLimitService;

    @BeforeEach
    void setUp() {
        properties.getOpenai().setApiKey("sk-test");
        Mockito.when(rateLimitService.allow(any())).thenReturn(Mono.just(true));
        Mockito.when(openAi.embed(any())).thenReturn(Mono.just(List.of(List.of(0.5, 0.25))));
        Mockito.when(chunks.searchByKeyword(any(), anyInt(), any())).thenReturn(Flux.just(chunk("keyword.txt")));
        Mockito.when(chunks.searchByVector(any(), anyInt(), any())).thenReturn(Flux.just(chunk("vector.txt")));
        Mockito.when(chunks.searchHybrid(any(), any(), anyInt(), any())).thenReturn(Flux.just(chunk("hybrid.txt")));
    }

    @Test
    void keywordModeDoesNotCallOpenAi() {
        search("{\"query\":\"kafka\",\"mode\":\"keyword\"}")
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.mode").isEqualTo("keyword")
                .jsonPath("$.embeddingMs").isEqualTo(0)
                .jsonPath("$.results[0].filename").isEqualTo("keyword.txt")
                .jsonPath("$.results[0].content").isEqualTo("text");

        Mockito.verify(openAi, Mockito.never()).embed(any());
        Mockito.verify(chunks).searchByKeyword(eq("kafka"), eq(10), isNull());
    }

    @Test
    void vectorModeEmbedsTheQuery() {
        search("{\"query\":\"kafka\",\"mode\":\"vector\",\"topK\":5}")
                .expectStatus().isOk()
                .expectBody().jsonPath("$.results[0].filename").isEqualTo("vector.txt");

        Mockito.verify(chunks).searchByVector(eq("[0.5,0.25]"), eq(5), isNull());
    }

    @Test
    void hybridIsTheDefaultMode() {
        search("{\"query\":\"kafka\"}")
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.mode").isEqualTo("hybrid")
                .jsonPath("$.results[0].filename").isEqualTo("hybrid.txt");
    }

    @Test
    void rejectsBlankQuery() {
        search("{\"query\":\" \"}")
                .expectStatus().isBadRequest()
                .expectBody().jsonPath("$.error").isEqualTo("query is required");
    }

    @Test
    void rejectsTopKOutOfRange() {
        search("{\"query\":\"kafka\",\"topK\":21}")
                .expectStatus().isBadRequest()
                .expectBody().jsonPath("$.error").isEqualTo("topK must be between 1 and 20");
    }

    @Test
    void rejectsUnknownMode() {
        search("{\"query\":\"kafka\",\"mode\":\"magic\"}")
                .expectStatus().isBadRequest();
    }

    @Test
    void explainsThatVectorSearchNeedsAnOpenAiKey() {
        properties.getOpenai().setApiKey("");

        search("{\"query\":\"kafka\",\"mode\":\"vector\"}")
                .expectStatus().isBadRequest()
                .expectBody().jsonPath("$.error").isEqualTo("OPENAI_API_KEY is not set; only keyword mode is available");
    }

    private WebTestClient.ResponseSpec search(String json) {
        return client.post().uri("/v1/search")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(json)
                .exchange();
    }

    private Chunk chunk(String filename) {
        Chunk chunk = new Chunk();
        chunk.setId(UUID.randomUUID());
        chunk.setDocumentId(UUID.randomUUID());
        chunk.setFilename(filename);
        chunk.setContent("text");
        return chunk;
    }
}

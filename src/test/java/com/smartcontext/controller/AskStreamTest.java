package com.smartcontext.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.smartcontext.config.AppProperties;
import com.smartcontext.model.Chunk;
import com.smartcontext.repository.ChunkRepository;
import com.smartcontext.service.AppMetrics;
import com.smartcontext.service.AskService;
import com.smartcontext.service.OpenAiService;
import com.smartcontext.service.RateLimitService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;

@WebFluxTest(controllers = {AskController.class, RestExceptionHandler.class})
@Import(AskService.class)
@ImportAutoConfiguration(JacksonAutoConfiguration.class)
@EnableConfigurationProperties(AppProperties.class)
@TestPropertySource(properties = "app.security.api-keys=")
class AskStreamTest {

    private final ObjectMapper json = new ObjectMapper();

    @Autowired
    private WebTestClient client;

    @Autowired
    private AppProperties properties;

    @MockitoBean
    private ChunkRepository chunks;

    @MockitoBean
    private OpenAiService openAi;

    @MockitoBean
    private AppMetrics metrics;

    @MockitoBean
    private RateLimitService rateLimitService;

    @BeforeEach
    void setUp() {
        properties.getOpenai().setApiKey("sk-test");
        Mockito.when(rateLimitService.allow(any())).thenReturn(Mono.just(true));
        Mockito.when(openAi.embed(any())).thenReturn(Mono.just(List.of(List.of(0.5))));
        Mockito.when(chunks.searchHybrid(any(), any(), anyInt(), any())).thenReturn(Flux.just(chunk()));
        Mockito.when(chunks.searchByKeyword(any(), anyInt(), any())).thenReturn(Flux.empty());
        Mockito.when(chunks.latest(anyInt(), any())).thenReturn(Flux.empty());
    }

    @Test
    void answerKeepsSpacesAndLineBreaksForStandardClients() {
        Mockito.when(openAi.streamChat(any(), any()))
                .thenReturn(Flux.just("Yes", ",", " a", " deficiency", "\n  indented line", " é"));

        List<Event> events = ask();

        assertEquals("Yes, a deficiency\n  indented line é", answer(events));
        assertEquals(List.of("status", "citation", "token", "done"),
                events.stream().map(Event::name).distinct().toList());
    }

    @Test
    void passagesAreSentTheSameWayWhenChatFails() {
        Mockito.when(openAi.streamChat(any(), any())).thenReturn(Flux.error(new IllegalStateException("down")));

        String answer = answer(ask());

        assertTrue(answer.startsWith("OpenAI is rate-limited or unavailable. Retrieved passages:\nnotes.txt #0\n"));
    }

    @Test
    void nothingFoundIsSentTheSameWay() {
        Mockito.when(chunks.searchHybrid(any(), any(), anyInt(), any())).thenReturn(Flux.empty());

        List<Event> events = ask();

        assertEquals("I do not know. Nothing relevant was found in the documents.", answer(events));
        assertEquals("insufficient-context", events.get(events.size() - 1).data());
    }

    private List<Event> ask() {
        String body = client.post().uri("/v1/ask")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"query\":\"hello\"}")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .returnResult()
                .getResponseBody();
        List<Event> events = new ArrayList<>();
        for (String block : body.split("\n\n")) {
            List<String> lines = Arrays.asList(block.split("\n"));
            String name = lines.stream().filter(line -> line.startsWith("event:"))
                    .map(line -> line.substring(6)).findFirst().orElse("");
            String data = String.join("\n", lines.stream().filter(line -> line.startsWith("data:"))
                    .map(line -> line.substring(5))
                    .map(value -> value.startsWith(" ") ? value.substring(1) : value)
                    .toList());
            events.add(new Event(name, data));
        }
        return events;
    }

    private String answer(List<Event> events) {
        StringBuilder answer = new StringBuilder();
        for (Event event : events) {
            if (event.name().equals("token")) {
                try {
                    answer.append(json.readTree(event.data()).get("text").asText());
                } catch (JsonProcessingException e) {
                    throw new AssertionError("token data is not JSON: " + event.data(), e);
                }
            }
        }
        return answer.toString();
    }

    private Chunk chunk() {
        Chunk chunk = new Chunk();
        chunk.setId(UUID.randomUUID());
        chunk.setDocumentId(UUID.randomUUID());
        chunk.setFilename("notes.txt");
        chunk.setContent("text");
        return chunk;
    }

    private record Event(String name, String data) {
    }
}

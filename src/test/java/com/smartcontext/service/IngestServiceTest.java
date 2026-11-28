package com.smartcontext.service;

import com.smartcontext.config.AppProperties;
import com.smartcontext.dto.DocumentUploadedEvent;
import com.smartcontext.repository.ChunkRepository;
import com.smartcontext.repository.DocumentRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class IngestServiceTest {

    private DocumentRepository documents;
    private ChunkRepository chunks;
    private OpenAiService openAi;
    private DocumentParserService parser;
    private AppProperties properties;
    private IngestService service;
    private UUID id;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        documents = mock(DocumentRepository.class);
        chunks = mock(ChunkRepository.class);
        parser = mock(DocumentParserService.class);
        openAi = mock(OpenAiService.class);
        TransactionalOperator transactions = mock(TransactionalOperator.class);
        properties = new AppProperties();
        properties.getOpenai().setApiKey("sk-test");
        id = UUID.randomUUID();
        service = new IngestService(documents, chunks, parser, openAi, properties,
                new AppMetrics(new SimpleMeterRegistry()), transactions);

        when(transactions.transactional(any(Mono.class))).thenAnswer(call -> call.getArgument(0));
        when(documents.claimForProcessing(eq(id), eq(false), any())).thenReturn(Mono.just(1));
        when(documents.markEmbedding(any(), anyInt(), anyInt())).thenReturn(Mono.just(true));
        when(documents.markReady(any(), anyInt(), any(), anyInt())).thenReturn(Mono.just(true));
        when(documents.markFailed(any(), anyInt(), any())).thenReturn(Mono.just(true));
        when(documents.heartbeat(any(), anyInt())).thenReturn(Mono.empty());
        when(parser.extractText(any(), any(), any())).thenReturn(Mono.just("text"));
        when(parser.chunk(any(), anyInt(), anyInt())).thenReturn(List.of("one", "two"));
        when(chunks.deleteByDocumentId(id)).thenReturn(Mono.empty());
        when(chunks.insert(any(), any(), anyInt(), any(), any())).thenReturn(Mono.empty());
    }

    @Test
    void marksReadyWithWarningWhenEmbeddingFails() {
        when(openAi.embed(any())).thenReturn(Mono.error(new IllegalStateException("openai down")));

        StepVerifier.create(service.handle(event())).verifyComplete();

        verify(documents).markReady(
                eq(id),
                eq(1),
                argThat((String warning) -> warning != null && warning.contains("keyword search only")),
                eq(2)
        );
        verify(chunks, times(2)).insert(any(), eq(id), anyInt(), any(), isNull());
    }

    @Test
    void marksReadyWithoutWarningWhenEmbeddingSucceeds() {
        when(openAi.embed(any())).thenReturn(Mono.just(List.of(List.of(0.1), List.of(0.2))));

        StepVerifier.create(service.handle(event())).verifyComplete();

        verify(documents).markReady(eq(id), eq(1), isNull(), eq(2));
    }

    @Test
    void marksReadyWithoutWarningWhenOpenAiIsNotConfigured() {
        properties.getOpenai().setApiKey("");

        StepVerifier.create(service.handle(event())).verifyComplete();

        verify(openAi, never()).embed(any());
        verify(documents).markReady(eq(id), eq(1), isNull(), eq(2));
    }

    @Test
    void skipsWhenAnotherAttemptHoldsTheDocument() {
        when(documents.claimForProcessing(eq(id), eq(false), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(event())).verifyComplete();

        verifyNoInteractions(parser, chunks);
    }

    @Test
    void supersededAttemptLeavesTheDocumentAlone() {
        properties.getOpenai().setApiKey("");
        when(documents.markReady(any(), anyInt(), any(), anyInt())).thenReturn(Mono.just(false));

        StepVerifier.create(service.handle(event())).verifyComplete();

        verify(documents, times(1)).markReady(any(), anyInt(), any(), anyInt());
        verify(documents, never()).markFailed(any(), anyInt(), any());
    }

    @Test
    void sendsHeartbeatsWhileProcessingAndStopsAfterwards() {
        properties.getOpenai().setApiKey("");
        properties.getIngest().setLease(Duration.ofSeconds(30));

        StepVerifier.withVirtualTime(() -> {
                    when(parser.extractText(any(), any(), any()))
                            .thenReturn(Mono.delay(Duration.ofSeconds(25)).thenReturn("text"));
                    return service.handle(event());
                })
                .thenAwait(Duration.ofMinutes(5))
                .verifyComplete();

        verify(documents, times(2)).heartbeat(id, 1);
    }

    @Test
    void unreadableFileFailsImmediatelyWithReadableReason() {
        AtomicInteger attempts = countingParserFailure(new IOException("Error: End-of-File, expected line"));

        StepVerifier.create(service.handle(event())).verifyComplete();

        assertEquals(1, attempts.get());
        verify(documents).markFailed(
                eq(id),
                eq(1),
                argThat((String reason) -> reason != null && reason.startsWith("could not read the file"))
        );
    }

    @Test
    void temporaryErrorIsRetriedThenFailsWithoutLeakingDetails() {
        AtomicInteger attempts = countingParserFailure(new RuntimeException("connection refused 127.0.0.1:5433"));

        StepVerifier.withVirtualTime(() -> service.handle(event()))
                .thenAwait(Duration.ofMinutes(1))
                .verifyComplete();

        assertEquals(4, attempts.get());
        verify(documents).markFailed(id, 1, "processing failed; reindex to retry");
    }

    @Test
    void emptyFileKeepsItsReason() {
        when(parser.chunk(any(), anyInt(), anyInt())).thenReturn(List.of());

        StepVerifier.create(service.handle(event())).verifyComplete();

        verify(documents).markFailed(id, 1, "no text in file");
    }

    private AtomicInteger countingParserFailure(Throwable error) {
        AtomicInteger attempts = new AtomicInteger();
        when(parser.extractText(any(), any(), any())).thenReturn(Mono.defer(() -> {
            attempts.incrementAndGet();
            return Mono.error(error);
        }));
        return attempts;
    }

    private DocumentUploadedEvent event() {
        return new DocumentUploadedEvent(id, "path", "a.txt", "text/plain");
    }
}

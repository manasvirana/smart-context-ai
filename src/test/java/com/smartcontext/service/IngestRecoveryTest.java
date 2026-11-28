package com.smartcontext.service;

import com.smartcontext.config.AppProperties;
import com.smartcontext.dto.DocumentUploadedEvent;
import com.smartcontext.model.Document;
import com.smartcontext.repository.DocumentRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class IngestRecoveryTest {

    private DocumentRepository documents;
    private IngestProducer producer;
    private IngestRecovery recovery;

    @BeforeEach
    void setUp() {
        documents = mock(DocumentRepository.class);
        producer = mock(IngestProducer.class);
        recovery = new IngestRecovery(documents, producer, new AppProperties(), new AppMetrics(new SimpleMeterRegistry()));
        when(documents.failExhausted(any(), anyInt(), any())).thenReturn(Mono.just(0L));
    }

    @Test
    void queuesStuckDocumentsAgain() {
        Document stuck = document("a.txt");
        when(documents.requestRecovery(any(), anyInt())).thenReturn(Flux.just(stuck));
        when(producer.publish(any())).thenReturn(Mono.empty());

        StepVerifier.create(recovery.recover()).verifyComplete();

        ArgumentCaptor<DocumentUploadedEvent> event = ArgumentCaptor.forClass(DocumentUploadedEvent.class);
        verify(producer).publish(event.capture());
        assertEquals(stuck.getId(), event.getValue().getDocumentId());
        assertEquals("a.txt", event.getValue().getOriginalFilename());
        assertFalse(event.getValue().isReindex());
    }

    @Test
    void oneFailedPublishDoesNotStopTheOthers() {
        when(documents.requestRecovery(any(), anyInt()))
                .thenReturn(Flux.fromIterable(List.of(document("a.txt"), document("b.txt"))));
        when(producer.publish(any()))
                .thenReturn(Mono.error(new IllegalStateException("kafka down")))
                .thenReturn(Mono.empty());

        StepVerifier.create(recovery.recover()).verifyComplete();

        verify(producer, times(2)).publish(any());
    }

    private Document document(String filename) {
        Document document = new Document();
        document.setId(UUID.randomUUID());
        document.setStoragePath("path");
        document.setOriginalFilename(filename);
        document.setContentType("text/plain");
        return document;
    }
}

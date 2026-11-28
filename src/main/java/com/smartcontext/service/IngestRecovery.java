package com.smartcontext.service;

import com.smartcontext.config.AppProperties;
import com.smartcontext.dto.DocumentUploadedEvent;
import com.smartcontext.model.Document;
import com.smartcontext.repository.DocumentRepository;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

@Component
public class IngestRecovery {

    private static final Logger log = LoggerFactory.getLogger(IngestRecovery.class);
    private static final String GAVE_UP = "processing did not finish after repeated attempts; reindex to retry";

    private final DocumentRepository documents;
    private final IngestProducer producer;
    private final AppProperties properties;
    private final AppMetrics metrics;
    private Disposable subscription;

    public IngestRecovery(
            DocumentRepository documents,
            IngestProducer producer,
            AppProperties properties,
            AppMetrics metrics
    ) {
        this.documents = documents;
        this.producer = producer;
        this.properties = properties;
        this.metrics = metrics;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        subscription = Flux.interval(properties.getIngest().getRecoveryInterval())
                .onBackpressureDrop()
                .concatMap(tick -> recover().onErrorResume(e -> {
                    log.warn("ingest recovery failed: {}", e.getMessage());
                    return Mono.empty();
                }))
                .subscribe();
    }

    Mono<Void> recover() {
        Duration lease = properties.getIngest().getLease();
        int maxAttempts = properties.getIngest().getMaxAttempts();
        return documents.failExhausted(lease, maxAttempts, GAVE_UP)
                .doOnNext(count -> {
                    if (count > 0) {
                        log.error("gave up on {} documents after {} attempts", count, maxAttempts);
                    }
                })
                .thenMany(documents.requestRecovery(lease, maxAttempts))
                .concatMap(this::republish)
                .then();
    }

    private Mono<Void> republish(Document document) {
        DocumentUploadedEvent event = new DocumentUploadedEvent(
                document.getId(),
                document.getStoragePath(),
                document.getOriginalFilename(),
                document.getContentType(),
                false
        );
        return producer.publish(event)
                .doOnSuccess(done -> {
                    log.warn("queued stuck document {} again", document.getId());
                    metrics.ingestRecovered();
                })
                .onErrorResume(e -> {
                    log.warn("could not queue stuck document {}: {}", document.getId(), e.getMessage());
                    return Mono.empty();
                });
    }

    @PreDestroy
    public void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
    }
}

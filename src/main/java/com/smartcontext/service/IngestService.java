package com.smartcontext.service;

import com.smartcontext.config.AppProperties;
import com.smartcontext.dto.DocumentUploadedEvent;
import com.smartcontext.repository.ChunkRepository;
import com.smartcontext.repository.DocumentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

@Service
public class IngestService {

    private static final Logger log = LoggerFactory.getLogger(IngestService.class);
    private static final int CHUNK_SIZE = 1200;
    private static final int OVERLAP = 200;
    private static final int NOT_CLAIMED = 0;
    private static final String EMBEDDING_WARNING = "embeddings unavailable, keyword search only; reindex to retry";
    private static final String NO_TEXT = "no text in file";
    private static final String UNREADABLE_FILE = "could not read the file; it may be corrupt, password protected or not UTF-8 text";
    private static final String PROCESSING_FAILED = "processing failed; reindex to retry";

    private final DocumentRepository documents;
    private final ChunkRepository chunks;
    private final DocumentParserService parser;
    private final OpenAiService openAi;
    private final AppProperties properties;
    private final AppMetrics metrics;
    private final TransactionalOperator transactions;

    public IngestService(
            DocumentRepository documents,
            ChunkRepository chunks,
            DocumentParserService parser,
            OpenAiService openAi,
            AppProperties properties,
            AppMetrics metrics,
            TransactionalOperator transactions
    ) {
        this.documents = documents;
        this.chunks = chunks;
        this.parser = parser;
        this.openAi = openAi;
        this.properties = properties;
        this.metrics = metrics;
        this.transactions = transactions;
    }

    public Mono<Void> handle(DocumentUploadedEvent event) {
        UUID id = event.getDocumentId();
        return documents.claimForProcessing(id, event.isReindex(), properties.getIngest().getLease())
                .defaultIfEmpty(NOT_CLAIMED)
                .flatMap(attempt -> attempt == NOT_CLAIMED ? skip(id) : run(event, attempt));
    }

    private Mono<Void> skip(UUID id) {
        return Mono.fromRunnable(() -> {
            log.info("skip duplicate ingest for {}", id);
            metrics.ingestSkipped();
        });
    }

    private Mono<Void> run(DocumentUploadedEvent event, int attempt) {
        UUID id = event.getDocumentId();
        Mono<Void> work = process(event, attempt)
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                        .maxBackoff(Duration.ofSeconds(8))
                        .filter(e -> !isPermanent(e))
                        .transientErrors(true)
                        .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
                .doOnSuccess(n -> metrics.ingestSuccess())
                .then()
                .onErrorResume(SupersededException.class, e -> {
                    log.warn("attempt {} for {} was superseded by a newer attempt", attempt, id);
                    return Mono.empty();
                })
                .onErrorResume(e -> {
                    log.error("ingest failed for {}", id, e);
                    metrics.ingestFailed();
                    return documents.markFailed(id, attempt, failureReason(e)).then();
                });
        return Mono.using(() -> keepAlive(id, attempt).subscribe(), heartbeat -> work, Disposable::dispose);
    }

    private Flux<Void> keepAlive(UUID id, int attempt) {
        return Flux.interval(properties.getIngest().getLease().dividedBy(3))
                .onBackpressureDrop()
                .concatMap(tick -> documents.heartbeat(id, attempt)
                        .onErrorResume(e -> {
                            log.warn("heartbeat failed for {}: {}", id, e.getMessage());
                            return Mono.empty();
                        }));
    }

    private static boolean isPermanent(Throwable e) {
        return e instanceof IllegalStateException || e instanceof IOException;
    }

    private static String failureReason(Throwable e) {
        if (e instanceof IOException) {
            return UNREADABLE_FILE;
        }
        if (NO_TEXT.equals(e.getMessage())) {
            return NO_TEXT;
        }
        return PROCESSING_FAILED;
    }

    private static Mono<Void> requireCurrentAttempt(Mono<Boolean> update) {
        return update.flatMap(applied -> applied ? Mono.empty() : Mono.error(new SupersededException()));
    }

    private Mono<Integer> process(DocumentUploadedEvent event, int attempt) {
        UUID id = event.getDocumentId();
        return parser.extractText(
                        Path.of(event.getStoragePath()),
                        event.getOriginalFilename(),
                        event.getContentType()
                )
                .flatMap(text -> {
                    List<String> pieces = parser.chunk(text, CHUNK_SIZE, OVERLAP);
                    if (pieces.isEmpty()) {
                        return Mono.error(new IllegalStateException(NO_TEXT));
                    }
                    Mono<List<String>> vectors = properties.getOpenai().configured()
                            ? requireCurrentAttempt(documents.markEmbedding(id, attempt, pieces.size()))
                            .then(openAi.embed(pieces)
                                    .map(list -> list.stream().map(ChunkRepository::toVectorLiteral).toList())
                                    .onErrorResume(e -> {
                                        log.warn("embeddings failed, saving text chunks only: {}", e.getMessage());
                                        return Mono.just(java.util.Collections.nCopies(pieces.size(), (String) null));
                                    }))
                            : Mono.just(java.util.Collections.nCopies(pieces.size(), (String) null));

                    return vectors.flatMap(embs -> {
                        boolean embeddingFailed = properties.getOpenai().configured() && embs.get(0) == null;
                        String warning = embeddingFailed ? EMBEDDING_WARNING : null;
                        Mono<Void> replaceChunks = chunks.deleteByDocumentId(id)
                                .thenMany(Flux.range(0, pieces.size())
                                        .concatMap(i -> chunks.insert(
                                                UUID.randomUUID(),
                                                id,
                                                i,
                                                pieces.get(i),
                                                embs.get(i)
                                        )))
                                .then(requireCurrentAttempt(documents.markReady(id, attempt, warning, pieces.size())));
                        return transactions.transactional(replaceChunks).thenReturn(pieces.size());
                    });
                });
    }
}

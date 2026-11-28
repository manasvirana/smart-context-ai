package com.smartcontext.service;

import com.smartcontext.config.AppProperties;
import com.smartcontext.dto.DocumentUploadedEvent;
import com.smartcontext.model.DocumentStatus;
import com.smartcontext.repository.ChunkRepository;
import com.smartcontext.repository.DocumentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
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

    public IngestService(
            DocumentRepository documents,
            ChunkRepository chunks,
            DocumentParserService parser,
            OpenAiService openAi,
            AppProperties properties,
            AppMetrics metrics
    ) {
        this.documents = documents;
        this.chunks = chunks;
        this.parser = parser;
        this.openAi = openAi;
        this.properties = properties;
        this.metrics = metrics;
    }

    public Mono<Void> handle(DocumentUploadedEvent event) {
        UUID id = event.getDocumentId();
        return documents.claimForProcessing(id, event.isReindex())
                .flatMap(claimed -> {
                    if (!claimed) {
                        log.info("skip duplicate ingest for {}", id);
                        metrics.ingestSkipped();
                        return Mono.empty();
                    }
                    return process(event)
                            .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                                    .maxBackoff(Duration.ofSeconds(8))
                                    .filter(e -> !isPermanent(e))
                                    .transientErrors(true)
                                    .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
                            .doOnSuccess(n -> metrics.ingestSuccess())
                            .then()
                            .onErrorResume(e -> {
                                log.error("ingest failed for {}", id, e);
                                metrics.ingestFailed();
                                return documents.updateStatus(id, DocumentStatus.FAILED, failureReason(e), null);
                            });
                });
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

    private Mono<Integer> process(DocumentUploadedEvent event) {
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
                            ? documents.updateStatus(id, DocumentStatus.EMBEDDING, null, pieces.size())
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
                        return chunks.deleteByDocumentId(id)
                                .thenMany(Flux.range(0, pieces.size())
                                        .concatMap(i -> chunks.insert(
                                                UUID.randomUUID(),
                                                id,
                                                i,
                                                pieces.get(i),
                                                embs.get(i)
                                        )))
                                .then(documents.updateStatus(id, DocumentStatus.READY, warning, pieces.size()))
                                .thenReturn(pieces.size());
                    });
                });
    }
}

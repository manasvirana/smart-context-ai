package com.smartcontext.repository;

import com.smartcontext.model.Document;
import com.smartcontext.model.DocumentStatus;
import io.r2dbc.spi.Readable;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.UUID;

@Repository
public class DocumentRepository {

    private static final String IN_PROGRESS = "status IN ('CHUNKING', 'EMBEDDING')";
    private static final String LEASE_EXPIRED = "updated_at < now() - make_interval(secs => :leaseSeconds)";

    private final DatabaseClient db;

    public DocumentRepository(DatabaseClient db) {
        this.db = db;
    }

    public Mono<Void> insert(UUID id, String filename, String contentType, String storagePath) {
        return db.sql("""
                        INSERT INTO documents (id, original_filename, content_type, storage_path, status)
                        VALUES (:id, :filename, :contentType, :storagePath, :status)
                        """)
                .bind("id", id)
                .bind("filename", filename)
                .bind("contentType", contentType == null ? "" : contentType)
                .bind("storagePath", storagePath)
                .bind("status", DocumentStatus.ACCEPTED.name())
                .then();
    }

    public Mono<Document> findById(UUID id) {
        return db.sql("SELECT * FROM documents WHERE id = :id")
                .bind("id", id)
                .map((row, meta) -> toDocument(row))
                .one();
    }

    public Mono<Void> updateStatus(UUID id, DocumentStatus status, String failureReason, Integer chunkCount) {
        var spec = db.sql("""
                        UPDATE documents
                        SET status = :status,
                            failure_reason = :failureReason,
                            chunk_count = COALESCE(:chunkCount, chunk_count),
                            updated_at = now()
                        WHERE id = :id
                        """)
                .bind("id", id)
                .bind("status", status.name());
        if (failureReason == null) {
            spec = spec.bindNull("failureReason", String.class);
        } else {
            spec = spec.bind("failureReason", failureReason);
        }
        if (chunkCount == null) {
            spec = spec.bindNull("chunkCount", Integer.class);
        } else {
            spec = spec.bind("chunkCount", chunkCount);
        }
        return spec.then();
    }

    public Mono<Integer> claimForProcessing(UUID id, boolean reindex, Duration lease) {
        String allowed = reindex
                ? "'READY','FAILED','ACCEPTED'"
                : "'ACCEPTED','FAILED'";
        return db.sql("""
                        UPDATE documents
                        SET status = :status,
                            failure_reason = NULL,
                            attempt = attempt + 1,
                            recovery_requested_at = NULL,
                            updated_at = now()
                        WHERE id = :id
                          AND (status IN (%s) OR (%s AND %s))
                        RETURNING attempt
                        """.formatted(allowed, IN_PROGRESS, LEASE_EXPIRED))
                .bind("status", DocumentStatus.CHUNKING.name())
                .bind("id", id)
                .bind("leaseSeconds", seconds(lease))
                .map((row, meta) -> row.get("attempt", Integer.class))
                .one();
    }

    public Mono<Void> heartbeat(UUID id, int attempt) {
        return db.sql("""
                        UPDATE documents
                        SET updated_at = now()
                        WHERE id = :id AND attempt = :attempt AND %s
                        """.formatted(IN_PROGRESS))
                .bind("id", id)
                .bind("attempt", attempt)
                .then();
    }

    public Mono<Boolean> markEmbedding(UUID id, int attempt, int chunkCount) {
        return transition(id, attempt, DocumentStatus.EMBEDDING, null, chunkCount);
    }

    public Mono<Boolean> markReady(UUID id, int attempt, String warning, int chunkCount) {
        return transition(id, attempt, DocumentStatus.READY, warning, chunkCount);
    }

    public Mono<Boolean> markFailed(UUID id, int attempt, String reason) {
        return transition(id, attempt, DocumentStatus.FAILED, reason, null);
    }

    public Flux<Document> requestRecovery(Duration lease, int maxAttempts) {
        return db.sql("""
                        UPDATE documents
                        SET recovery_requested_at = now()
                        WHERE id IN (
                            SELECT id FROM documents
                            WHERE %s
                              AND %s
                              AND attempt < :maxAttempts
                              AND (recovery_requested_at IS NULL
                                   OR recovery_requested_at < now() - make_interval(secs => :leaseSeconds))
                            FOR UPDATE SKIP LOCKED)
                        RETURNING *
                        """.formatted(IN_PROGRESS, LEASE_EXPIRED))
                .bind("leaseSeconds", seconds(lease))
                .bind("maxAttempts", maxAttempts)
                .map((row, meta) -> toDocument(row))
                .all();
    }

    public Mono<Long> failExhausted(Duration lease, int maxAttempts, String reason) {
        return db.sql("""
                        UPDATE documents
                        SET status = 'FAILED', failure_reason = :reason, updated_at = now()
                        WHERE %s AND %s AND attempt >= :maxAttempts
                        """.formatted(IN_PROGRESS, LEASE_EXPIRED))
                .bind("reason", reason)
                .bind("leaseSeconds", seconds(lease))
                .bind("maxAttempts", maxAttempts)
                .fetch()
                .rowsUpdated();
    }

    public Mono<Long> deleteById(UUID id) {
        return db.sql("DELETE FROM documents WHERE id = :id")
                .bind("id", id)
                .fetch()
                .rowsUpdated();
    }

    private Mono<Boolean> transition(UUID id, int attempt, DocumentStatus status, String failureReason, Integer chunkCount) {
        var spec = db.sql("""
                        UPDATE documents
                        SET status = :status,
                            failure_reason = :failureReason,
                            chunk_count = COALESCE(:chunkCount, chunk_count),
                            updated_at = now()
                        WHERE id = :id AND attempt = :attempt AND %s
                        """.formatted(IN_PROGRESS))
                .bind("id", id)
                .bind("attempt", attempt)
                .bind("status", status.name());
        spec = failureReason == null
                ? spec.bindNull("failureReason", String.class)
                : spec.bind("failureReason", failureReason);
        spec = chunkCount == null
                ? spec.bindNull("chunkCount", Integer.class)
                : spec.bind("chunkCount", chunkCount);
        return spec.fetch()
                .rowsUpdated()
                .map(rows -> rows > 0);
    }

    private static double seconds(Duration duration) {
        return duration.toMillis() / 1000.0;
    }

    private Document toDocument(Readable row) {
        Document doc = new Document();
        doc.setId(row.get("id", UUID.class));
        doc.setOriginalFilename(row.get("original_filename", String.class));
        doc.setContentType(row.get("content_type", String.class));
        doc.setStoragePath(row.get("storage_path", String.class));
        doc.setStatus(DocumentStatus.valueOf(row.get("status", String.class)));
        doc.setFailureReason(row.get("failure_reason", String.class));
        Integer chunks = row.get("chunk_count", Integer.class);
        doc.setChunkCount(chunks == null ? 0 : chunks);
        OffsetDateTime created = row.get("created_at", OffsetDateTime.class);
        OffsetDateTime updated = row.get("updated_at", OffsetDateTime.class);
        if (created != null) {
            doc.setCreatedAt(created.toInstant());
        }
        if (updated != null) {
            doc.setUpdatedAt(updated.toInstant());
        }
        return doc;
    }
}

package com.smartcontext.service;

import com.smartcontext.model.Document;
import com.smartcontext.model.DocumentStatus;
import com.smartcontext.repository.DocumentRepository;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.multipart.FilePart;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DocumentServiceTest {

    @Test
    void rejectsUnsupportedFileType() {
        FilePart file = mock(FilePart.class);
        when(file.filename()).thenReturn("malware.exe");
        DocumentService service = new DocumentService(
                Path.of("./data/uploads"),
                mock(DocumentRepository.class),
                mock(IngestProducer.class)
        );
        assertThrows(IllegalArgumentException.class, () -> service.upload(file));
    }

    @Test
    void reindexReplyDropsTheOldFailureReason() {
        DocumentRepository documents = mock(DocumentRepository.class);
        IngestProducer producer = mock(IngestProducer.class);
        Document failed = new Document();
        failed.setId(UUID.randomUUID());
        failed.setStoragePath("path");
        failed.setOriginalFilename("a.txt");
        failed.setStatus(DocumentStatus.FAILED);
        failed.setFailureReason("processing failed; reindex to retry");
        failed.setChunkCount(3);
        when(documents.findById(failed.getId())).thenReturn(Mono.just(failed));
        when(documents.updateStatus(any(), any(), any(), any())).thenReturn(Mono.empty());
        when(producer.publish(any())).thenReturn(Mono.empty());
        DocumentService service = new DocumentService(Path.of("./data/uploads"), documents, producer);

        StepVerifier.create(service.reindex(failed.getId()))
                .assertNext(reply -> {
                    assertEquals("ACCEPTED", reply.getStatus());
                    assertEquals("", reply.getFailureReason());
                    assertEquals(3, reply.getChunkCount());
                })
                .verifyComplete();
    }
}

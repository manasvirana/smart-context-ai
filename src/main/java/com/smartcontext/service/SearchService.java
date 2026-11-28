package com.smartcontext.service;

import com.smartcontext.config.AppProperties;
import com.smartcontext.dto.SearchHit;
import com.smartcontext.dto.SearchMode;
import com.smartcontext.dto.SearchRequest;
import com.smartcontext.dto.SearchResponse;
import com.smartcontext.model.Chunk;
import com.smartcontext.repository.ChunkRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.UUID;

@Service
public class SearchService {

    private static final int DEFAULT_TOP_K = 10;
    private static final int MAX_TOP_K = 20;

    private final ChunkRepository chunks;
    private final OpenAiService openAi;
    private final AppProperties properties;

    public SearchService(ChunkRepository chunks, OpenAiService openAi, AppProperties properties) {
        this.chunks = chunks;
        this.openAi = openAi;
        this.properties = properties;
    }

    public Mono<SearchResponse> search(SearchRequest request) {
        if (request.query() == null || request.query().isBlank()) {
            return Mono.error(new IllegalArgumentException("query is required"));
        }
        int topK = request.topK() == null ? DEFAULT_TOP_K : request.topK();
        if (topK < 1 || topK > MAX_TOP_K) {
            return Mono.error(new IllegalArgumentException("topK must be between 1 and " + MAX_TOP_K));
        }
        SearchMode mode = request.mode() == null ? SearchMode.HYBRID : request.mode();
        if (mode != SearchMode.KEYWORD && !properties.getOpenai().configured()) {
            return Mono.error(new IllegalArgumentException("OPENAI_API_KEY is not set; only keyword mode is available"));
        }

        String query = request.query().trim();
        Mono<String> embedding = mode == SearchMode.KEYWORD
                ? Mono.just("")
                : openAi.embed(List.of(query)).map(vectors -> ChunkRepository.toVectorLiteral(vectors.get(0)));

        return embedding.elapsed()
                .flatMap(embedded -> find(mode, query, embedded.getT2(), topK, request.documentIds())
                        .map(this::toHit)
                        .collectList()
                        .elapsed()
                        .map(found -> new SearchResponse(
                                mode,
                                mode == SearchMode.KEYWORD ? 0 : embedded.getT1(),
                                found.getT1(),
                                found.getT2()
                        )));
    }

    private Flux<Chunk> find(SearchMode mode, String query, String vector, int topK, List<UUID> documentIds) {
        return switch (mode) {
            case VECTOR -> chunks.searchByVector(vector, topK, documentIds);
            case KEYWORD -> chunks.searchByKeyword(query, topK, documentIds);
            case HYBRID -> chunks.searchHybrid(query, vector, topK, documentIds);
        };
    }

    private SearchHit toHit(Chunk chunk) {
        return new SearchHit(
                chunk.getId(),
                chunk.getDocumentId(),
                chunk.getFilename(),
                chunk.getChunkIndex(),
                chunk.getScore(),
                chunk.getContent()
        );
    }
}

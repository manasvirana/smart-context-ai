package com.smartcontext.dto;

import java.util.List;

public record SearchResponse(SearchMode mode, long embeddingMs, long searchMs, List<SearchHit> results) {
}

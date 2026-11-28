package com.smartcontext.dto;

import java.util.List;
import java.util.UUID;

public record SearchRequest(String query, SearchMode mode, List<UUID> documentIds, Integer topK) {
}

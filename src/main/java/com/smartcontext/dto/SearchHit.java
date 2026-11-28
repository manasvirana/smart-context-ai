package com.smartcontext.dto;

import java.util.UUID;

public record SearchHit(UUID chunkId, UUID documentId, String filename, int chunkIndex, double score, String content) {
}

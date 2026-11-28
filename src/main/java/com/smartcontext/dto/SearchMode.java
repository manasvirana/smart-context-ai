package com.smartcontext.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

public enum SearchMode {
    @JsonProperty("vector")
    VECTOR,
    @JsonProperty("keyword")
    KEYWORD,
    @JsonProperty("hybrid")
    HYBRID
}

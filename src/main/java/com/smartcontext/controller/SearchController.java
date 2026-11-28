package com.smartcontext.controller;

import com.smartcontext.dto.SearchRequest;
import com.smartcontext.dto.SearchResponse;
import com.smartcontext.service.SearchService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
public class SearchController {

    private final SearchService searchService;

    public SearchController(SearchService searchService) {
        this.searchService = searchService;
    }

    @PostMapping("/v1/search")
    public Mono<SearchResponse> search(@RequestBody SearchRequest request) {
        return searchService.search(request);
    }
}

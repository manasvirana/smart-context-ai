package com.smartcontext.controller;

import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

@RestController
public class HealthController {

    private static final Duration CHECK_TIMEOUT = Duration.ofSeconds(2);

    private final DatabaseClient db;
    private final ReactiveStringRedisTemplate redis;

    public HealthController(DatabaseClient db, ReactiveStringRedisTemplate redis) {
        this.db = db;
        this.redis = redis;
    }

    @GetMapping("/v1/health")
    public Mono<ResponseEntity<Map<String, String>>> health() {
        Mono<String> postgres = db.sql("SELECT 1 AS n")
                .map((row, meta) -> row.get("n", Integer.class))
                .one()
                .map(n -> Integer.valueOf(1).equals(n) ? "UP" : "DOWN")
                .timeout(CHECK_TIMEOUT)
                .onErrorReturn("DOWN");

        Mono<String> redisStatus = redis.hasKey("__health__")
                .map(ignored -> "UP")
                .timeout(CHECK_TIMEOUT)
                .onErrorReturn("DOWN");

        return Mono.zip(postgres, redisStatus)
                .map(tuple -> {
                    Map<String, String> body = new LinkedHashMap<>();
                    body.put("app", "UP");
                    body.put("postgres", tuple.getT1());
                    body.put("redis", tuple.getT2());
                    boolean healthy = body.values().stream().allMatch("UP"::equals);
                    HttpStatus status = healthy ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE;
                    return ResponseEntity.status(status).body(body);
                });
    }
}

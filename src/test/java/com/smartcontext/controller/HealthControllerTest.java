package com.smartcontext.controller;

import io.r2dbc.spi.Row;
import io.r2dbc.spi.RowMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.r2dbc.core.RowsFetchSpec;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.function.BiFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class HealthControllerTest {

    private RowsFetchSpec<Object> rows;
    private ReactiveStringRedisTemplate redis;
    private HealthController controller;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        DatabaseClient db = mock(DatabaseClient.class);
        DatabaseClient.GenericExecuteSpec query = mock(DatabaseClient.GenericExecuteSpec.class);
        rows = mock(RowsFetchSpec.class);
        redis = mock(ReactiveStringRedisTemplate.class);
        when(db.sql("SELECT 1 AS n")).thenReturn(query);
        when(query.map(ArgumentMatchers.<BiFunction<Row, RowMetadata, Object>>any())).thenReturn(rows);
        controller = new HealthController(db, redis);
    }

    @Test
    void returns200WhenEverythingIsUp() {
        when(rows.one()).thenReturn(Mono.just((Object) 1));
        when(redis.hasKey("__health__")).thenReturn(Mono.just(false));

        StepVerifier.create(controller.health())
                .assertNext(response -> {
                    assertEquals(HttpStatus.OK, response.getStatusCode());
                    assertEquals("UP", response.getBody().get("postgres"));
                    assertEquals("UP", response.getBody().get("redis"));
                })
                .verifyComplete();
    }

    @Test
    void returns503WhenRedisIsDown() {
        when(rows.one()).thenReturn(Mono.just((Object) 1));
        when(redis.hasKey("__health__")).thenReturn(Mono.error(new IllegalStateException("redis down")));

        StepVerifier.create(controller.health())
                .assertNext(response -> {
                    assertEquals(HttpStatus.SERVICE_UNAVAILABLE, response.getStatusCode());
                    assertEquals("DOWN", response.getBody().get("redis"));
                    assertEquals("UP", response.getBody().get("postgres"));
                })
                .verifyComplete();
    }

    @Test
    void returns503QuicklyWhenPostgresHangs() {
        when(rows.one()).thenReturn(Mono.never());
        when(redis.hasKey("__health__")).thenReturn(Mono.just(false));

        StepVerifier.withVirtualTime(() -> controller.health())
                .thenAwait(Duration.ofSeconds(3))
                .assertNext(response -> {
                    assertEquals(HttpStatus.SERVICE_UNAVAILABLE, response.getStatusCode());
                    assertEquals("DOWN", response.getBody().get("postgres"));
                })
                .verifyComplete();
    }
}

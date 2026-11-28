# Smart Context AI

[![CI](https://github.com/manasvirana/smart-context-ai/actions/workflows/ci.yml/badge.svg)](https://github.com/manasvirana/smart-context-ai/actions/workflows/ci.yml)

A document Q&A backend. Upload a PDF or text file and the API returns immediately while a Kafka worker parses, chunks and embeds it into Postgres (pgvector). `POST /v1/ask` then runs hybrid search over your documents and streams back citations followed by an answer.

It is an API, not a chat UI. OpenAI is used only for embeddings (`text-embedding-3-small`) and chat (`gpt-4o-mini`).

## Results

Both results come from scripts in [eval/](eval/), with the raw output committed in [eval/results/](eval/results/). They were measured on a single Windows laptop with the infrastructure in Docker.

### Crash recovery

[chaos.py](eval/chaos.py) uploads 20 documents of 1,000 chunks each, force-kills the app 5 times while it is saving, then checks the database.

| Check after 5 forced kills | Before | After |
| --- | --- | --- |
| Documents `READY` | 15 / 20 | **20 / 20** |
| Documents stuck while processing | 5 | **0** |
| Duplicate chunks | 0 | 0 |
| `READY` documents with a wrong chunk count | 0 | 0 |

**What was wrong.** The offset was committed correctly, so Kafka redelivered the interrupted message. But the document was still marked `CHUNKING`, so the duplicate check rejected the redelivery and nothing ever processed it again.

**The fix.** A heartbeat and a 60 second lease, a recovery job that queues stuck documents again, an attempt number so that only the newest attempt can write, and one transaction around replacing chunks and marking `READY`. Once the app is back, an interrupted document is queued again within about 75 seconds.

The "before" run used the first version of the script, which detected work in progress by watching chunk rows appear. The fix saves chunks in one transaction, so the final script detects work through database activity instead. The checks that are counted are the same.

### Retrieval

Measured on [SciFact](https://github.com/allenai/scifact) as distributed by [BEIR](https://github.com/beir-cellar/beir): 5,183 abstracts and 300 test claims with labelled relevant documents. The 809 train claims were used as the development set.

| Keyword search, 300 test queries | Before | After |
| --- | --- | --- |
| Recall@5 (95% bootstrap interval) | 0.059 (0.034 to 0.087) | **0.662** (0.614 to 0.714) |
| Recall@10 | 0.059 | **0.732** |
| MRR@10 | 0.063 | **0.566** |
| Queries with no results | 281 / 300 | **0 / 300** |
| Search latency p50 / p95 | 5 / 7 ms | 100 / 272 ms |

**What was wrong.** `plainto_tsquery` requires every word of the query to appear in one chunk, so natural sentences almost never matched.

**The fix.** Match any word and rank by `ts_rank`. The cost is latency, because far more rows now match and have to be ranked. The development set agrees with the test set (Recall@5 0.666).

### Keyword, vector and hybrid search

The same 300 test queries, after the keyword fix.

| Mode | Recall@5 (95% interval) | Recall@10 | MRR@10 | Search p50 / p95 |
| --- | --- | --- | --- | --- |
| Keyword | 0.662 (0.614 to 0.714) | 0.732 | 0.566 | 94 / 259 ms |
| Vector | **0.778** (0.732 to 0.824) | 0.851 | 0.679 | 22 / 61 ms |
| Hybrid | 0.772 (0.723 to 0.818) | 0.855 | 0.680 | 112 / 295 ms |

- **Vector search beats keyword search.** Recall@5 is 0.116 higher (95% paired bootstrap interval 0.062 to 0.168).
- **Hybrid does not beat vector search on this data.** The Recall@5 difference is -0.006 (-0.045 to +0.034), Recall@10 and MRR@10 are also within noise, and its search step is slower. The 809 development queries agree: Recall@5 is 0.666 for keyword, 0.804 for vector and 0.792 for hybrid.
- **Search time excludes embedding the query.** Vector and hybrid also need an OpenAI call for each new query, about 470 ms at the median in this run. Keyword search needs none.

`/v1/ask` still uses hybrid search. A likely reason it adds nothing is that the fusion gives the weaker keyword list the same weight as the vector list; that has not been tested.

To compare the modes of a saved run query by query: `python eval/compare.py eval/results/retrieval-modes-test.json`

<details>
<summary>Terminal output</summary>

Crash test before and after:

![Crash test before the fix](docs/images/crash-test-before.png)
![Crash test after the fix](docs/images/crash-test-after.png)

Keyword search before and after (the `-modified` marker on one baseline run came from the previous run's result file; the code was unchanged):

![Keyword search before the fix](docs/images/keyword-search-before.png)
![Keyword search after the fix](docs/images/keyword-search-after.png)

Keyword, vector and hybrid search on the test and development queries:

![Keyword, vector and hybrid search](docs/images/retrieval-modes.png)

</details>

## Highlights

- **Async ingest.** Upload returns `ACCEPTED` straight away; parsing and embedding run in a Kafka consumer.
- **Crash-safe processing.** Offsets are committed after the work, a conditional claim rejects duplicates, and stuck documents are recovered automatically.
- **Hybrid retrieval.** pgvector similarity and Postgres full-text search are merged with Reciprocal Rank Fusion.
- **Streaming answers.** Server-Sent Events deliver citations first, then tokens.
- **Degrades instead of failing.** If embeddings or chat fail, the API falls back to keyword search and returns the retrieved passages.
- **Operational basics.** Optional API keys, per-key rate limiting in Redis, upload limit, health checks, embedding cache, Flyway migrations, Prometheus metrics, CI.

## Architecture

Ingest:

```mermaid
flowchart LR
    C["Client"] -->|"POST /v1/documents"| API["Spring WebFlux API"]
    API -->|"save file"| DISK[("Local disk")]
    API -->|"insert row: ACCEPTED"| PG[("Postgres + pgvector")]
    API -->|"publish event"| K["Kafka: document.uploaded"]
    K --> W["Ingest consumer"]
    W -->|"claim row"| PG
    W -->|"parse + chunk"| W2["PDFBox / text"]
    W -->|"embed"| O["OpenAI embeddings"]
    W -->|"cache vectors"| R[("Redis")]
    W -->|"chunks + READY in one transaction"| PG
    S["Recovery job"] -->|"find stuck documents"| PG
    S -->|"queue again"| K
```

Ask:

```mermaid
flowchart LR
    C["Client"] -->|"POST /v1/ask"| F["API key + rate limit filters"]
    F --> A["AskService"]
    A -->|"embed query"| O["OpenAI embeddings"]
    A -->|"hybrid search + RRF"| PG[("Postgres + pgvector")]
    A -->|"stream chat"| L["OpenAI chat"]
    A -->|"SSE: status, citation, token, done"| C
```

Document lifecycle: `ACCEPTED` → `CHUNKING` → `EMBEDDING` → `READY`, or `FAILED` (the reason is in `failureReason`). `EMBEDDING` only appears when an OpenAI key is configured.

## Stack

| Layer | Choice |
| --- | --- |
| API | Java 21, Spring Boot 3.4, WebFlux |
| Database | Postgres 16 + pgvector (HNSW and GIN indexes), R2DBC; Flyway over JDBC at startup |
| Queue | Kafka (`document.uploaded`), reactor-kafka |
| Cache / rate limit | Redis |
| Parsing | PDFBox and plain-text files |
| Metrics | Actuator, Micrometer, Prometheus scrape |
| Build / CI | Gradle wrapper, GitHub Actions |

## Quick start

Prerequisites: Docker Desktop and JDK 21.

1. Create your local env file. It is gitignored.

   ```bash
   cp .env.example .env
   ```

   On Windows PowerShell: `Copy-Item .env.example .env`

2. Edit `.env`:

   ```
   DB_PASSWORD=choose-a-password
   OPENAI_API_KEY=sk-...
   APP_API_KEYS=
   ```

   `OPENAI_API_KEY` needs OpenAI **API** credit (a ChatGPT subscription does not cover it). Without it, ingest and keyword search still work, chunks are stored without vectors, and `/v1/ask` returns an error event. Leave `APP_API_KEYS` empty to run without API keys.

3. Start Postgres, Redis and Kafka, then the app:

   ```bash
   docker compose up -d
   ./gradlew bootRun
   ```

   On Windows PowerShell: `.\gradlew bootRun`

4. Check it:

   ```bash
   curl http://localhost:8080/v1/health
   ```

   Expected: `{"app":"UP","postgres":"UP","redis":"UP"}`

Postgres is published on host port **5433** because 5432 is often taken. Changing `DB_PASSWORD` after the first start requires `docker compose down -v`, because Postgres only reads it when the volume is created.

## Try it

On Windows PowerShell use `curl.exe`, or Postman.

```bash
curl -F "file=@notes.txt" http://localhost:8080/v1/documents
curl http://localhost:8080/v1/documents/<documentId>
curl -X POST http://localhost:8080/v1/search \
  -H "Content-Type: application/json" \
  -d '{"query":"async ingestion","mode":"keyword"}'
curl -N -X POST http://localhost:8080/v1/ask \
  -H "Content-Type: application/json" \
  -d '{"query":"What does it use for async ingestion?"}'
```

When `APP_API_KEYS` is set, add `-H "X-API-Key: <your key>"` to each request. `/v1/health` and `/actuator/*` stay public.

Abridged ask response:

```
event:status
data:searching

event:citation
data:[{"chunkId":"...","documentId":"...","filename":"notes.txt","chunkIndex":0,"score":0.0328}]

event:token
data:{"text":"Kafka"}

event:done
data:ok
```

## API

| Method | Path | Success | Notes |
| --- | --- | --- | --- |
| GET | `/v1/health` | 200 | Postgres and Redis status; 503 if either is down |
| POST | `/v1/documents` | 200 | Multipart field `file`, up to 20 MB. Returns `{documentId, status}` |
| GET | `/v1/documents/{id}` | 200 | Poll until `READY` or `FAILED` |
| POST | `/v1/documents/{id}/reindex` | 200 | Re-runs ingest on the stored file |
| DELETE | `/v1/documents/{id}` | 204 | Chunks are removed by cascade, the file is deleted best-effort |
| POST | `/v1/search` | 200 | Ranked chunks without an LLM answer |
| POST | `/v1/ask` | 200 (SSE) | Body: `{"query": "...", "documentIds": [...]}` |

- `{id}` must be a UUID (36 characters, no braces).
- `documentIds` is optional. Omit it or send `[]` to search every document.
- Supported file types: `.pdf`, `.txt`, `.md`, `.log`, `.java`, `.py`, `.js`, `.ts`, `.json`.
- Search body: `query`, `mode` (`vector`, `keyword` or `hybrid`, the default), `documentIds`, and `topK` (1 to 20, default 10). The response has `mode`, `embeddingMs`, `searchMs` and `results`. `vector` and `hybrid` need an OpenAI key.
- Ask SSE events: `status`, `citation` (chunk id, document id, filename, chunk index, score), `token`, `done`. Each `token` is JSON, `{"text": "..."}`, so spaces and line breaks survive the SSE format; join the `text` values to build the answer. Failures such as an empty query or a missing OpenAI key arrive as an `error` event on a 200 response. When nothing relevant exists, `done` carries `insufficient-context`.

Errors from the REST endpoints use `{"error": "..."}`:

| Status | When |
| --- | --- |
| 400 | Invalid input, unsupported file type, or the id is not a UUID |
| 401 | `APP_API_KEYS` is set and `X-API-Key` is missing or wrong |
| 404 | Unknown path or document (`GET` on an unknown document returns an empty body) |
| 405 / 415 | Wrong method or content type |
| 413 | Upload larger than 20 MB |
| 429 | More than 60 requests in a minute for the same key |
| 500 | Unexpected error; details are logged, not returned |

## How it works

- **Upload.** The file is stored on disk, a `documents` row is inserted as `ACCEPTED`, and an event keyed by document id is published to Kafka (`acks=all`, idempotent producer).
- **Claiming.** A single conditional `UPDATE` moves the row to `CHUNKING` and increments its `attempt`. It succeeds only for `ACCEPTED` or `FAILED` documents (reindex also allows `READY`), or for a document whose lease has expired. Otherwise the message is skipped as a duplicate.
- **Delivery.** The offset is committed after ingest completes. A message that fails is retried up to 5 times with exponential backoff, and the whole consumer stream restarts with backoff if it fails.
- **Recovery.** A working attempt refreshes the row every 20 seconds. Every 15 seconds a job finds documents silent for 60 seconds and publishes their events again. After 10 attempts a document is marked `FAILED`.
- **Fencing.** The ingest worker can change a document only with the current attempt number. Chunks are replaced and the document marked `READY` in one transaction, so a superseded attempt rolls back. A unique constraint prevents two chunks at the same position.
- **Chunking.** Fixed-size chunks of 1200 characters with 200 characters of overlap.
- **Embeddings.** Cached in Redis for 24 hours, keyed by a SHA-256 of model and text. Chunks are sent to OpenAI in batches of 100. If OpenAI is unavailable during ingest, chunks are saved without vectors so keyword search still works; the document is still `READY`, with `failureReason` saying so, and reindex retries the embeddings.
- **Retrieval.** Only `READY` documents are searched. The top 20 chunks by cosine distance and the top 20 by full-text rank (matching any query word) are merged with Reciprocal Rank Fusion, `score = 1/(60 + vector rank) + 1/(60 + keyword rank)`, and the best 8 go into the prompt. If the query embedding fails, it falls back to keyword search, then to the latest chunks.
- **Answering.** The prompt tells the model to answer only from the supplied context. OpenAI 429 responses are retried twice; if chat still fails, the retrieved passages are streamed instead.
- **Rate limiting.** A fixed one-minute window per API key (or `anonymous`), counted in Redis. If Redis is down, requests are allowed.
- **Reactive stack.** WebFlux and R2DBC on the request path. PDF parsing is blocking, so it runs on the bounded-elastic scheduler. Flyway uses JDBC once at startup.

## Reproduce the results

Needs Python 3.9 or newer (standard library only), with `docker compose up -d` running.

Crash test (uses its own database, no OpenAI calls):

```bash
./gradlew bootJar
python eval/chaos.py --label my-run
```

Retrieval (the `eval` profile uses a separate database on port 8081 with API keys and rate limiting off, so keep it local):

```bash
docker compose exec postgres psql -U smartcontext -d postgres -c "CREATE DATABASE scifact"
./gradlew bootJar
java -jar build/libs/smart-context-ai-0.0.1-SNAPSHOT.jar "--spring.profiles.active=eval"
```

In a second terminal:

```bash
python eval/download.py
python eval/upload.py
python eval/evaluate.py --label my-run --split test
```

With an OpenAI key in `.env`, restart the app, run `python eval/upload.py --reindex`, and add `--modes keyword vector hybrid` to the last command.

SciFact is by Wadden et al. (2020) and is downloaded at run time, not stored here. Its authors license the claims under CC BY 4.0 and the abstracts under ODC-By 1.0.

## Configuration

| Variable | Purpose |
| --- | --- |
| `DB_PASSWORD` | Postgres password, read from `.env` by Docker Compose and by the app |
| `OPENAI_API_KEY` | Embeddings and chat |
| `APP_API_KEYS` | Comma-separated API keys. Empty means the API is open |

Variables set in your shell override `.env`. Other settings live in [application.yml](src/main/resources/application.yml):

| Property | Default |
| --- | --- |
| `spring.webflux.multipart.max-disk-usage-per-part` | `20MB` |
| `app.rate-limit.requests-per-minute` | `60` |
| `app.cache.embedding-ttl` | `24h` |
| `app.ingest.lease` / `recovery-interval` / `max-attempts` | `60s` / `15s` / `10` |
| `app.openai.embedding-model` / `chat-model` | `text-embedding-3-small` / `gpt-4o-mini` |
| `app.upload-dir` | `./data/uploads` |
| `app.kafka.topic` / `group-id` | `document.uploaded` / `smart-context-ingest` |

The `embedding` column is `vector(1536)`, which matches `text-embedding-3-small`. Switching to a model with a different dimension needs a new migration.

## Testing

```bash
./gradlew test
```

Unit and WebFlux slice tests cover chunking, file-type validation, error status codes, the upload limit, health checks, the API-key filter, rate limiting, search modes, embedding batches, consumer retries and commit order, and ingest claiming, heartbeats and recovery. GitHub Actions runs them on every push. They use mocks and a local fake OpenAI server; the checks against real Postgres and Kafka are the crash test and the retrieval evaluation, which are run by hand.

## Metrics

`GET /actuator/prometheus` exposes counters such as `smartcontext_ingest_total` (including `result="recovered"`), `smartcontext_retrieval_total`, `smartcontext_openai_total`, `smartcontext_cache_total` and `smartcontext_rate_limit_total`.

## Project layout

```
src/main/java/com/smartcontext/
  controller/    HTTP endpoints and error mapping
  service/       ingest and recovery, search, ask, OpenAI client, cache, rate limit, metrics
  repository/    R2DBC queries (documents, chunks, search)
  filter/        API key and rate-limit web filters
  dto/ model/    request, response and domain types
  config/        properties, Kafka, transaction and WebClient beans
src/main/resources/db/migration/   Flyway migrations
eval/                              retrieval evaluation, crash test and their results
```

## Known limitations

- **Documents can stay `ACCEPTED`.** If Kafka is unavailable during upload, or the database stays down through all retries, the message is lost and the document needs a reindex. There is no outbox or dead-letter topic.
- **Keyword latency.** Matching any word raised p95 search latency from 7 ms to 272 ms on 9,189 chunks, and it will grow with the corpus.
- **Hybrid adds nothing measurable yet.** On SciFact it ties vector search at a higher search latency. Exact-term lookups such as names or error codes are not benchmarked.
- **Answer quality is not measured.** The benchmarks cover retrieval, not whether answers are correct.
- **Citations show what was retrieved.** Every retrieved passage is cited, even when the answer is "I do not know".
- **Sequential ingest.** One document is processed at a time; adding embeddings to the 5,183 SciFact documents took about 63 minutes.
- **Single node.** Uploaded files live on local disk and Kafka runs as one broker, so this is a single-instance setup.
- **Shared API keys.** Any valid key can read, reindex and delete every document; there is no per-user ownership.
- **Simple chunking.** Fixed-size character windows rather than sentence or section boundaries.
- **Public actuator.** Metrics endpoints are unauthenticated so Prometheus can scrape them.
- **OpenAI only.** Embeddings and chat both depend on one provider.

## Demo

### Streamed answer with citations

Postman lists the newest event first, so read from the bottom up.

![Streamed answer with citations](docs/images/ask-stream.png)

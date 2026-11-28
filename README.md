# Smart Context AI

[![CI](https://github.com/manasvirana/smart-context-ai/actions/workflows/ci.yml/badge.svg)](https://github.com/manasvirana/smart-context-ai/actions/workflows/ci.yml)

A document Q&A (RAG) backend with tested crash recovery and measured retrieval. Upload a PDF or text file and the API returns immediately while a Kafka worker parses, chunks and embeds it into Postgres. Search it by keyword, meaning or both, or ask a question and get citations followed by a streamed answer.

**Java 21 · Spring WebFlux · Kafka · PostgreSQL + pgvector · Redis · OpenAI · Python (benchmarks and crash testing)**

## Results

Measured on one laptop with scripts in [eval/](eval/); raw output is in [eval/results/](eval/results/).

### Crash recovery

20 documents of 1,000 chunks each, with the app force-killed 5 times while saving. Embeddings were switched off, so the test covers parsing, chunking and saving.

| After 5 forced kills | Before | After |
| --- | --- | --- |
| Documents `READY` | 15 / 20 | **20 / 20** |
| Documents stuck | 5 | **0** |
| Duplicate or partial chunks in `READY` documents | 0 | 0 |

The checks are identical in both runs; the script's detection of in-progress work changed when chunk writes became transactional.

### Retrieval

[SciFact](https://github.com/allenai/scifact): 5,183 abstracts, 300 labelled test queries.

| Search | Recall@5 (95% interval) | Recall@10 | MRR@10 | No results | p50 / p95 |
| --- | --- | --- | --- | --- | --- |
| Keyword, all words required (before) | 0.059 (0.034–0.087) | 0.059 | 0.063 | 281 | 5 / 7 ms |
| Keyword, any word | 0.662 (0.614–0.714) | 0.732 | 0.566 | 0 | 94 / 259 ms |
| Vector | **0.778** (0.732–0.824) | 0.851 | 0.679 | 0 | 22 / 61 ms |
| Hybrid (rank fusion) | 0.772 (0.723–0.818) | 0.855 | 0.680 | 0 | 112 / 295 ms |

- Vector beats any-word keyword search by 0.116 Recall@5 (95% paired bootstrap 0.062 to 0.168).
- Hybrid is statistically indistinguishable from vector (-0.006, -0.045 to +0.034) and slower to search.
- Latency covers the database search only. Vector and hybrid also embed each new query with OpenAI, about 470 ms at the median.
- 809 development queries agree: 0.666 keyword, 0.804 vector, 0.792 hybrid.

<details>
<summary>Terminal output</summary>

![Crash test before](docs/images/crash-test-before.png)
![Crash test after](docs/images/crash-test-after.png)
![Keyword search before](docs/images/keyword-search-before.png)
![Keyword search after](docs/images/keyword-search-after.png)
![Keyword, vector and hybrid search](docs/images/retrieval-modes.png)

</details>

## Architecture

```mermaid
flowchart LR
    C["Client"] -->|"upload"| API["WebFlux API"]
    API -->|"save file"| D[("Disk")]
    API -->|"row: ACCEPTED"| PG[("Postgres + pgvector")]
    API -->|"event"| K["Kafka"]
    K --> W["Ingest worker"]
    D -->|"read file"| W
    W -->|"embed"| O["OpenAI"]
    W -->|"cache"| R[("Redis")]
    W -->|"chunks + READY"| PG
    J["Recovery job"] -->|"find stuck"| PG
    J -->|"requeue"| K
    C -->|"search / ask"| API
    API -->|"retrieve"| PG
    API -->|"generate"| O
```

`ACCEPTED` → `CHUNKING` → `EMBEDDING` → `READY` or `FAILED`

## How it works

**Reliable ingest**
- Idempotent Kafka producer (`acks=all`); offsets committed only after processing, with retries and automatic consumer restart.
- A conditional `UPDATE` claims each document, so redelivered messages are skipped.
- Heartbeats and a 60 s lease detect dead workers; a recovery job requeues their documents (after 10 attempts they become `FAILED`).
- Attempt-number fencing, one transaction for chunks plus `READY`, and a unique constraint prevent stale or duplicate writes.

**Retrieval and answers**
- 1,200-character chunks with 200 overlap, embedded in batches of 100 and cached in Redis for 24 hours.
- pgvector (HNSW) and Postgres full-text search (GIN), merged with Reciprocal Rank Fusion; only `READY` documents are searched.
- `/v1/ask` sends citations first, then streams an answer from a model instructed to use only the retrieved passages.
- If OpenAI fails, documents are still keyword-searchable and `/v1/ask` returns the matching passages.

**Operations**
- Optional API keys, Redis rate limiting (60 requests a minute, fails open), 20 MB upload limit.
- Health checks that return 503, Prometheus metrics, Flyway migrations, GitHub Actions CI.

## Quick start

Needs Docker and JDK 21.

```bash
cp .env.example .env
docker compose up -d
./gradlew bootRun
```

After copying, set `DB_PASSWORD` in `.env` before starting the containers. `OPENAI_API_KEY` (API credit required) enables embeddings and answers; without it, upload and keyword search still work. On Windows use `Copy-Item` and `.\gradlew`.

Try it from a second terminal with a sample file, in bash (Git Bash on Windows). Any `.pdf` or `.txt` file works too.

```bash
echo "Smart Context AI uses Kafka for asynchronous ingestion." > notes.txt

curl -F "file=@notes.txt" http://localhost:8080/v1/documents

curl http://localhost:8080/v1/documents/<documentId>

curl -X POST http://localhost:8080/v1/search \
  -H "Content-Type: application/json" \
  -d '{"query":"Kafka ingestion","mode":"keyword"}'

curl -N -X POST http://localhost:8080/v1/ask \
  -H "Content-Type: application/json" \
  -d '{"query":"What is used for asynchronous ingestion?"}'
```

Replace `<documentId>` with the id returned by the upload, and wait for `READY` before searching. `/v1/ask` needs the OpenAI key.

## API

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/v1/documents` | Upload (multipart field `file`); returns `documentId` |
| GET | `/v1/documents/{id}` | Status, chunk count and failure reason |
| POST | `/v1/documents/{id}/reindex` | Process the stored file again |
| DELETE | `/v1/documents/{id}` | Delete the document and its chunks |
| POST | `/v1/search` | Ranked chunks: `query`, `mode` (`vector`, `keyword` or default `hybrid`), `topK` (1 to 20, default 10), `documentIds` |
| POST | `/v1/ask` | Server-Sent Events: `status`, `citation`, `token`, `done`, `error` |
| GET | `/v1/health` | 200 when Postgres and Redis are up, otherwise 503 |

- Each `token` is JSON, `{"text": "..."}`; join the values to build the answer.
- `/v1/ask`, vector search and hybrid search need the OpenAI key.
- File types: `.pdf`, `.txt`, `.md`, `.log`, `.java`, `.py`, `.js`, `.ts`, `.json`. Text files must be UTF-8.
- REST errors are `{"error": "..."}` with 400, 401, 404, 405, 413, 415, 429 or 500; an unknown document on `GET` is an empty 404.
- With `APP_API_KEYS` set (comma-separated), send `X-API-Key` on every route except `/v1/health` and `/actuator/*`.

Other settings, including the lease, rate limit and models, are in [application.yml](src/main/resources/application.yml).

## Tests and benchmarks

```bash
./gradlew test
```

51 unit and web-layer tests run in CI. The benchmarks are run by hand against real Postgres, Kafka and Redis, with the Compose services up (Python 3.9+, no extra packages):

```bash
./gradlew bootJar
python eval/chaos.py --label my-run
```

For retrieval, create a separate database and start the app with the `eval` profile (port 8081, no auth or rate limit, local use only):

```bash
docker compose exec postgres psql -U smartcontext -d postgres -c "CREATE DATABASE scifact"
java -jar build/libs/smart-context-ai-0.0.1-SNAPSHOT.jar "--spring.profiles.active=eval"
```

Then, in a second terminal:

```bash
python eval/download.py
python eval/upload.py
python eval/evaluate.py --label my-run --split test --modes keyword vector hybrid
python eval/compare.py eval/results/my-run-test.json
```

`vector` and `hybrid` need an OpenAI key set before upload. SciFact (Wadden et al., 2020; claims CC BY 4.0, abstracts ODC-By 1.0) is downloaded at run time through [BEIR](https://github.com/beir-cellar/beir).

## Limitations

- A document can stay `ACCEPTED` until reindexed if its job is lost: the app dies between saving the upload and publishing it, Kafka is down at upload, or the database stays down through all retries. There is no outbox or dead-letter topic.
- `/v1/ask` uses hybrid search, which has shown no gain over vector search. Answer quality and exact-term queries are not benchmarked.
- Citations list every retrieved passage, even when the answer is "I do not know"; there is no relevance threshold.
- Chunks are fixed-size character windows, not split by sentence or section.
- Documents are processed one at a time (embedding 5,183 took about 63 minutes), and keyword latency grows with the corpus.
- Single-node setup: local file storage and one Kafka broker.
- The API is open unless `APP_API_KEYS` is set. Keys are shared with no per-user ownership, and metrics endpoints are public.

## Demo

A streamed answer in Postman, newest event first:

![Streamed answer with citations](docs/images/ask-stream.png)

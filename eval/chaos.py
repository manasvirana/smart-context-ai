import argparse
import json
import random
import subprocess
import time
import urllib.error
from datetime import datetime, timezone

from common import EVAL_DIR, RESULTS_DIR, request
from evaluate import git_revision
from upload import multipart

ROOT = EVAL_DIR.parent
JAR = ROOT / "build" / "libs" / "smart-context-ai-0.0.1-SNAPSHOT.jar"
LOG = ROOT / "data" / "chaos-app.log"
DATABASE = "chaos"
PORT = 8083
URL = f"http://localhost:{PORT}"
CHUNK_STEP = 1000
SETTLE_SECONDS = 90
STARTUP_SECONDS = 120
KAFKA_TOPICS = "/opt/kafka/bin/kafka-topics.sh"

INVARIANTS = """
SELECT count(*),
       count(*) FILTER (WHERE status = 'READY'),
       count(*) FILTER (WHERE status IN ('CHUNKING', 'EMBEDDING')),
       count(*) FILTER (WHERE status = 'ACCEPTED'),
       count(*) FILTER (WHERE status = 'FAILED'),
       (SELECT coalesce(sum(copies - 1), 0)
          FROM (SELECT count(*) AS copies FROM chunks GROUP BY document_id, chunk_index HAVING count(*) > 1) d),
       count(*) FILTER (WHERE status = 'READY'
          AND chunk_count <> (SELECT count(*) FROM chunks c WHERE c.document_id = documents.id))
FROM documents
"""


def compose(*command):
    done = subprocess.run(
        ["docker", "compose", "exec", "-T", *command], cwd=ROOT, capture_output=True, text=True
    )
    if done.returncode != 0:
        raise SystemExit(f"docker command failed: {done.stderr.strip()}")
    return done.stdout.strip()


def sql(query, database=DATABASE):
    output = compose("postgres", "psql", "-U", "smartcontext", "-d", database, "-t", "-A", "-F", "|", "-c", query)
    return [line.split("|") for line in output.splitlines() if line]


def healthy():
    try:
        return request(URL, "GET", "/v1/health", timeout=3)[0] == 200
    except (urllib.error.URLError, OSError):
        return False


def start_app(topic, group, extra, log):
    database = f"127.0.0.1:5433/{DATABASE}"
    command = [
        "java", "-jar", str(JAR),
        "--spring.profiles.active=eval",
        f"--server.port={PORT}",
        f"--spring.r2dbc.url=r2dbc:postgresql://{database}",
        f"--spring.datasource.url=jdbc:postgresql://{database}",
        f"--spring.flyway.url=jdbc:postgresql://{database}",
        f"--app.kafka.topic={topic}",
        f"--app.kafka.group-id={group}",
        f"--app.upload-dir={ROOT / 'data' / 'chaos-uploads'}",
        "--app.openai.api-key=",
        *extra,
    ]
    process = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + STARTUP_SECONDS
    while not healthy():
        if process.poll() is not None or time.monotonic() > deadline:
            process.kill()
            raise SystemExit(f"the app did not start; see {LOG}")
        time.sleep(1)
    return process


def document_text(number, chunks):
    lines, size = [], 0
    while size < chunks * CHUNK_STEP:
        line = f"document {number} line {len(lines)}: the quick brown fox jumps over the lazy dog"
        lines.append(line)
        size += len(line) + 1
    return "\n".join(lines)


def upload_documents(count, chunks):
    for number in range(count):
        body, headers = multipart(f"chaos-{number:03}.txt", document_text(number, chunks))
        status, payload = request(URL, "POST", "/v1/documents", body, headers)
        if status != 200:
            raise SystemExit(f"upload failed: {status} {payload[:200]!r}")


def chunks_in_progress():
    rows = sql(
        "SELECT d.id, count(c.id) FROM documents d JOIN chunks c ON c.document_id = d.id "
        "WHERE d.status IN ('CHUNKING', 'EMBEDDING') GROUP BY d.id"
    )
    return {document: int(count) for document, count in rows}


def wait_for_active_document():
    previous = chunks_in_progress()
    deadline = time.monotonic() + SETTLE_SECONDS
    while time.monotonic() < deadline:
        current = chunks_in_progress()
        for document, count in current.items():
            if count != previous.get(document, 0):
                return document
        previous = current
    return None


def snapshot():
    return sql(
        "SELECT (SELECT string_agg(status, ',' ORDER BY id) FROM documents), (SELECT count(*) FROM chunks)"
    )


def wait_until_settled():
    last, changed_at = None, time.monotonic()
    while time.monotonic() - changed_at < SETTLE_SECONDS:
        current = snapshot()
        statuses = current[0][0].split(",")
        if all(status in ("READY", "FAILED") for status in statuses):
            return
        if current != last:
            last, changed_at = current, time.monotonic()
        time.sleep(3)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", required=True)
    parser.add_argument("--kills", type=int, default=5)
    parser.add_argument("--documents", type=int, default=20)
    parser.add_argument("--chunks", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--app-arg", action="append", default=[])
    args = parser.parse_args()

    if not JAR.exists():
        raise SystemExit("app jar not found; run: gradlew bootJar")
    if healthy():
        raise SystemExit(f"something is already running on port {PORT}")

    run = datetime.now().strftime("%Y%m%d%H%M%S")
    topic, group = f"chaos.uploaded.{run}", f"chaos-{run}"
    sql(f"DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)", "postgres")
    sql(f"CREATE DATABASE {DATABASE}", "postgres")
    LOG.parent.mkdir(exist_ok=True)
    delays = random.Random(args.seed)
    started = time.monotonic()
    kills = 0
    process = None
    with LOG.open("w", encoding="utf-8") as log:
        try:
            process = start_app(topic, group, args.app_arg, log)
            upload_documents(args.documents, args.chunks)
            print(f"uploaded {args.documents} documents", flush=True)
            for attempt in range(1, args.kills + 1):
                document = wait_for_active_document()
                if document is None:
                    print("no document is being processed; stopping the kills early", flush=True)
                    break
                time.sleep(delays.uniform(0, 1))
                process.kill()
                process.wait()
                kills += 1
                print(f"kill {attempt}/{args.kills} while processing {document[:8]}, restarting", flush=True)
                process = start_app(topic, group, args.app_arg, log)
            print("waiting for the remaining work to finish", flush=True)
            wait_until_settled()
            values = [int(value) for value in sql(INVARIANTS)[0]]
        finally:
            if process is not None:
                process.kill()
                process.wait()
            compose("kafka", KAFKA_TOPICS, "--bootstrap-server", "localhost:9092", "--delete", "--if-exists", "--topic", topic)

    names = ("documents", "ready", "stuckProcessing", "stillAccepted", "failed", "duplicateChunks", "wrongChunkCount")
    report = {
        "label": args.label,
        "date": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "commit": git_revision(),
        "kills": kills,
        "chunksPerDocument": args.chunks,
        "seconds": round(time.monotonic() - started),
        "appArgs": args.app_arg,
        **dict(zip(names, values)),
    }
    RESULTS_DIR.mkdir(exist_ok=True)
    output = RESULTS_DIR / f"chaos-{args.label}.json"
    output.write_text(json.dumps(report, indent=1), encoding="utf-8")
    print(f"\n{args.label} | commit={report['commit']} | kills={kills} | {report['seconds']}s\n")
    print("| Check | Result |\n| --- | --- |")
    print(f"| Documents READY | {report['ready']}/{report['documents']} |")
    print(f"| Stuck while processing | {report['stuckProcessing']} |")
    print(f"| Never picked up | {report['stillAccepted']} |")
    print(f"| Failed | {report['failed']} |")
    print(f"| Duplicate chunks | {report['duplicateChunks']} |")
    print(f"| READY with wrong chunk count | {report['wrongChunkCount']} |")
    print(f"\nsaved {output}")


if __name__ == "__main__":
    main()

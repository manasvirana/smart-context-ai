import argparse
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

from common import DEFAULT_URL, UPLOAD_STATE, load_corpus, load_upload_state, request

WORKERS = 8
STALL_SECONDS = 300


def multipart(filename, text):
    boundary = uuid.uuid4().hex
    head = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        "Content-Type: text/plain\r\n\r\n"
    )
    body = head.encode("utf-8") + text.encode("utf-8") + f"\r\n--{boundary}--\r\n".encode("utf-8")
    return body, {"Content-Type": f"multipart/form-data; boundary={boundary}"}


def upload(base_url, document):
    text = f"{document['title']}\n\n{document['text']}".strip()
    body, headers = multipart(f"{document['_id']}.txt", text)
    status, payload = request(base_url, "POST", "/v1/documents", body, headers)
    if status != 200:
        raise RuntimeError(f"upload of {document['_id']} failed: {status} {payload[:200]!r}")
    return document["_id"], json.loads(payload)["documentId"]


def reindex(base_url, document_id):
    status, payload = request(base_url, "POST", f"/v1/documents/{document_id}/reindex")
    if status != 200:
        raise RuntimeError(f"reindex of {document_id} failed: {status} {payload[:200]!r}")


def document_status(base_url, document_id):
    status, payload = request(base_url, "GET", f"/v1/documents/{document_id}")
    if status == 404:
        return "MISSING", ""
    if status != 200:
        raise RuntimeError(f"status of {document_id} failed: {status} {payload[:200]!r}")
    data = json.loads(payload)
    return data["status"], data["failureReason"]


def wait_until_processed(base_url, document_ids):
    pending = set(document_ids)
    outcomes = {}
    last_progress = time.monotonic()
    with ThreadPoolExecutor(WORKERS) as pool:
        while pending:
            futures = {pool.submit(document_status, base_url, item): item for item in pending}
            for future in as_completed(futures):
                state, reason = future.result()
                if state in ("READY", "FAILED", "MISSING"):
                    outcomes[futures[future]] = (state, reason)
            if len(document_ids) - len(outcomes) < len(pending):
                last_progress = time.monotonic()
            pending = set(document_ids) - set(outcomes)
            print(f"processed {len(outcomes)}/{len(document_ids)}", flush=True)
            if pending and time.monotonic() - last_progress > STALL_SECONDS:
                raise SystemExit(f"no progress for {STALL_SECONDS}s; {len(pending)} documents still pending")
            if pending:
                time.sleep(5)
    return outcomes


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--reindex", action="store_true")
    args = parser.parse_args()

    corpus = load_corpus()[: args.limit]
    state = load_upload_state()
    if state and document_status(args.url, next(iter(state.values())))[0] == "MISSING":
        print("the database was recreated; ignoring the old upload list")
        UPLOAD_STATE.unlink()
        state = {}

    started = time.monotonic()
    if args.reindex:
        with ThreadPoolExecutor(WORKERS) as pool:
            list(pool.map(lambda item: reindex(args.url, item), state.values()))
        print(f"requested reindex of {len(state)} documents")

    missing = [document for document in corpus if document["_id"] not in state]
    print(f"{len(state)} already uploaded, uploading {len(missing)}", flush=True)
    with UPLOAD_STATE.open("a", encoding="utf-8") as log, ThreadPoolExecutor(WORKERS) as pool:
        futures = [pool.submit(upload, args.url, document) for document in missing]
        for count, future in enumerate(as_completed(futures), start=1):
            doc_id, document_id = future.result()
            state[doc_id] = document_id
            log.write(json.dumps({"docId": doc_id, "documentId": document_id}) + "\n")
            log.flush()
            if count % 500 == 0:
                print(f"uploaded {count}/{len(missing)}", flush=True)

    outcomes = wait_until_processed(args.url, [state[document["_id"]] for document in corpus])
    ready = [reason for status, reason in outcomes.values() if status == "READY"]
    not_ready = len(outcomes) - len(ready)
    warned = sum(1 for reason in ready if reason)
    print(
        f"done in {time.monotonic() - started:.0f}s: {len(ready)} ready, "
        f"{not_ready} failed or missing, {warned} ready without embeddings"
    )
    if not_ready or warned:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

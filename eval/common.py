import json
import urllib.error
import urllib.request
from pathlib import Path

EVAL_DIR = Path(__file__).resolve().parent
DATA_DIR = EVAL_DIR / "data"
DATASET_DIR = DATA_DIR / "scifact"
RESULTS_DIR = EVAL_DIR / "results"
UPLOAD_STATE = DATA_DIR / "uploaded.jsonl"
DEFAULT_URL = "http://localhost:8081"


def request(base_url, method, path, body=None, headers=None, timeout=120):
    outgoing = urllib.request.Request(base_url + path, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(outgoing, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def read_jsonl(path):
    with path.open(encoding="utf-8") as lines:
        return [json.loads(line) for line in lines if line.strip()]


def load_corpus():
    path = DATASET_DIR / "corpus.jsonl"
    if not path.exists():
        raise SystemExit("dataset not found; run: python eval/download.py")
    return read_jsonl(path)


def load_upload_state():
    if not UPLOAD_STATE.exists():
        return {}
    return {row["docId"]: row["documentId"] for row in read_jsonl(UPLOAD_STATE)}

import argparse
import csv
import json
import math
import random
import statistics
import subprocess
from datetime import datetime, timezone

from common import (
    DATASET_DIR,
    DEFAULT_URL,
    EVAL_DIR,
    RESULTS_DIR,
    load_corpus,
    load_upload_state,
    read_jsonl,
    request,
)

SPLITS = {"dev": "train", "test": "test"}
MODES = ("keyword", "vector", "hybrid")
TOP_K = 20
WARMUP_QUERIES = 10


def load_queries(split):
    with (DATASET_DIR / "qrels" / f"{SPLITS[split]}.tsv").open(encoding="utf-8") as table:
        relevant = {}
        for row in csv.DictReader(table, delimiter="\t"):
            if int(row["score"]) > 0:
                relevant.setdefault(row["query-id"], set()).add(row["corpus-id"])
    texts = {row["_id"]: row["text"] for row in read_jsonl(DATASET_DIR / "queries.jsonl")}
    return [(query_id, texts[query_id], relevant[query_id]) for query_id in sorted(relevant, key=int)]


def ranked_documents(hits):
    return list(dict.fromkeys(hit["filename"].removesuffix(".txt") for hit in hits))


def recall_at(ranked, relevant, k):
    return len(set(ranked[:k]) & relevant) / len(relevant)


def reciprocal_rank(ranked, relevant, k=10):
    return next((1 / rank for rank, doc in enumerate(ranked[:k], start=1) if doc in relevant), 0.0)


def percentile(values, share):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(share * len(ordered)) - 1)]


def confidence_interval(values, rounds=2000, seed=42):
    generator = random.Random(seed)
    means = sorted(statistics.fmean(generator.choices(values, k=len(values))) for _ in range(rounds))
    return means[int(0.025 * rounds)], means[int(0.975 * rounds) - 1]


def search(base_url, query, mode):
    body = json.dumps({"query": query, "mode": mode, "topK": TOP_K}).encode("utf-8")
    status, payload = request(base_url, "POST", "/v1/search", body, {"Content-Type": "application/json"})
    if status != 200:
        raise SystemExit(f"search failed in {mode} mode: {status} {payload[:300]!r}")
    return json.loads(payload)


def evaluate(base_url, mode, queries):
    for _, text, _ in queries[:WARMUP_QUERIES]:
        search(base_url, text, mode)
    rows = []
    for query_id, text, relevant in queries:
        response = search(base_url, text, mode)
        ranked = ranked_documents(response["results"])
        rows.append({
            "queryId": query_id,
            "relevant": sorted(relevant),
            "ranked": ranked,
            "recall5": recall_at(ranked, relevant, 5),
            "recall10": recall_at(ranked, relevant, 10),
            "mrr10": reciprocal_rank(ranked, relevant),
            "searchMs": response["searchMs"],
            "embeddingMs": response["embeddingMs"],
        })
    recall5 = [row["recall5"] for row in rows]
    low, high = confidence_interval(recall5)
    summary = {
        "mode": mode,
        "queries": len(rows),
        "recall5": statistics.fmean(recall5),
        "recall5Low": low,
        "recall5High": high,
        "recall10": statistics.fmean(row["recall10"] for row in rows),
        "mrr10": statistics.fmean(row["mrr10"] for row in rows),
        "emptyResults": sum(1 for row in rows if not row["ranked"]),
        "searchP50Ms": percentile([row["searchMs"] for row in rows], 0.50),
        "searchP95Ms": percentile([row["searchMs"] for row in rows], 0.95),
        "embeddingP50Ms": percentile([row["embeddingMs"] for row in rows], 0.50),
    }
    return summary, rows


def git_revision():
    def run(*command):
        return subprocess.run(["git", *command], cwd=EVAL_DIR, capture_output=True, text=True).stdout.strip()

    changes = run("status", "--porcelain", "--", ":/", ":(top,exclude)eval/results")
    return run("rev-parse", "--short", "HEAD") + ("-modified" if changes else "")


def table(summaries):
    lines = [
        "| Mode | Recall@5 (95% CI) | Recall@10 | MRR@10 | Empty results | Search p50 / p95 |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for item in summaries:
        lines.append(
            f"| {item['mode']} | {item['recall5']:.3f} ({item['recall5Low']:.3f} to {item['recall5High']:.3f}) "
            f"| {item['recall10']:.3f} | {item['mrr10']:.3f} | {item['emptyResults']}/{item['queries']} "
            f"| {item['searchP50Ms']} / {item['searchP95Ms']} ms |"
        )
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--split", choices=SPLITS, default="dev")
    parser.add_argument("--modes", nargs="+", choices=MODES, default=["keyword"])
    parser.add_argument("--label", required=True)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--allow-partial", action="store_true")
    args = parser.parse_args()

    corpus_size, uploaded = len(load_corpus()), len(load_upload_state())
    if uploaded < corpus_size and not args.allow_partial:
        raise SystemExit(f"only {uploaded} of {corpus_size} documents are uploaded; run: python eval/upload.py")

    queries = load_queries(args.split)[: args.limit]
    summaries, details = [], {}
    for mode in args.modes:
        summary, rows = evaluate(args.url, mode, queries)
        summaries.append(summary)
        details[mode] = rows
        print(f"finished {mode}", flush=True)

    report = {
        "label": args.label,
        "split": args.split,
        "date": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "commit": git_revision(),
        "documents": uploaded,
        "topKChunks": TOP_K,
        "summaries": summaries,
        "queries": details,
    }
    RESULTS_DIR.mkdir(exist_ok=True)
    output = RESULTS_DIR / f"{args.label}-{args.split}.json"
    output.write_text(json.dumps(report, indent=1), encoding="utf-8")
    print(f"\n{args.label} | split={args.split} | documents={uploaded} | commit={report['commit']}\n")
    print(table(summaries))
    print(f"\nsaved {output}")


if __name__ == "__main__":
    main()

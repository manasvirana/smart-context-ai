import argparse
import json
import random
import statistics
from pathlib import Path

PAIRS = (("vector", "keyword"), ("hybrid", "keyword"), ("hybrid", "vector"))
METRICS = ("recall5", "recall10", "mrr10")
ROUNDS = 5000


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path)
    args = parser.parse_args()

    report = json.loads(args.results.read_text(encoding="utf-8"))
    rows = {mode: {row["queryId"]: row for row in found} for mode, found in report["queries"].items()}
    pairs = [(a, b) for a, b in PAIRS if a in rows and b in rows]
    if not pairs:
        raise SystemExit("the result file needs at least two search modes")

    query_ids = list(rows[pairs[0][0]])
    generator = random.Random(42)
    count = len(query_ids)
    samples = [[generator.randrange(count) for _ in range(count)] for _ in range(ROUNDS)]

    print(f"{report['label']} | split={report['split']} | queries={count} | commit={report['commit']}\n")
    print("| Comparison | Metric | Difference (95% paired bootstrap) | Better / worse queries |")
    print("| --- | --- | --- | --- |")
    for first, second in pairs:
        for metric in METRICS:
            differences = [rows[first][q][metric] - rows[second][q][metric] for q in query_ids]
            means = sorted(statistics.fmean(differences[i] for i in sample) for sample in samples)
            low = means[int(0.025 * ROUNDS) - 1]
            high = means[int(0.975 * ROUNDS) - 1]
            better = sum(value > 1e-9 for value in differences)
            worse = sum(value < -1e-9 for value in differences)
            print(
                f"| {first} - {second} | {metric} | {statistics.fmean(differences):+.3f} "
                f"({low:+.3f} to {high:+.3f}) | {better} / {worse} |"
            )


if __name__ == "__main__":
    main()

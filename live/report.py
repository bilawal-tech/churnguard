from __future__ import annotations

import argparse
from collections import defaultdict
import json
from pathlib import Path
import statistics


def load_metrics(path: Path) -> list[dict]:
    if not path.is_file():
        raise FileNotFoundError(f"Live metrics file not found: {path}")
    with path.open(encoding="utf-8") as metrics_file:
        return [
            json.loads(line)
            for line in metrics_file
            if line.strip()
        ]


def print_report(records: list[dict]) -> None:
    if not records:
        print("No live pipeline metrics found.")
        return

    by_stage = defaultdict(list)
    latency = []
    total_cycle = []
    simulator_generation = []
    intentional_wait = []
    for record in records:
        by_stage[record["stage"]].append(record)
        if record.get("latency_seconds") is not None:
            latency.append(float(record["latency_seconds"]))
        if record.get("total_cycle_seconds") is not None:
            total_cycle.append(float(record["total_cycle_seconds"]))
        if record.get("simulator_generation_seconds") is not None:
            simulator_generation.append(
                float(record["simulator_generation_seconds"])
            )
        if record.get("intentional_wait_seconds") is not None:
            intentional_wait.append(float(record["intentional_wait_seconds"]))

    print(
        f"{'Stage':<18} {'Median seconds':>15} {'Max seconds':>12} "
        f"{'Median events/s':>16} {'Max events/s':>14}"
    )
    for stage, entries in by_stage.items():
        seconds = [float(entry["seconds"]) for entry in entries]
        throughput = [
            float(entry["events_per_sec"])
            for entry in entries
            if entry.get("events_per_sec") is not None
        ]
        median_rate = f"{statistics.median(throughput):.2f}" if throughput else "n/a"
        max_rate = f"{max(throughput):.2f}" if throughput else "n/a"
        print(
            f"{stage:<18} {statistics.median(seconds):>15.2f} "
            f"{max(seconds):>12.2f} {median_rate:>16} {max_rate:>14}"
        )

    if latency:
        print(
            "latency_seconds (simulator end to ui_data end): "
            f"median={statistics.median(latency):.2f}, max={max(latency):.2f}"
        )
    else:
        print("latency_seconds (simulator end to ui_data end): n/a")
    if total_cycle:
        print(
            "total_cycle_seconds (simulator start to ui_data end): "
            f"median={statistics.median(total_cycle):.2f}, "
            f"max={max(total_cycle):.2f}"
        )
    else:
        print("total_cycle_seconds (simulator start to ui_data end): n/a")
    if simulator_generation:
        print(
            "simulator generation (sleep ke bina) seconds: "
            f"median={statistics.median(simulator_generation):.2f}, "
            f"max={max(simulator_generation):.2f}"
        )
    if intentional_wait:
        print(
            "intentional wait seconds: "
            f"median={statistics.median(intentional_wait):.2f}, "
            f"max={max(intentional_wait):.2f}"
        )


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Summarize live pipeline metrics")
    parser.add_argument("--metrics", default="data/live/metrics.jsonl")
    args = parser.parse_args(argv)
    print_report(load_metrics(Path(args.metrics)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

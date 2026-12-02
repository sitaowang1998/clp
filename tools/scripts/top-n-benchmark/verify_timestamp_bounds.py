#!/usr/bin/env python3
"""Check cross-dataset top-N selection against emitted pre-epoch and missing timestamps."""

import argparse
import json
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pymongo import MongoClient
from pymongo.database import Database

EVENTS = {
    "alpha": [{"timestamp": 7, "tag": "A1"}, {"timestamp": -5, "tag": "A2"}],
    "beta": [{"timestamp": -20, "tag": "B1"}, {"tag": "B2"}],
}
LIMIT = 2
BUCKET_MS = 10


def prepare(root: Path, binary: Path) -> list[dict]:
    """Return the compressor's archive bounds for the two source datasets."""
    archives = []
    for dataset, events in EVENTS.items():
        directory = root / dataset
        directory.mkdir()
        source = root / f"{dataset}.jsonl"
        source.write_text("".join(json.dumps(event) + "\n" for event in events))
        stats = subprocess.check_output(
            [
                binary,
                "c",
                "--timestamp-key",
                "timestamp",
                "--single-file-archive",
                "--print-archive-stats",
                directory,
                source,
            ],
            text=True,
        )
        archive = json.loads(stats)
        archives.append(
            {
                "dataset": dataset,
                "id": archive["id"],
                "end_timestamp": archive["end_timestamp"],
            }
        )
    return sorted(archives, key=lambda archive: -archive["end_timestamp"])


def run(
    options: argparse.Namespace, root: Path, db: Database, archives: list[dict], plan: str
) -> dict:
    """Search the archives using CLP-S and read the global hit order from MongoDB."""
    hits = db[f"edge_{uuid4().hex}"]
    timeline = db[f"edge_{uuid4().hex}"]
    scanned = []
    checks = []

    def rows() -> list[dict]:
        return list(hits.find({}).sort([("timestamp", -1), ("_id", 1)]).limit(LIMIT))

    try:
        done = False
        for archive in archives:
            dataset = archive["dataset"]
            argv = [options.clp_s, "s", root / dataset, "--archive-id", archive["id"], "*"]
            cache = ["results-cache", "--uri", options.uri, "--dataset", dataset]
            subprocess.run(
                [*argv, "--count-by-time", str(BUCKET_MS), *cache, "--collection", timeline.name],
                check=True,
            )
            if scanned and plan != "flat" and not done:
                stored = rows()
                bound = archive["end_timestamp"]
                if plan == "batched":
                    bound = max(bound, 0)
                nth = stored[-1]["timestamp"] if len(stored) == LIMIT else None
                done = nth is not None and nth > bound
                checks.append({"nth": nth, "upper_bound": bound, "stopped": done})
            if not done:
                subprocess.run(
                    [*argv, *cache, "--collection", hits.name, "--max-num-results", str(LIMIT)],
                    check=True,
                )
                scanned.append(dataset)
        top = [
            {
                "dataset": row["dataset"],
                "archive_id": row["_id"]["archive_id"],
                "index": row["_id"]["log_event_idx"],
                "timestamp": row["timestamp"],
            }
            for row in rows()
        ]
        buckets = list(
            timeline.aggregate(
                [
                    {"$group": {"_id": "$_id.timestamp", "count": {"$sum": "$count"}}},
                    {"$sort": {"_id": 1}},
                ]
            )
        )
        return {
            "plan": plan,
            "hit_scans": scanned,
            "checks": checks,
            "hits": top,
            "buckets": buckets,
        }
    finally:
        hits.drop()
        timeline.drop()


def main() -> None:
    """Compare exhaustive, conservative and intentionally unsafe cutoffs."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clp-s", type=Path, required=True)
    parser.add_argument("--uri", required=True, help="MongoDB URI including a database name.")
    options = parser.parse_args()
    with TemporaryDirectory() as directory, MongoClient(options.uri) as client:
        root = Path(directory)
        db = client.get_default_database()
        archives = prepare(root, options.clp_s)
        results = [
            run(options, root, db, archives, plan) for plan in ("flat", "batched", "raw-bound")
        ]
    ids = {a["dataset"]: a["id"] for a in archives}
    expected = [
        {"dataset": "alpha", "archive_id": ids["alpha"], "index": 0, "timestamp": 7000},
        {"dataset": "beta", "archive_id": ids["beta"], "index": 1, "timestamp": 0},
    ]
    expected_buckets = [{"_id": t, "count": 1} for t in (-20_000, -5000, 0, 7000)]
    if any(result["hits"] != expected for result in results[:2]):
        message = f"Expected source-derived identities {expected}, got {results}"
        raise ValueError(message)
    if any(result["buckets"] != expected_buckets for result in results):
        message = f"Expected source-derived buckets {expected_buckets}, got {results}"
        raise ValueError(message)
    if results[2]["hits"] == expected or results[2]["hit_scans"] != ["alpha"]:
        message = "The raw end-timestamp mutation must return the wrong second hit."
        raise ValueError(message)
    json.dump(
        {
            "events": EVENTS,
            "archives": archives,
            "expected_hits": expected,
            "expected_buckets": expected_buckets,
            "runs": results,
        },
        sys.stdout,
        indent=2,
    )
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()

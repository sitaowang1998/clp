#!/usr/bin/env python3
"""Check the flat engine references against fixture input data independently of CLP search."""

import argparse
import json
from collections import Counter
from pathlib import Path

from run import BUCKET_MS, CASES, digest, LATE_DENSE_WORKER


def _buckets(counts: Counter) -> str:
    return digest([{"_id": t, "count": n} for t, n in sorted(counts.items())])


def _controlled(case: str, archives: list[dict]) -> dict:
    rows = []
    counts: Counter = Counter()
    for index, archive in enumerate(archives):
        size = archive["events"]
        indices = {
            "dense": range(0, size, 8),
            "late_dense": range(size) if index == LATE_DENSE_WORKER else [],
            "sparse": [0] if index == 0 else [],
            "tie": [size - 1],
            "empty": [],
        }[case]
        for event_index in indices:
            timestamp = 1_700_000_000_000 + index * 60_000 + event_index
            if case == "tie":
                timestamp = archive["end_timestamp"]
            counts[timestamp // BUCKET_MS * BUCKET_MS] += 1
            rows.append((timestamp, archive["id"], event_index))
    rows.sort(key=lambda row: (-row[0], row[1], row[2]))
    limit = CASES[case][2]
    return {
        "hit_digest": digest(
            [[t, {"archive_id": archive, "log_event_idx": i}] for t, archive, i in rows[:limit]]
        ),
        "timeline_digest": _buckets(counts),
    }


def _hdfs(selected: set[str], summaries: Path) -> dict:
    total: Counter = Counter()
    errors: Counter = Counter()
    matched = set()
    for path in summaries.glob("*.json"):
        record = json.loads(path.read_text())
        ids = {a["id"] for a in record["archives"]}
        if not ids.intersection(selected):
            continue
        if ids - selected or ids.intersection(matched):
            msg = "Original-file summary overlaps a partially selected or duplicate archive set"
            raise ValueError(msg)
        matched.update(ids)
        total.update({int(t): n for t, n in record["minute_counts"].items()})
        errors.update({int(t): n for t, n in record["error_minute_counts"].items()})
    if matched != selected:
        msg = "The source summaries omit selected archives"
        raise ValueError(msg)
    return {
        "hdfs_all": {"timeline_digest": _buckets(total)},
        "hdfs_error": {"timeline_digest": _buckets(errors)},
    }


def main() -> None:
    """Verify and persist expected fingerprints for reproducibility."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--engine", required=True, type=Path)
    parser.add_argument("--hdfs-ingest", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    datasets = json.loads(args.manifest.read_text())
    available = {json.loads(line)["case"] for line in args.engine.read_text().splitlines()}
    expected = {
        case: _controlled(case, datasets["topncontrolled"])
        for case in ["dense", "sparse", "tie", "empty", "late_dense"]
        if case != "late_dense" or case in available
    }
    if args.hdfs_ingest:
        expected |= _hdfs({a["id"] for a in datasets["topnhdfs"]}, args.hdfs_ingest)
    verified = set()
    for line in args.engine.read_text().splitlines():
        row = json.loads(line)
        if not row["combined"] or row["case"] not in expected:
            continue
        if any(row[key] != value for key, value in expected[row["case"]].items()):
            msg = f"Unexpected benchmark fingerprint for {row['case']}"
            raise ValueError(msg)
        verified.add(row["case"])
    if verified != set(expected):
        msg = "Missing reference benchmark cases"
        raise ValueError(msg)
    args.out.write_text(json.dumps(expected, indent=2) + "\n")


if __name__ == "__main__":
    main()

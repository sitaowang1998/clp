#!/usr/bin/env python3
"""Measure exhaustive and batched search using real CLP archives and MongoDB."""

import argparse
import hashlib
import json
import subprocess
import sys
import time
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path

import pymongo
from pymongo.database import Database

CASES = {
    "dense": ("topncontrolled", 'severity:"error"', 50),
    "sparse": ("topncontrolled", "rare:true", 50),
    "tie": ("topncontrolled", "boundary:true", 1),
    "empty": ("topncontrolled", 'severity:"absent"', 10),
    "hdfs_all": ("topnhdfs", "*", 50),
    "hdfs_error": ("topnhdfs", 'message:"* ERROR *"', 50),
}
BUCKET_MS = 60_000
SORT = [("timestamp", -1), ("_id", 1)]


def digest(values: list) -> str:
    """Hash a canonical representation of ordered values for exact comparison."""
    return hashlib.sha256(
        json.dumps(values, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def fingerprints(hits: list[dict], buckets: list[dict]) -> dict:
    """Capture comparable ordered identities and the complete histogram."""
    return {
        "hit_count": len(hits),
        "bucket_count": len(buckets),
        "match_count": sum(bucket["count"] for bucket in buckets),
        "hit_digest": digest([[doc["timestamp"], doc["_id"]] for doc in hits]),
        "timeline_digest": digest(buckets),
    }


def _search(archive: dict, kind: str, args: argparse.Namespace, case: str, collection: str) -> None:
    dataset, query, limit = CASES[case]
    arguments = [
        args.clp_s,
        "s",
        args.work / "archives" / dataset,
        "--archive-id",
        archive["id"],
        query,
    ]
    if kind == "timeline":
        arguments += ["--count-by-time", str(BUCKET_MS)]
    arguments += [
        "results-cache",
        "--uri",
        args.uri,
        "--dataset",
        dataset,
        "--collection",
        collection,
    ]
    if kind == "hit":
        arguments += ["--max-num-results", str(limit)]
    subprocess.run(arguments, check=True, stdout=subprocess.DEVNULL)


def _collect_finished(hit_jobs: set, timeline_jobs: set) -> None:
    pending = timeline_jobs | hit_jobs
    if pending:
        for future in wait(pending, return_when=FIRST_COMPLETED)[0]:
            future.result()
            hit_jobs.discard(future)
            timeline_jobs.discard(future)


class _EngineSearch:
    def __init__(
        self, args: argparse.Namespace, database: Database, manifest: dict, case: str
    ) -> None:
        self.args = args
        self.case = case
        dataset, _, self.limit = CASES[case]
        self.archives = sorted(
            manifest[dataset], key=lambda a: (-max(a["end_timestamp"], 0), a["id"])
        )
        self.slots, self.batch_size = args.slots, args.batch
        self.combined = not args.hit_only
        run = "b" + uuid.uuid4().hex
        self.hits, self.timeline = database[run], database[run + "-timeline"]

    def search(self, archive: dict, kind: str) -> None:
        collection = self.timeline.name if kind == "timeline" else self.hits.name
        _search(archive, kind, self.args, self.case, collection)

    def exhaustive_archive(self, archive: dict) -> None:
        self.search(archive, "hit")
        if self.combined:
            self.search(archive, "timeline")

    def read_hits(self) -> list[dict]:
        return list(
            self.hits.find({"_id.log_event_idx": {"$exists": True}}, {"timestamp": 1})
            .sort(SORT)
            .limit(self.limit)
        )

    def read_buckets(self) -> list[dict]:
        if not self.combined:
            return []
        return list(
            self.timeline.aggregate(
                [
                    {"$group": {"_id": "$_id.timestamp", "count": {"$sum": "$count"}}},
                    {"$sort": {"_id": 1}},
                ]
            )
        )

    def can_stop(self, upper_bound: int) -> bool:
        nth = next(
            self.hits.find({"_id.log_event_idx": {"$exists": True}}, {"timestamp": 1})
            .sort(SORT)
            .skip(self.limit - 1)
            .limit(1),
            None,
        )
        return nth is not None and nth["timestamp"] > max(upper_bound, 0)

    def scan_batches(self, pool: ThreadPoolExecutor, started: float) -> tuple:
        checks = 0
        cutoff_seconds = 0.0
        searched = 0
        submitted_timeline = 0
        hit_jobs = set()
        timeline_jobs = set()
        batch = self.batch_size
        batches_left = 4 if self.combined else 5
        done = False
        while (
            not done or timeline_jobs or (self.combined and submitted_timeline < len(self.archives))
        ):
            if not done and not hit_jobs:
                if searched == len(self.archives):
                    done = True
                elif searched:
                    check_started = time.monotonic()
                    done = self.can_stop(self.archives[searched]["end_timestamp"])
                    checks += 1
                    cutoff_seconds += time.monotonic() - check_started
                if done:
                    rows = self.read_hits()
                    hit_seconds = time.monotonic() - started
                else:
                    if batches_left == 1:
                        batch = len(self.archives) - searched
                    for archive in self.archives[searched : searched + batch]:
                        hit_jobs.add(pool.submit(self.search, archive, "hit"))
                    searched += len(hit_jobs)
                    batch *= 2
                    batches_left -= 1
            timeline_slots = self.slots if done else max(1, self.slots // 2)
            while (
                self.combined
                and len(timeline_jobs) < timeline_slots
                and submitted_timeline < len(self.archives)
            ):
                timeline_jobs.add(
                    pool.submit(self.search, self.archives[submitted_timeline], "timeline")
                )
                submitted_timeline += 1
            _collect_finished(hit_jobs, timeline_jobs)
        return searched, checks, cutoff_seconds, rows, hit_seconds

    def measure(self, plan: str) -> dict:
        started = time.monotonic()
        checks = 0
        cutoff_seconds = 0
        with ThreadPoolExecutor(self.slots) as pool:
            if plan == "flat":
                list(pool.map(self.exhaustive_archive, self.archives))
                searched = len(self.archives)
                buckets = self.read_buckets()
                rows = self.read_hits()
                hit_seconds = time.monotonic() - started
            else:
                self.hits.create_index(SORT)
                searched, checks, cutoff_seconds, rows, hit_seconds = self.scan_batches(
                    pool, started
                )
                buckets = self.read_buckets()
        total_seconds = time.monotonic() - started
        return {
            "case": self.case,
            "plan": plan,
            "combined": self.combined,
            "slots": self.slots,
            "batch": self.batch_size,
            "selected": len(self.archives),
            "hit_scans": searched,
            "timeline_scans": len(self.archives) if self.combined else 0,
            "checks": checks,
            "cutoff_seconds": cutoff_seconds,
            "hit_seconds": hit_seconds,
            "total_seconds": total_seconds,
            **fingerprints(rows, buckets),
        }


def main() -> None:
    """Run the selected benchmark operation."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", required=True, type=Path)
    parser.add_argument("--clp-s", required=True, type=Path)
    parser.add_argument("--uri", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--cases", nargs="+", choices=CASES, default=list(CASES))
    parser.add_argument("--slots", default=4, type=int)
    parser.add_argument("--batch", default=2, type=int)
    parser.add_argument("--repetitions", default=3, type=int)
    parser.add_argument("--hit-only", action="store_true")
    args = parser.parse_args()
    if min(args.slots, args.batch, args.repetitions) < 1:
        parser.error("slots, batch size and repetitions must be positive")
    manifest = json.loads((args.work / "manifest.json").read_text())
    with pymongo.MongoClient(args.uri) as client, args.out.open("x", buffering=1) as output:
        for case in args.cases:
            for run in range(args.repetitions + 1):
                plans = ["batched", "flat"] if run % 2 else ["flat", "batched"]
                results = []
                for plan in plans:
                    search = _EngineSearch(args, client.get_default_database(), manifest, case)
                    row = search.measure(plan)
                    row.update(run=run, warmup=run == 0)
                    output.write(json.dumps(row) + "\n")
                    sys.stdout.write(f"{case} {plan} {row['total_seconds']:.3f}\n")
                    sys.stdout.flush()
                    results.append((row["hit_digest"], row["timeline_digest"]))
                if results[0] != results[1]:
                    msg = f"Result mismatch for {case}, run {run}"
                    raise ValueError(msg)


if __name__ == "__main__":
    main()

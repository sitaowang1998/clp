#!/usr/bin/env python3
"""Measure exhaustive and batched search using real CLP archives and MongoDB."""

import argparse
import hashlib
import json
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path

import pymongo
from pymongo.database import Database

LATE_DENSE_WORKER = 19
CASES = {
    "dense": ("topncontrolled", 'severity:"error"', 50),
    "late_dense": (
        "topncontrolled",
        f'message:"event from worker {LATE_DENSE_WORKER}, request *"',
        50,
    ),
    "sparse": ("topncontrolled", "rare:true", 50),
    "tie": ("topncontrolled", "boundary:true", 1),
    "empty": ("topncontrolled", 'severity:"absent"', 10),
    "hdfs_all": ("topnhdfs", "*", 50),
    "hdfs_error": ("topnhdfs", 'message:"* ERROR *"', 50),
}
BUCKET_MS = 60_000
SORT = [("timestamp", -1), ("_id", 1)]
HIT_FILTER = {
    "_id": {"$type": "object"},
    "_id.log_event_idx": {"$type": ["int", "long"]},
    "_id.timestamp": {"$exists": False},
    "count": {"$exists": False},
}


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
        self.widths = []
        self.decisions = []
        self.cutoff_seconds = 0.0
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
        return list(self.hits.find(HIT_FILTER, {"timestamp": 1}).sort(SORT).limit(self.limit))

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

    def hit_statistics(self) -> tuple[int, int | None]:
        rows = self.hits.aggregate(
            [
                {"$match": HIT_FILTER},
                {"$sort": dict(SORT)},
                {"$limit": self.limit},
                {"$group": {"_id": None, "count": {"$sum": 1}, "floor": {"$last": "$timestamp"}}},
            ]
        )
        row = next(rows, None)
        if row is None:
            return 0, None
        return row["count"], row["floor"] if row["count"] == self.limit else None

    def hit_batches(self, plan: str) -> Iterator[list]:
        end = len(self.archives)
        searched = 0
        width = self.batch_size
        previous_count = 0
        batch_budget = 8 if self.combined else 9
        while searched < end:
            width = min(width, end - searched) if batch_budget > 1 else end - searched
            batch = self.archives[searched : searched + width]
            self.widths.append(width)
            yield batch
            searched += width
            batch_budget -= 1
            if searched == end:
                break

            next_bound = max(self.archives[searched]["end_timestamp"], 0)
            check_started = time.monotonic()
            if plan == "adaptive":
                count, floor = self.hit_statistics()
            else:
                nth = next(
                    self.hits.find(HIT_FILTER, {"timestamp": 1, "_id": 0})
                    .sort(SORT)
                    .skip(self.limit - 1)
                    .limit(1),
                    None,
                )
                floor = None if nth is None else nth["timestamp"]
                count = None
            self.cutoff_seconds += time.monotonic() - check_started
            prior_end = end
            if plan == "adaptive" and floor is not None:
                while end > searched and max(self.archives[end - 1]["end_timestamp"], 0) < floor:
                    end -= 1
                width *= 2
            elif floor is not None and floor > next_bound:
                end = searched
            elif count is None:
                width = self.batch_size if plan == "constant" else width * 2
            elif count == previous_count:
                width *= 4
            else:
                delta = count - previous_count
                width = ((self.limit - count) * width + delta - 1) // delta
            self.decisions.append(
                {
                    "next_bound": next_bound,
                    "nth_timestamp": floor,
                    "capped_hits": count,
                    "new_hits": None if count is None else count - previous_count,
                    "pruned": prior_end - end,
                    "eligible": end - searched,
                }
            )
            if count is not None:
                previous_count = count

    def scan_batches(self, pool: ThreadPoolExecutor, started: float, plan: str) -> tuple:
        submitted_timeline = 0
        hit_jobs = set()
        timeline_jobs = set()
        batches = self.hit_batches(plan)
        done = False
        while (
            not done or timeline_jobs or (self.combined and submitted_timeline < len(self.archives))
        ):
            if not done and not hit_jobs:
                batch = next(batches, None)
                if batch is None:
                    done = True
                    rows = self.read_hits()
                    hit_seconds = time.monotonic() - started
                else:
                    hit_jobs.update(pool.submit(self.search, archive, "hit") for archive in batch)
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
        return rows, hit_seconds

    def measure(self, plan: str) -> dict:
        started = time.monotonic()
        with ThreadPoolExecutor(self.slots) as pool:
            if plan == "flat":
                list(pool.map(self.exhaustive_archive, self.archives))
                self.widths.append(len(self.archives))
                buckets = self.read_buckets()
                rows = self.read_hits()
                hit_seconds = time.monotonic() - started
            else:
                self.hits.create_index(SORT)
                rows, hit_seconds = self.scan_batches(pool, started, plan)
                buckets = self.read_buckets()
        total_seconds = time.monotonic() - started
        return {
            "case": self.case,
            "plan": plan,
            "combined": self.combined,
            "slots": self.slots,
            "batch": self.batch_size,
            "selected": len(self.archives),
            "hit_scans": sum(self.widths),
            "widths": self.widths,
            "decisions": self.decisions,
            "timeline_scans": len(self.archives) if self.combined else 0,
            "checks": len(self.decisions),
            "cutoff_seconds": self.cutoff_seconds,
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
    parser.add_argument(
        "--plans",
        nargs="+",
        choices=["flat", "fixed", "batched", "constant", "adaptive"],
        default=["flat", "fixed", "adaptive"],
    )
    parser.add_argument("--slots", default=4, type=int)
    parser.add_argument("--batch", default=2, type=int)
    parser.add_argument("--repetitions", default=3, type=int)
    parser.add_argument("--hit-only", action="store_true")
    args = parser.parse_args()
    if min(args.slots, args.batch, args.repetitions) < 1:
        parser.error("slots, batch size and repetitions must be positive")
    if len({"fixed" if plan == "batched" else plan for plan in args.plans}) != len(args.plans):
        parser.error("each plan may appear only once (batched is an alias for fixed)")
    manifest = json.loads((args.work / "manifest.json").read_text())
    with pymongo.MongoClient(args.uri) as client, args.out.open("x", buffering=1) as output:
        for case in args.cases:
            for run in range(args.repetitions + 1):
                offset = run % len(args.plans)
                plans = args.plans[offset:] + args.plans[:offset]
                results = []
                for plan in plans:
                    search = _EngineSearch(args, client.get_default_database(), manifest, case)
                    row = search.measure(plan)
                    row.update(run=run, warmup=run == 0)
                    output.write(json.dumps(row) + "\n")
                    sys.stdout.write(f"{case} {plan} {row['total_seconds']:.3f}\n")
                    sys.stdout.flush()
                    results.append((row["hit_digest"], row["timeline_digest"]))
                if len(set(results)) != 1:
                    msg = f"Result mismatch for {case}, run {run}"
                    raise ValueError(msg)


if __name__ == "__main__":
    main()

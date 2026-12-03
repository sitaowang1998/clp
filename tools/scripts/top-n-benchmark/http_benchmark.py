#!/usr/bin/env python3
"""Benchmark the running CLP query API with one coordinator per execution plan."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, contextmanager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING

import mysql.connector
import requests
import zstandard
from job_orchestration.scheduler.constants import QueryJobStatus
from run import BUCKET_MS, CASES, fingerprints

if TYPE_CHECKING:
    from collections.abc import Iterator


@contextmanager
def coordinator(command: list[str], batch: int, plan: str = "adaptive") -> Iterator[None]:
    """Run exactly one coordinator until the current block finishes."""
    env = {**os.environ, "CLP_TOP_N_BATCH_SIZE": str(batch)}
    env.pop("CLP_TOP_N_BATCH_POLICY", None)
    if plan in {"fixed", "batched", "constant"}:
        env["CLP_TOP_N_BATCH_POLICY"] = "fixed" if plan == "batched" else plan
    with subprocess.Popen(command, env=env) as process:
        try:
            time.sleep(1)
            if process.poll() is not None:
                msg = "Query coordinator exited during startup"
                raise RuntimeError(msg)
            yield
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def read_sse(url: str) -> tuple[list[dict], float]:
    """Read every server-sent data event and record the stream completion time."""
    rows = []
    with requests.get(url, timeout=300, stream=True) as response:
        response.raise_for_status()
        for line in response.iter_lines():
            if line.startswith(b"data:"):
                rows.append(json.loads(line[5:]))
    return rows, time.monotonic()


def submit(api: str, case: str, combined: bool) -> tuple[int, str]:
    """Submit the workload through the public API and resolve its results URL."""
    dataset, kql, limit = CASES[case]
    output = {"type": "results_cache", "max_num_results": limit}
    if combined:
        output["aggregation"] = {"type": "count_by_time", "bucket_size_millisecs": BUCKET_MS}
    payload = {"query": {"datasets": [dataset], "query_string": kql}, "output": output}
    response = requests.post(api + "/query", json=payload, timeout=15)
    response.raise_for_status()
    uri = response.json()["query_results_uri"]
    return int(uri.rsplit("/", 1)[-1]), api + "/" + uri


def status(db: mysql.connector.MySQLConnection, job: int) -> int:
    """Read the persisted CLP query state."""
    with db.cursor() as cursor:
        cursor.execute("SELECT status FROM query_jobs WHERE id=%s", (job,))
        return cursor.fetchone()[0]


def terminal(db: mysql.connector.MySQLConnection, job: int) -> int:
    """Poll the query row until it reaches one of the terminal states."""
    expires = time.monotonic() + 300
    while time.monotonic() < expires:
        current = status(db, job)
        if current in {
            QueryJobStatus.SUCCEEDED,
            QueryJobStatus.FAILED,
            QueryJobStatus.CANCELLED,
            QueryJobStatus.KILLED,
        }:
            return current
        time.sleep(0.02)
    raise TimeoutError(job)


def run_query(
    base_url: str,
    db: mysql.connector.MySQLConnection,
    scans_file: Path,
    case: str,
    combined: bool,
) -> dict:
    """Time one submission through its returned hit stream and final timeline."""
    load_before = os.getloadavg()[0]
    start = time.monotonic()
    job_id, result_url = submit(base_url, case, combined)
    with ThreadPoolExecutor(2) as pool:
        hits_future = pool.submit(
            read_sse, result_url + "?raw_docs=true&sorted=true&early_hits=true"
        )
        timeline_future = pool.submit(read_sse, result_url + "/timeline") if combined else None
        rows, hit_time = hits_future.result()
        status_at_hits = status(db, job_id)
        buckets = []
        timeline_time = None
        if timeline_future:
            values, timeline_time = timeline_future.result()
            buckets = [{"_id": row["timestamp"], "count": row["count"]} for row in values]
        final_status = terminal(db, job_id)
        if final_status != QueryJobStatus.SUCCEEDED:
            msg = f"Job {job_id} ended in {final_status}"
            raise RuntimeError(msg)
        done = time.monotonic()
    scans = Counter()
    unique = set()
    hit_archives = []
    if scans_file.exists():
        for line in scans_file.read_text().splitlines():
            collection, archive, kind = line.split("\t")
            if collection in {str(job_id), f"{job_id}-timeline"}:
                scans[kind] += 1
                unique.add((kind, archive))
                if kind == "hit":
                    hit_archives.append(archive)
    return {
        "case": case,
        "combined": combined,
        "job": job_id,
        "hit_seconds": hit_time - start,
        "timeline_seconds": timeline_time - start if timeline_time else None,
        "total_seconds": done - start,
        "status_at_hits": status_at_hits,
        "host_load_1m": load_before,
        "status": final_status,
        "hit_scans": scans["hit"],
        "timeline_scans": scans["timeline"],
        "unique_scans": len(unique),
        "hit_archives": hit_archives,
        **fingerprints(rows, buckets),
    }


def _spider_connection(
    config: Path | None,
) -> AbstractContextManager[mysql.connector.MySQLConnection | None]:
    if config is None:
        return nullcontext()
    db = json.loads(config.read_text())["runtime"]["db"]
    return mysql.connector.connect(
        host=db["host"],
        port=db["port"],
        database=db["name"],
        user=os.environ["SPIDER_STORAGE_DB_USERNAME"],
        password=os.environ["SPIDER_STORAGE_DB_PASSWORD"],
        autocommit=True,
    )


def _batch_widths(
    db: mysql.connector.MySQLConnection, spider_db: mysql.connector.MySQLConnection, job: int
) -> list[int]:
    with db.cursor() as cursor:
        cursor.execute("SELECT spider_id FROM query_jobs WHERE id=%s", (job,))
        root = cursor.fetchone()[0]
    widths = []
    with spider_db.cursor() as cursor:
        cursor.execute(
            "SELECT compressed_serialized_task_graph FROM jobs "
            "WHERE id=%s OR root_id=%s ORDER BY id",
            (root, root),
        )
        for (blob,) in cursor:
            with zstandard.ZstdDecompressor().stream_reader(blob) as reader:
                graph = json.load(reader)
            count = sum(
                t["tdl_context"]["task_func"] == "query::clp_s_search" for t in graph["tasks"]
            )
            if count:
                widths.append(count)
    return widths


def _plan_order(plans: list[str], run: int) -> list[str]:
    if run == 0:
        return plans
    cycle, start = divmod(run - 1, len(plans))
    order = plans[::-1] if cycle % 2 else plans
    return order[start:] + order[:start]


def _references(paths: list[Path], combined: bool) -> tuple[dict, dict]:
    flat = {}
    widths = {}
    for path in paths:
        for line in path.read_text().splitlines():
            row = json.loads(line)
            if row["combined"] != combined:
                continue
            if row["plan"] == "flat":
                existing = flat.setdefault(row["case"], row)
                if any(existing[key] != row[key] for key in ("hit_digest", "timeline_digest")):
                    msg = f"Conflicting flat references for {row['case']}"
                    raise ValueError(msg)
            if "widths" in row:
                widths[row["case"], row["plan"]] = row["widths"]
    return flat, widths


def _verify(row: dict, expected: dict, widths: list[int] | None) -> None:
    keys = ["hit_count", "hit_digest"]
    if row["combined"]:
        keys += ["timeline_digest", "timeline_scans", "match_count"]
    if row["plan"] == "flat":
        keys.append("hit_scans")
    if any(row[key] != expected[key] for key in keys):
        msg = f"Different results or scan counts for job {row['job']}: {keys}"
        raise ValueError(msg)
    if (
        row.get("hit_batch_widths") is not None and sum(row["hit_batch_widths"]) != row["hit_scans"]
    ) or row["unique_scans"] != row["hit_scans"] + row["timeline_scans"]:
        msg = f"Actual archive calls differ from the submitted Spider graphs for job {row['job']}"
        raise ValueError(msg)
    if widths is not None and row.get("hit_batch_widths", widths) != widths:
        msg = f"Spider's archive batches differ from the reference for job {row['job']}"
        raise ValueError(msg)
    if not 0 < row["hit_scans"] <= expected["selected"]:
        msg = f"Invalid number of hit scans for job {row['job']}"
        raise ValueError(msg)


def main() -> None:
    """Run the selected benchmark operation."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--api", required=True)
    parser.add_argument(
        "--coordinator-command",
        required=True,
        nargs="+",
        help="Supply the coordinator command as the final command-line option",
    )
    parser.add_argument("--scans", required=True, type=Path)
    parser.add_argument(
        "--storage-config", type=Path, help="Read submitted batch widths from Spider"
    )
    parser.add_argument(
        "--manifest", type=Path, help="Record launch order as bounds-ranked archive indices"
    )
    parser.add_argument("--oracle", required=True, type=Path, nargs="+")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--cases", choices=CASES, nargs="+", default=list(CASES))
    parser.add_argument(
        "--plans",
        choices=["flat", "fixed", "constant", "adaptive", "batched"],
        nargs="+",
        default=["flat", "fixed", "adaptive"],
    )
    parser.add_argument("--batch", type=int, default=2)
    parser.add_argument("--hit-only", action="store_true")
    parser.add_argument("--repetitions", type=int, default=6)
    args = parser.parse_args()
    db_config = json.loads(args.config.read_text())["database"]
    datasets = json.loads(args.manifest.read_text()) if args.manifest else {}
    archive_ranks = {
        archive["id"]: rank
        for collection in datasets.values()
        for rank, archive in enumerate(
            sorted(collection, key=lambda a: (-max(a["end_timestamp"], 0), a["id"])), 1
        )
    }
    flat, widths = _references(args.oracle, not args.hit_only)
    with (
        mysql.connector.connect(
            host=db_config["host"],
            port=db_config["port"],
            database=db_config["names"]["clp"],
            user=os.environ["CLP_DB_USER"],
            password=os.environ["CLP_DB_PASS"],
            autocommit=True,
        ) as db,
        _spider_connection(args.storage_config) as spider_db,
        args.out.open("x", buffering=1) as output,
    ):
        for run in range(args.repetitions + 1):
            for position, plan in enumerate(_plan_order(args.plans, run), 1):
                batch = 0 if plan == "flat" else args.batch
                command = [word.replace("{batch}", str(batch)) for word in args.coordinator_command]
                with coordinator(command, batch, plan):
                    for case in args.cases:
                        row = run_query(args.api, db, args.scans, case, not args.hit_only)
                        if archive_ranks:
                            row["hit_archive_ranks_in_launch_order"] = [
                                archive_ranks[archive] for archive in row.pop("hit_archives")
                            ]
                        if spider_db is not None:
                            row["hit_batch_widths"] = _batch_widths(db, spider_db, row["job"])
                        row.update(plan=plan, run=run, position=position, warmup=run == 0)
                        output.write(json.dumps(row) + "\n")
                        sys.stdout.write(
                            f"{case} {plan} job {row['job']} {row['total_seconds']:.3f}\n"
                        )
                        sys.stdout.flush()
                        _verify(
                            row,
                            flat[case],
                            widths.get((case, "fixed" if plan == "batched" else plan)),
                        )


if __name__ == "__main__":
    main()

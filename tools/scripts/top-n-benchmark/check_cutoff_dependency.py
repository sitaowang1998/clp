#!/usr/bin/env python3
"""Exercise a batch's Spider control edges while completed MongoDB writes await task success."""

import argparse
import json
import os
import time
from contextlib import ExitStack
from http import HTTPStatus
from pathlib import Path
from typing import NamedTuple

import mysql.connector
import pymongo
import requests
import zstandard
from check_publication import _root_id
from http_benchmark import _spider_connection, coordinator, read_sse, status, submit, terminal
from job_orchestration.scheduler.constants import QueryJobStatus
from pymongo.collection import Collection
from pymongo.database import Database
from run import fingerprints, HIT_FILTER

PILOT_WIDTH = 2
EXPECTED_BATCHES = 2
ATTEMPTS_WITH_RETRY = 2


class _Connections(NamedTuple):
    db: mysql.connector.MySQLConnection
    spider_db: mysql.connector.MySQLConnection
    mongo_db: Database


def _hit_batches(spider_db: mysql.connector.MySQLConnection, root: int) -> list:
    with spider_db.cursor() as cursor:
        cursor.execute(
            "SELECT id, parent_id, compressed_serialized_task_graph FROM jobs "
            "WHERE id=%s OR root_id=%s ORDER BY id",
            (root, root),
        )
        jobs = cursor.fetchall()
    batches = []
    for job, parent, blob in jobs:
        with zstandard.ZstdDecompressor().stream_reader(blob) as reader:
            tasks = json.load(reader)["tasks"]
        hits = []
        finishes = []
        for index, task in enumerate(tasks):
            name = task["tdl_context"]["task_func"]
            if name == "query::clp_s_search":
                hits.append(index)
            elif name == "query::finish_hit_batch":
                finishes.append(task["wait_for"])
            elif name in {"query::after_batch", "query::check_cutoff"}:
                msg = f"Job {job} contains legacy task {name}"
                raise ValueError(msg)
        if hits:
            if finishes and finishes != [hits]:
                msg = f"Cutoff parents {finishes} differ from archive tasks {hits}"
                raise ValueError(msg)
            batches.append({"job": job, "parent": parent, "hit_tasks": hits, "wait_for": finishes})
    return batches


def _wait_for_attempts(
    attempts: Path, job: int, count: int, coll: Collection, pilot: set[str]
) -> None:
    expires = time.monotonic() + 60
    while time.monotonic() < expires:
        if (
            attempts.exists()
            and attempts.read_text().splitlines() == [str(job)] * count
            and set(coll.distinct("_id.archive_id", HIT_FILTER)) == pilot
        ):
            return
        time.sleep(0.05)
    msg = f"Waiting for {count} completed core writes and both pilot archives"
    raise TimeoutError(msg)


def _snapshot(
    coll: Collection,
    db: mysql.connector.MySQLConnection,
    spider_db: mysql.connector.MySQLConnection,
    root: int,
    job: int,
) -> dict:
    return {
        "sql_status": int(status(db, job)),
        "stored_hits": coll.count_documents(HIT_FILTER),
        "cutoff_index": "timestamp_-1__id_1" in coll.index_information(),
        "hits_ready": coll.find_one({"_id": "__clp_hits_ready"}) is not None,
        "hit_batches": _hit_batches(spider_db, root),
    }


def _check_case(
    args: argparse.Namespace,
    connections: _Connections,
    pilot: list[str],
    outcome: str,
    reference: dict,
) -> dict:
    db, spider_db, mongo_db = connections
    gate = args.stack / "data" / ("hold-written-hit-" + pilot[0])
    attempts = gate.with_suffix(".attempts")
    with ExitStack() as cleanup:
        gate.touch(exist_ok=False)
        for suffix in ["", ".attempts", ".fail", ".retry", ".consumed"]:
            cleanup.callback(gate.with_suffix(suffix).unlink, missing_ok=True)
        job, url = submit(args.api, "dense", True)
        coll = mongo_db[str(job)]
        held = []
        for attempt in range(1, (ATTEMPTS_WITH_RETRY if outcome == "retry" else 1) + 1):
            _wait_for_attempts(attempts, job, attempt, coll, set(pilot))
            root = _root_id(db, job)
            time.sleep(0.25)
            seen = _snapshot(coll, db, spider_db, root, job)
            if (
                seen["sql_status"] != QueryJobStatus.RUNNING
                or seen["cutoff_index"]
                or seen["hits_ready"]
                or len(seen["hit_batches"]) != 1
                or seen["hit_batches"][0]["wait_for"] != [[0, 1]]
            ):
                msg = f"Cutoff ran before successful batch completion: {seen}"
                raise ValueError(msg)
            held.append(seen)
            if outcome == "retry" and attempt == 1:
                gate.with_suffix(".retry").touch()
        if outcome == "exhaust":
            gate.with_suffix(".fail").touch()
        else:
            gate.unlink()
        final = terminal(db, job)
        final_observation = _snapshot(coll, db, spider_db, root, job)
        response_url = url + "?early_hits=true&sorted=true&raw_docs=true"
        writes = len(attempts.read_text().splitlines())
        data = {
            "job": job,
            "root": root,
            "case": outcome,
            "after_writes_before_success": held,
            "completed_held_archive_writes": writes,
            "terminal": final_observation,
        }
        if outcome == "exhaust":
            response = requests.get(response_url, timeout=20)
            data["early_hits_http"] = response.status_code
            if (
                final != QueryJobStatus.FAILED
                or response.status_code != HTTPStatus.INTERNAL_SERVER_ERROR
                or final_observation["cutoff_index"]
                or final_observation["hits_ready"]
                or len(final_observation["hit_batches"]) != 1
                or writes < ATTEMPTS_WITH_RETRY
            ):
                msg = f"Failure escaped the batch boundary: {data}"
                raise ValueError(msg)
        else:
            hits, _ = read_sse(response_url)
            buckets, _ = read_sse(url + "/timeline")
            values = fingerprints(
                hits, [{"_id": b["timestamp"], "count": b["count"]} for b in buckets]
            )
            data.update(values)
            if (
                final != QueryJobStatus.SUCCEEDED
                or not final_observation["cutoff_index"]
                or not final_observation["hits_ready"]
                or len(final_observation["hit_batches"]) != EXPECTED_BATCHES
                or final_observation["hit_batches"][1]["parent"]
                != final_observation["hit_batches"][0]["job"]
                or writes != (ATTEMPTS_WITH_RETRY if outcome == "retry" else 1)
                or any(values[k] != v for k, v in reference.items())
            ):
                msg = f"Successful dependency run disagrees with the reference: {data}"
                raise ValueError(msg)
        return data


def main() -> None:
    """Run the archive gate against the configured private stack."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stack", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--oracle", required=True, type=Path)
    parser.add_argument("--api", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--coordinator-command", required=True, nargs="+")
    args = parser.parse_args()
    cfg = json.loads((args.stack / "clp.json").read_text())
    archives = json.loads(args.manifest.read_text())["topncontrolled"]
    pilot = [
        a["id"]
        for a in sorted(archives, key=lambda a: (-a["end_timestamp"], a["id"]))[:PILOT_WIDTH]
    ]
    reference = json.loads(args.oracle.read_text())["dense"]
    cache = cfg["results_cache"]
    with (
        args.out.open("x", buffering=1) as output,
        mysql.connector.connect(
            host=cfg["database"]["host"],
            port=cfg["database"]["port"],
            database=cfg["database"]["names"]["clp"],
            user=os.environ["CLP_DB_USER"],
            password=os.environ["CLP_DB_PASS"],
            autocommit=True,
        ) as db,
        _spider_connection(args.stack / "storage.json") as spider_db,
        pymongo.MongoClient(cache["host"], cache["port"]) as mongo,
        coordinator(args.coordinator_command, PILOT_WIDTH),
    ):
        connections = _Connections(db, spider_db, mongo[cache["db_name"]])
        for outcome in ["release", "retry", "exhaust"]:
            row = _check_case(args, connections, pilot, outcome, reference)
            output.write(json.dumps(row) + "\n")


if __name__ == "__main__":
    main()

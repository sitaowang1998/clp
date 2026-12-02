#!/usr/bin/env python3
"""Verify publication while a single timeline archive is held open in the benchmark launcher."""

import argparse
import json
import os
import sys
import time
from collections.abc import Callable
from contextlib import ExitStack
from http import HTTPStatus
from pathlib import Path

import mysql.connector
import requests
from http_benchmark import coordinator, read_sse, status, submit, terminal
from job_orchestration.scheduler.constants import QueryJobStatus
from run import fingerprints


def _root_id(db: mysql.connector.MySQLConnection, job: int) -> int:
    with db.cursor() as cursor:
        cursor.execute("SELECT spider_id FROM query_jobs WHERE id=%s", (job,))
        return cursor.fetchone()[0]


def _wait_for_archive(entered: Path, collection: str) -> None:
    expires = time.monotonic() + 120
    while not entered.exists() and time.monotonic() < expires:
        time.sleep(0.05)
    if not entered.exists() or entered.read_text().strip() != collection:
        msg = f"Wrong archive collection at the gate for {collection}"
        raise RuntimeError(msg)


def scenario(
    api: str,
    db: mysql.connector.MySQLConnection,
    gate: Path,
    outcome: str,
    restart: Callable[[], None],
) -> dict:
    """Check independent publication and two reconnects around a terminal transition."""
    empty = outcome == "empty"
    expect_success = outcome in {"succeed", "empty", "restart"}
    gate.touch(exist_ok=False)
    entered = gate.with_suffix(".entered")
    fail = gate.with_suffix(".fail")
    try:
        job, result_url = submit(api, "empty" if empty else "dense", True)
        hit_url = result_url + "?early_hits=true&sorted=true&raw_docs=true"
        timeline_url = result_url + "/timeline"
        _wait_for_archive(entered, f"{job}-timeline")
        rows, _ = read_sse(hit_url)
        reconnect, _ = read_sse(hit_url)
        status_at_hits = status(db, job)
        if (
            reconnect != rows
            or status_at_hits != QueryJobStatus.RUNNING
            or len(rows) != (0 if empty else 50)
        ):
            msg = f"Incorrect early delivery state for {job}"
            raise ValueError(msg)
        root_id = _root_id(db, job)
        if outcome == "restart":
            restart()
        if expect_success:
            gate.unlink()
        elif outcome == "fail":
            fail.touch()
        else:
            response = requests.delete(api + f"/query/{job}", timeout=20)
            response.raise_for_status()
        final_status = terminal(db, job)
        expected = (
            QueryJobStatus.SUCCEEDED
            if expect_success
            else {"fail": QueryJobStatus.FAILED, "cancel": QueryJobStatus.CANCELLED}[outcome]
        )
        if _root_id(db, job) != root_id:
            msg = "The CLP query changed its Spider root ID"
            raise ValueError(msg)
        if final_status != expected or read_sse(hit_url)[0] != rows:
            msg = f"Wrong final state or hits for {job}"
            raise ValueError(msg)
        try:
            buckets, _ = read_sse(timeline_url)
            code = HTTPStatus.OK
        except requests.HTTPError as error:
            code = error.response.status_code
            buckets = []
        if (code == HTTPStatus.OK) != expect_success:
            msg = f"Wrong timeline HTTP status {code}"
            raise ValueError(msg)
        return {
            "job": job,
            "outcome": outcome,
            "empty": empty,
            "root": root_id,
            "status_at_hits": status_at_hits,
            "final_status": final_status,
            "timeline_http": code,
            "reread_matches": True,
            **fingerprints(
                rows, [{"_id": row["timestamp"], "count": row["count"]} for row in buckets]
            ),
        }
    finally:
        for path in [gate, fail, entered]:
            path.unlink(missing_ok=True)


def _hit_fault(
    api: str, db: mysql.connector.MySQLConnection, stack: Path, archive: str, outcome: str
) -> dict:
    retry = outcome == "retry"
    gate = stack / "data" / (("retry-hit-" if retry else "hold-hit-") + archive)
    gate.touch(exist_ok=False)
    try:
        job, url = submit(api, "dense", True)
        if not retry:
            _wait_for_archive(gate.with_suffix(".entered"), str(job))
            if outcome == "fail":
                gate.with_suffix(".fail").touch()
            else:
                response = requests.delete(api + f"/query/{job}", timeout=20)
                response.raise_for_status()
        final_status = terminal(db, job)
        expected = {
            "retry": QueryJobStatus.SUCCEEDED,
            "fail": QueryJobStatus.FAILED,
            "cancel": QueryJobStatus.CANCELLED,
        }[outcome]
        if final_status != expected:
            msg = f"Unexpected status after hit fault for {job}"
            raise ValueError(msg)
        hit_url = url + "?early_hits=true&sorted=true&raw_docs=true"
        response = requests.get(hit_url, timeout=20)
        attempts = (
            (stack / "logs/scans.tsv").read_text().splitlines().count(f"{job}\t{archive}\thit")
        )
        if retry and (not gate.with_suffix(".consumed").exists() or attempts < RETRY_ATTEMPTS):
            msg = "Expected a replay after successful core writes"
            raise ValueError(msg)
        if response.ok != retry:
            msg = f"Unexpected hit response {response.status_code}"
            raise ValueError(msg)
        rows = read_sse(hit_url)[0] if retry else []
        buckets = read_sse(url + "/timeline")[0] if retry else []
        return {
            "job": job,
            "outcome": outcome,
            "final_status": final_status,
            "hit_http": response.status_code,
            "target_archive_attempts": attempts,
            **fingerprints(rows, [{"_id": r["timestamp"], "count": r["count"]} for r in buckets]),
        }
    finally:
        for path in [
            gate,
            gate.with_suffix(".entered"),
            gate.with_suffix(".consumed"),
            gate.with_suffix(".fail"),
        ]:
            path.unlink(missing_ok=True)


RETRY_ATTEMPTS = 2


def main() -> None:
    """Run the selected benchmark operation."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", required=True)
    parser.add_argument("--stack", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--hit-faults", action="store_true")
    parser.add_argument("--coordinator-command", required=True, nargs="+")
    args = parser.parse_args()
    cfg = json.loads((args.stack / "clp.json").read_text())["database"]
    archives = json.loads(args.manifest.read_text())["topncontrolled"]
    archive = archives[0]["id"]
    gate = args.stack / "data" / ("hold-timeline-" + archive)
    with (
        args.out.open("x", buffering=1) as output,
        mysql.connector.connect(
            host=cfg["host"],
            port=cfg["port"],
            database=cfg["names"]["clp"],
            user=os.environ["CLP_DB_USER"],
            password=os.environ["CLP_DB_PASS"],
            autocommit=True,
        ) as db,
        ExitStack() as stack,
    ):

        def restart() -> None:
            stack.close()
            stack.enter_context(coordinator(args.coordinator_command, 2))

        restart()
        outcomes = (
            ["retry", "fail", "cancel"]
            if args.hit_faults
            else ["succeed", "empty", "restart", "fail", "cancel"]
        )
        for outcome in outcomes:
            if args.hit_faults:
                row = _hit_fault(args.api, db, args.stack, archives[-1]["id"], outcome)
            else:
                row = scenario(args.api, db, gate, outcome, restart)
            output.write(json.dumps(row) + "\n")
            sys.stdout.write(json.dumps(row) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    main()

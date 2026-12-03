#!/usr/bin/env python3
"""Restart a private Spider stack while a CLP root waits for a timeline archive."""

import argparse
import json
import os
import signal
import socket
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager, ExitStack
from pathlib import Path

import mysql.connector
from check_publication import _root_id, _wait_for_archive
from http_benchmark import coordinator, read_sse, status, submit
from job_orchestration.scheduler.constants import QueryJobStatus
from run import fingerprints

SERVICE = Path(__file__).resolve().with_name("service.sh")
EXPECTED_HITS = 50


@contextmanager
def _service(name: str, stack: Path, port: int) -> Iterator[None]:
    with (
        (stack / "logs" / f"restart-{name}.log").open("ab") as log,
        subprocess.Popen(
            [str(SERVICE), name], stdout=log, stderr=log, start_new_session=True
        ) as process,
    ):
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    msg = f"{name} exited during startup"
                    raise RuntimeError(msg)
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                raise TimeoutError(port)
            yield
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()


def _snapshot(
    db: mysql.connector.MySQLConnection,
    spider_db: mysql.connector.MySQLConnection,
    job: int,
    root: int,
) -> dict:
    with spider_db.cursor(dictionary=True) as cursor:
        cursor.execute(
            "SELECT id,parent_id,root_id,state FROM jobs WHERE id=%s OR root_id=%s ORDER BY id",
            (root, root),
        )
        rows = cursor.fetchall()
    return {"clp_status": status(db, job), "spider_jobs": rows}


def _control(
    api: str, db: mysql.connector.MySQLConnection, hits: list[dict]
) -> tuple[int, list[dict]]:
    control, control_url = submit(api, "dense", False)
    until = time.monotonic() + 20
    while status(db, control) in {QueryJobStatus.PENDING, QueryJobStatus.RUNNING}:
        if time.monotonic() > until:
            raise TimeoutError(control)
        time.sleep(0.1)
    if status(db, control) != QueryJobStatus.SUCCEEDED:
        msg = f"Fresh query {control} did not succeed after restart"
        raise RuntimeError(msg)
    control_rows, _ = read_sse(control_url + "?sorted=true&raw_docs=true")
    if hits != control_rows:
        msg = "Fresh control query returned different hits"
        raise RuntimeError(msg)
    return control, control_rows


def _storage_errors(log: Path) -> list[dict]:
    return [
        json.loads(line)["fields"]
        for line in log.read_text().splitlines()
        if line.startswith("{") and json.loads(line)["level"] == "ERROR"
    ]


def _reattach_errors(log: Path) -> list[dict]:
    deadline = time.monotonic() + 2
    while "fatal error" not in log.read_text() and time.monotonic() < deadline:
        time.sleep(0.1)
    return _storage_errors(log)


def _check(
    stack: Path,
    db: mysql.connector.MySQLConnection,
    spider_db: mysql.connector.MySQLConnection,
    archive: str,
    observe: int,
) -> dict:
    api_port = json.loads((stack / "clp.json").read_text())["api_server"]["port"]
    scheduler_port = json.loads((stack / "scheduler.json").read_text())["port"]
    api = f"http://127.0.0.1:{api_port}"
    gate = stack / "data" / ("hold-timeline-" + archive)
    gate.touch(exist_ok=False)
    try:
        with (
            _service("api", stack, api_port),
            ExitStack() as spider,
            ExitStack() as clp,
        ):
            spider.enter_context(_service("spider", stack, scheduler_port))
            coord = [str(SERVICE), "coordinator"]
            clp.enter_context(coordinator(coord, 2))
            job, url = submit(api, "dense", True)
            _wait_for_archive(gate.with_suffix(".entered"), f"{job}-timeline")
            hit_url = url + "?early_hits=true&raw_docs=true&sorted=true"
            hits, _ = read_sse(hit_url)
            root = _root_id(db, job)
            before = _snapshot(db, spider_db, job, root)
            if (
                before["clp_status"] != QueryJobStatus.RUNNING
                or len(hits) != EXPECTED_HITS
                or "blocking" not in before["spider_jobs"][0]["state"].lower()
            ):
                msg = "Original query failed to reach the required blocked-parent state"
                raise RuntimeError(msg)
            clp.close()
            spider.close()
            stopped = _snapshot(db, spider_db, job, root)
            gate.unlink()
            try:
                spider.enter_context(_service("spider", stack, scheduler_port))
            except (TimeoutError, RuntimeError):
                errors = _storage_errors(stack / "logs/storage.console")
                if not any("can't be recovered" in entry.get("error", "") for entry in errors):
                    raise
                reread, _ = read_sse(hit_url)
                return {
                    "job": job,
                    "root": root,
                    "before_restart": before,
                    "while_stopped": stopped,
                    "storage_startup_errors": errors,
                    "after_failed_startup": _snapshot(db, spider_db, job, root),
                    "original_early_hits_identical_after_restart": reread == hits,
                    "original_hit_count": len(hits),
                    "post_restart_control_job": None,
                }
            clp.enter_context(coordinator(coord, 2))
            after_reattach = _snapshot(db, spider_db, job, root)
            storage_errors = _reattach_errors(stack / "logs/storage.console")
            needs_restart = any("fatal error" in entry["message"] for entry in storage_errors)
            if needs_restart:
                clp.close()
                spider.close()
                spider.enter_context(_service("spider", stack, scheduler_port))
                clp.enter_context(coordinator(coord, 2))
            control, control_rows = _control(api, db, hits)
            samples = []
            for delay in (0, observe):
                time.sleep(delay)
                samples.append(_snapshot(db, spider_db, job, root))
            reread, _ = read_sse(hit_url)
            return {
                "restarted": [
                    "CLP coordinator",
                    "Spider storage",
                    "scheduler",
                    "4 execution managers",
                ],
                "retained": ["CLP API", "MariaDB", "MongoDB"],
                "job": job,
                "root": root,
                "before_restart": before,
                "while_stopped": stopped,
                "after_reattach": after_reattach,
                "storage_errors_after_reattach": storage_errors,
                "second_startup_before_control": needs_restart,
                "post_restart_control_job": control,
                "post_restart_control_status": status(db, control),
                "post_restart_control_hit_digest": fingerprints(control_rows, [])["hit_digest"],
                "samples_after_control_seconds": [0, observe],
                "post_restart_samples": samples,
                "original_early_hits_identical_after_restart": reread == hits,
                "original_hit_count": len(hits),
            }
    finally:
        gate.unlink(missing_ok=True)
        gate.with_suffix(".entered").unlink(missing_ok=True)


def main() -> None:
    """Run against the configured, seeded private stack with all service processes stopped."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--observe-seconds", type=int, default=15)
    args = parser.parse_args()
    stack = Path(os.environ["CLP_HOME"])
    cfg = json.loads((stack / "clp.json").read_text())["database"]
    archive = json.loads(args.manifest.read_text())["topncontrolled"][0]["id"]
    spider_cfg = json.loads((stack / "storage.json").read_text())["runtime"]["db"]
    with (
        mysql.connector.connect(
            host=cfg["host"],
            port=cfg["port"],
            database=cfg["names"]["clp"],
            user=os.environ["CLP_DB_USER"],
            password=os.environ["CLP_DB_PASS"],
            autocommit=True,
        ) as db,
        mysql.connector.connect(
            host=spider_cfg["host"],
            port=spider_cfg["port"],
            database=spider_cfg["name"],
            user=os.environ["SPIDER_STORAGE_DB_USERNAME"],
            password=os.environ["SPIDER_STORAGE_DB_PASSWORD"],
            autocommit=True,
        ) as spider_db,
    ):
        result = _check(stack, db, spider_db, archive, args.observe_seconds)
    with args.out.open("x") as output:
        output.write(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()

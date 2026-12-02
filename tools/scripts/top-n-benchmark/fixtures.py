#!/usr/bin/env python3
"""Prepare immutable search archives for the top-N prototype benchmark."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

import mysql.connector
from clp_py_utils.clp_config import ClpConfig
from clp_py_utils.clp_metadata_db_utils import add_dataset

ARCHIVES = 24
ROWS = 8192
TIED_ARCHIVES = 4
MIN_SAMPLE = 2


def generate(controlled_dir: Path, clp_s: Path) -> list[dict]:
    """Compress one deterministic event file per non-overlapping timestamp window."""
    controlled_dir.mkdir(parents=True)
    source = controlled_dir.parent.parent / "events.jsonl"
    archives = []
    for index in range(ARCHIVES):
        with source.open("w") as output:
            for row in range(ROWS):
                timestamp = 1_700_000_000_000 + index * 60_000 + row
                # Exactly one event per archive participates in the boundary-tie query.
                event = {
                    "timestamp": timestamp,
                    "severity": "error" if row % 8 == 0 else "info",
                    "rare": index == 0 and row == 0,
                    "boundary": row == ROWS - 1,
                    "message": f"event from worker {index}, request {row}",
                }
                if row == ROWS - 1 and index >= ARCHIVES - TIED_ARCHIVES:
                    event["timestamp"] = 1_700_001_440_000
                output.write(json.dumps(event, separators=(",", ":")) + "\n")
        compressed = subprocess.run(
            [
                clp_s,
                "c",
                "--timestamp-key",
                "timestamp",
                "--single-file-archive",
                "--print-archive-stats",
                controlled_dir,
                source,
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        archive = json.loads(compressed.stdout)
        archive["events"] = ROWS
        archives.append(archive)
    return archives


def sample_hdfs(directory: Path, metadata: Path, source: Path, count: int) -> list[dict]:
    """Select evenly spaced archive ranks across the observed end timestamps."""
    archives = sorted(
        json.loads(metadata.read_text())["archives"],
        key=lambda archive: (archive["end_timestamp"], archive["id"]),
    )
    if not MIN_SAMPLE <= count <= len(archives):
        msg = "HDFS sample size must be between 2 and the number of available archives"
        raise ValueError(msg)
    sample = [archives[index * (len(archives) - 1) // (count - 1)] for index in range(count)]
    directory.mkdir(parents=True)
    for archive in sample:
        path = (source / archive["id"]).resolve(strict=True)
        (directory / archive["id"]).symlink_to(path, target_is_directory=path.is_dir())
        archive["events"] = sum(span["e"] - span["s"] for span in archive["range_index"])
    return sample


def seed_sql(config_path: Path, datasets: dict[str, list[dict]]) -> None:
    """Register the prepared archives in the isolated CLP metadata database."""
    config = ClpConfig.model_validate_json(config_path.read_bytes())
    db = config.database
    with (
        mysql.connector.connect(
            host=db.host,
            port=db.port,
            user=os.environ["CLP_DB_USER"],
            password=os.environ["CLP_DB_PASS"],
            database=db.names["clp"],
            autocommit=True,
        ) as connection,
        connection.cursor() as cursor,
    ):
        for dataset, archives in datasets.items():
            if dataset not in {"topncontrolled", "topnhdfs"}:
                msg = f"Unexpected benchmark dataset {dataset}"
                raise ValueError(msg)
            cursor.execute("SELECT name FROM clp_datasets WHERE name=%s", (dataset,))
            if cursor.fetchone() is None:
                add_dataset(connection, cursor, "clp_", dataset, config.archive_output)
            for index, archive in enumerate(archives):
                cursor.execute(
                    f"INSERT IGNORE INTO clp_{dataset}_archives"  # noqa: S608 - dataset allowlist above
                    " (id, begin_timestamp, end_timestamp, uncompressed_size, size, creator_id,"
                    " creation_ix) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    (
                        archive["id"],
                        archive["begin_timestamp"],
                        archive["end_timestamp"],
                        archive["uncompressed_size"],
                        archive["size"],
                        "top-n-benchmark",
                        index,
                    ),
                )
            cursor.execute(f"SELECT id FROM clp_{dataset}_archives")  # noqa: S608
            if {row[0] for row in cursor} != {archive["id"] for archive in archives}:
                msg = f"Metadata table contains unexpected archive IDs for {dataset}"
                raise ValueError(msg)


def main() -> None:
    """Run the selected benchmark operation."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", required=True, type=Path)
    parser.add_argument("--clp-s", required=True, type=Path)
    parser.add_argument(
        "--config", type=Path, help="Optionally register archives in CLP's database"
    )
    parser.add_argument("--hdfs-metadata", type=Path)
    parser.add_argument("--hdfs-archives", type=Path)
    parser.add_argument("--hdfs-count", type=int, default=32)
    options = parser.parse_args()
    manifest = options.work / "manifest.json"
    if manifest.exists():
        datasets = json.loads(manifest.read_text())
    else:
        base = options.work / "archives"
        datasets = {"topncontrolled": generate(base / "topncontrolled", options.clp_s)}
        if options.hdfs_metadata:
            datasets["topnhdfs"] = sample_hdfs(
                base / "topnhdfs", options.hdfs_metadata, options.hdfs_archives, options.hdfs_count
            )
        for archives in datasets.values():
            for archive in archives:
                archive.pop("range_index", None)
        manifest.write_text(json.dumps(datasets, indent=2) + "\n")
    if options.config:
        seed_sql(options.config, datasets)
    sys.stdout.write(json.dumps({k: len(v) for k, v in datasets.items()}) + "\n")


if __name__ == "__main__":
    main()

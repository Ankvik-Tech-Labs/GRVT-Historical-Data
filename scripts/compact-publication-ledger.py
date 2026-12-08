#!/usr/bin/env python3
"""Build a smaller, verified SQLite copy while holding the publication lock."""

import argparse
import fcntl
import json
import os
import shutil
import sqlite3
import tempfile
import zlib
from base64 import b64decode
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from functools import partial
from itertools import islice
from pathlib import Path

PAYLOADS = {
    "revisions": ("request_json", "manifest_json", "journal_json"),
    "segments": (),
    "parts": ("record_json",),
    "manifest_shards": ("payload_json",),
    "per_date_runs": (),
}
LEGACY_PREFIX = "zlib-json-v1:"
MIN_FREE_BYTES = 4 * 1024**3


def compact_payload(value):
    if isinstance(value, bytes):
        try:
            raw = zlib.decompress(value)
        except zlib.error:
            return value
        compressed = zlib.compress(raw, level=9)
        return compressed if len(compressed) < len(value) else value
    if not isinstance(value, str):
        return value
    if value.startswith(LEGACY_PREFIX):
        value = zlib.decompress(
            b64decode(value[len(LEGACY_PREFIX) :], validate=True)
        )
        return zlib.compress(value, level=9)
    if len(value) >= 1_000_000:
        compressed = zlib.compress(value.encode("utf-8"), level=9)
        if len(compressed) < len(value):
            return compressed
    return value


def check_space(directory):
    if shutil.disk_usage(directory).free < MIN_FREE_BYTES:
        raise RuntimeError("stopping ledger copy with less than 4 GiB free")


def compact_row(row, positions):
    values = list(row)
    for position in positions:
        values[position] = compact_payload(values[position])
    return values


def decode_json(value):
    if isinstance(value, bytes):
        return json.loads(zlib.decompress(value))
    if value.startswith(LEGACY_PREFIX):
        return json.loads(
            zlib.decompress(b64decode(value[len(LEGACY_PREFIX) :], validate=True))
        )
    return json.loads(value)


def manifest_summary(manifest):
    if manifest.get("format") == "grvt-cumulative-manifest-sharded-v1":
        summary = manifest["summary"]
    else:
        summary = {
            "trades_full_day_complete": manifest.get("trades", {}).get(
                "full_day_complete", False
            ),
            "ohlcv_status": manifest.get("ohlcv", {}).get("status"),
            "market_latest_snapshot": manifest.get("market", {}).get(
                "latest_snapshot", {}
            ),
        }
    return compact_summary(summary)


def compact_summary(summary):
    latest = summary.get("market_latest_snapshot") or {}
    return {
        "trades_full_day_complete": summary.get(
            "trades_full_day_complete", False
        ),
        "ohlcv_status": summary.get("ohlcv_status"),
        "market_latest_snapshot": {
            key: latest[key]
            for key in ("complete", "candle_overlap_policy_version")
            if key in latest
        },
    }


def compact_request(request):
    report = request.get("trade_report") or {}
    instruments = report.get("instruments") or {}
    compacted = {
        "end_ns": request.get("end_ns"),
        "trade_report": {
            "complete": report.get("complete", False),
            "start_ns": report.get("start_ns"),
            "end_ns": report.get("end_ns"),
            "instruments": {
                name: {"path": record.get("path")}
                for name, record in instruments.items()
            },
        },
    }
    if "recovery_journals" in request:
        compacted["recovery_journals"] = request["recovery_journals"]
    return compacted


def copy_ledger(source, destination, workers, *, externalize_published=False):
    check_space(destination.parent)
    with (
        closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as old,
        closing(sqlite3.connect(destination)) as new,
        ThreadPoolExecutor(max_workers=workers) as pool,
    ):
        old.execute("BEGIN")
        tables = dict(
            old.execute("SELECT name,sql FROM sqlite_schema WHERE type='table'")
        )
        unsupported = old.execute(
            "SELECT name FROM sqlite_schema WHERE type NOT IN ('table', 'index')"
        ).fetchone()
        if (
            unsupported
            or not set(tables) <= PAYLOADS.keys()
            or "revisions" not in tables
        ):
            raise RuntimeError("unrecognized publication ledger schema")
        prunable = set()
        if externalize_published:
            prunable = {
                (day, revision)
                for day, revision in old.execute(
                    "SELECT day,revision FROM revisions "
                    "WHERE status='committed' AND remote_verified=1 AND pruned=1"
                )
            }
        latest_committed = {
            (day, revision)
            for day, revision in old.execute(
                "SELECT day,MAX(revision) FROM revisions "
                "WHERE status='committed' GROUP BY day"
            )
        }
        new.execute("PRAGMA journal_mode=OFF")
        new.execute(
            f"PRAGMA user_version={old.execute('PRAGMA user_version').fetchone()[0]}"
        )
        new.execute(
            f"PRAGMA application_id={old.execute('PRAGMA application_id').fetchone()[0]}"
        )
        for table, payloads in PAYLOADS.items():
            if table not in tables:
                continue
            new.execute(tables[table])
            source_columns = [
                column[1] for column in old.execute(f"PRAGMA table_info({table})")
            ]
            if table == "revisions" and "manifest_summary_json" not in source_columns:
                new.execute("ALTER TABLE revisions ADD COLUMN manifest_summary_json TEXT")
            target_columns = [
                column[1] for column in new.execute(f"PRAGMA table_info({table})")
            ]
            rows = old.execute(f"SELECT * FROM {table} ORDER BY rowid")
            columns = [column[0] for column in rows.description]
            positions = [columns.index(column) for column in payloads if column in columns]
            placeholders = ",".join("?" for _ in target_columns)
            insert = (
                f"INSERT INTO {table} ({','.join(target_columns)}) "
                f"VALUES ({placeholders})"
            )
            compact = partial(compact_row, positions=positions)
            count = 0
            progress_interval = 10 if table == "revisions" else 256
            with new:
                while batch := list(islice(rows, workers)):
                    for values in pool.map(compact, batch):
                        row = dict(zip(columns, values))
                        key = (row.get("day"), row.get("revision"))
                        if (
                            table == "manifest_shards"
                            and key in prunable
                        ) or (
                            table == "parts"
                            and key in prunable
                            and key not in latest_committed
                        ):
                            continue
                        if table == "revisions" and key in prunable:
                            summary = row.get("manifest_summary_json")
                            if summary is not None:
                                summary = json.dumps(
                                    compact_summary(decode_json(summary)),
                                    sort_keys=True,
                                )
                            elif row.get("manifest_json") is not None:
                                summary = json.dumps(
                                    manifest_summary(decode_json(row["manifest_json"])),
                                    sort_keys=True,
                                )
                            if summary is None:
                                raise RuntimeError(
                                    f"cannot externalize revision without manifest summary: {key}"
                                )
                            row["manifest_json"] = None
                            row["journal_json"] = None
                            row["request_json"] = json.dumps(
                                compact_request(decode_json(row["request_json"])),
                                sort_keys=True,
                            )
                            row["manifest_summary_json"] = summary
                        values = [row.get(column) for column in target_columns]
                        new.execute(insert, values)
                        check_space(destination.parent)
                        count += 1
                        if count % progress_interval == 0:
                            print(f"Copied {count:,} {table} rows", flush=True)
            print(f"Finished {table} ({count:,} rows)", flush=True)
        for (sql,) in old.execute(
            "SELECT sql FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL"
        ):
            new.execute(sql)
        new.commit()
        if new.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise RuntimeError("compacted ledger failed integrity_check")
        if new.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise RuntimeError("compacted ledger failed foreign_key_check")


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            "The output requires a publisher that can read compressed BLOBs. "
            "It is a point-in-time snapshot. Keep publication paused from the "
            "start of the copy through any separate, verified cutover."
        ),
    )
    parser.add_argument("source", type=Path, help="path to the live publication.sqlite")
    parser.add_argument(
        "output", type=Path, help="unused path for the verified compact copy"
    )
    parser.add_argument("--workers", type=int, default=4, help="compression threads")
    parser.add_argument(
        "--externalize-published-manifests",
        action="store_true",
        help=(
            "externalize payloads for remotely verified, pruned revisions; "
            "the publisher recovers public manifests from GitHub"
        ),
    )
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    source = args.source.resolve(strict=True)
    output = args.output.absolute()
    if os.path.lexists(output):
        parser.error("output already exists")
    with (source.parent / "run-daily.lock").open("rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.exit(
                1,
                "Publication is running. The ledger copy needs the publication lock.\n",
            )
        with tempfile.TemporaryDirectory(
            dir=output.parent, prefix=".publication-"
        ) as work:
            candidate = Path(work) / "publication.sqlite"
            copy_ledger(
                source,
                candidate,
                args.workers,
                externalize_published=args.externalize_published_manifests,
            )
            with candidate.open("rb") as stream:
                os.fsync(stream.fileno())
            os.link(candidate, output)
            print(f"{output}: {output.stat().st_size:,} bytes")


if __name__ == "__main__":
    main()

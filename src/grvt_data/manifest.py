"""Backward-compatible readers and bounded sharding for cumulative manifests."""

import copy
import hashlib
import json
import re
from pathlib import Path

from .storage import decode_ledger_json, write_json_atomic

FORMAT = "grvt-cumulative-manifest-sharded-v1"
ROOT_LIMIT = 1024**3 - 1
# Keep manifest asset counts low to avoid exhausting GitHub's per-user API
# budget on releases with very large cumulative OHLCV manifests. This stays
# comfortably below GitHub's release asset limit while keeping each shard
# bounded in memory and on disk.
SHARD_LIMIT = 64 * 1024**2
MARKER = "$grvt_sharded_v1"


def _json_bytes(value):
    return json.dumps(
        value, sort_keys=True, allow_nan=False
    ).encode("utf-8")


def _asset_bytes(value):
    return (json.dumps(value, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")


def _path(parent, key):
    token = str(key).replace("~", "~0").replace("/", "~1")
    return f"{parent}/{token}"


def _record(path, bundle, day, revision, ordinal, section_path):
    payload = path.read_bytes()
    return {
        "name": path.name,
        "path": str(path.relative_to(bundle)),
        "section_path": section_path,
        "size": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "dataset": "manifest-shard",
        "revision": revision,
        "ordinal": ordinal,
        "day": str(day),
    }


def _shard_tree(value, path, *, bundle, day, revision, shard_limit, records, payloads):
    if isinstance(value, dict):
        if MARKER in value:
            raise ValueError("manifest uses reserved sharding marker key")
        value = {
            key: _shard_tree(
                child,
                _path(path, key),
                bundle=bundle,
                day=day,
                revision=revision,
                shard_limit=shard_limit,
                records=records,
                payloads=payloads,
            )
            for key, child in value.items()
        }
        kind = "object"
        pairs = list(value.items())
        entries = [[key, child] for key, child in pairs]
    elif isinstance(value, list):
        value = [
            _shard_tree(
                child,
                _path(path, index),
                bundle=bundle,
                day=day,
                revision=revision,
                shard_limit=shard_limit,
                records=records,
                payloads=payloads,
            )
            for index, child in enumerate(value)
        ]
        kind = "array"
        entries = value
    else:
        return value

    if len(_json_bytes(value)) <= shard_limit:
        return value

    groups, group, start = [], [], 0
    group_bytes = 0

    def record_prefix_size(offset):
        empty = {
            "format": FORMAT,
            "path": path,
            "kind": kind,
            "start": offset,
            "entries": [],
        }
        # Entries are written inside the record's "[]" (still counted here),
        # and write_json_atomic appends a trailing newline.
        return len(_json_bytes(empty)) + 1

    prefix_size = record_prefix_size(start)
    for item in entries:
        item_size = len(_json_bytes(item))
        separator_size = 2 if group else 0  # json.dumps uses ", " between entries
        if group and prefix_size + group_bytes + separator_size + item_size > shard_limit:
            groups.append((start, group))
            start += len(group)
            group = []
            group_bytes = 0
            prefix_size = record_prefix_size(start)
            separator_size = 0

        if prefix_size + group_bytes + separator_size + item_size > shard_limit:
            raise ValueError(f"single manifest entry exceeds shard limit at {path}")

        group.append(item)
        group_bytes += separator_size + item_size
    if group:
        groups.append((start, group))

    for ordinal, (offset, chunk) in enumerate(groups, len(records) + 1):
        name = f"manifest-rev{revision:02d}-shard{ordinal:04d}.json"
        target = bundle / name
        shard = {
            "format": FORMAT,
            "path": path,
            "kind": kind,
            "start": offset,
            "entries": chunk,
        }
        write_json_atomic(target, shard)
        if target.stat().st_size > shard_limit:
            raise ValueError("manifest shard exceeds configured limit; fail closed")
        record = _record(target, bundle, day, revision, ordinal, path)
        records.append(record)
        payloads[name] = shard
    return {MARKER: {"path": path, "kind": kind, "count": len(entries)}}


def manifest_summary(manifest):
    """Return bounded fields used by scheduling from either manifest format."""
    if manifest.get("format") == FORMAT:
        summary = manifest["summary"]
    elif "trades_full_day_complete" in manifest:
        summary = manifest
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


def shard_manifest(bundle, root_path, manifest, day, revision, *, root_limit=ROOT_LIMIT, shard_limit=SHARD_LIMIT):
    """Write a legacy flat manifest or a v2 root and bounded immutable shards."""
    flat = _json_bytes(manifest) + b"\n"
    if len(flat) <= root_limit:
        write_json_atomic(root_path, manifest)
        return manifest, [], {}, False
    records, payloads = [], {}
    content = _shard_tree(
        copy.deepcopy(manifest),
        "",
        bundle=bundle,
        day=day,
        revision=revision,
        shard_limit=shard_limit,
        records=records,
        payloads=payloads,
    )
    root = {
        "format": FORMAT,
        "manifest": content,
        "summary": manifest_summary(manifest),
        "shards": records,
    }
    root_bytes = _json_bytes(root) + b"\n"
    if len(root_bytes) > root_limit:
        raise ValueError("sharded manifest root exceeds configured limit; fail closed")
    write_json_atomic(root_path, root)
    if root_path.stat().st_size > root_limit:
        raise ValueError("sharded manifest root exceeds configured limit; fail closed")
    return root, records, payloads, True


def _expand(value, payloads):
    if isinstance(value, dict) and set(value) == {MARKER}:
        marker = value[MARKER]
        path, kind, count = marker["path"], marker["kind"], marker["count"]
        rows = sorted(
            (row for row in payloads.values() if row.get("path") == path),
            key=lambda row: row["start"],
        )
        if kind == "array":
            result = []
            for row in rows:
                if row.get("kind") != kind or row.get("start") != len(result):
                    raise ValueError("manifest shard sequence mismatch")
                result.extend(_expand(item, payloads) for item in row["entries"])
        elif kind == "object":
            result = {}
            for row in rows:
                if row.get("kind") != kind or row.get("start") != len(result):
                    raise ValueError("manifest shard sequence mismatch")
                for key, item in row["entries"]:
                    if key in result:
                        raise ValueError("duplicate manifest object key")
                    result[key] = _expand(item, payloads)
        else:
            raise ValueError("unknown manifest shard kind")
        if len(result) != count:
            raise ValueError("manifest shard count mismatch")
        return result
    if isinstance(value, dict):
        return {key: _expand(child, payloads) for key, child in value.items()}
    if isinstance(value, list):
        return [_expand(child, payloads) for child in value]
    return value


def _markers(value, found):
    if isinstance(value, dict):
        if set(value) == {MARKER}:
            found.add(value[MARKER]["path"])
            return
        if MARKER in value:
            raise ValueError("manifest uses reserved sharding marker key")
        for child in value.values():
            _markers(child, found)
    elif isinstance(value, list):
        for child in value:
            _markers(child, found)


def _validate_records(root):
    if root.get("format") != FORMAT or not isinstance(root.get("shards"), list):
        raise ValueError("unsupported sharded manifest format")
    names, ordinals = set(), set()
    for record in root["shards"]:
        name = record.get("name")
        path = Path(record.get("path", ""))
        if (
            not isinstance(name, str)
            or name in names
            or path.is_absolute()
            or ".." in path.parts
            or path.name != name
            or record.get("dataset") != "manifest-shard"
            or record.get("size", 0) <= 0
            or not re.fullmatch(r"[0-9a-f]{64}", record.get("sha256", ""))
        ):
            raise ValueError("invalid manifest shard descriptor")
        ordinal = record.get("ordinal")
        if not isinstance(ordinal, int) or ordinal in ordinals:
            raise ValueError("invalid manifest shard ordinal")
        names.add(name)
        ordinals.add(ordinal)
    if sorted(ordinals) != list(range(1, len(ordinals) + 1)):
        raise ValueError("manifest shard ordinals are not contiguous")


def materialize_manifest(root, payloads):
    """Expand a v2 root from a name-to-shard mapping; v1 passes through."""
    if root.get("format") != FORMAT:
        return root
    _validate_records(root)
    if set(payloads) != {row["name"] for row in root["shards"]}:
        raise ValueError("manifest shard set mismatch")
    for row in payloads.values():
        if (
            row.get("format") != FORMAT
            or not isinstance(row.get("path"), str)
            or row.get("kind") not in {"array", "object"}
            or not isinstance(row.get("start"), int)
            or row["start"] < 0
            or not isinstance(row.get("entries"), list)
        ):
            raise ValueError("invalid manifest shard payload")
    markers = set()
    _markers(root["manifest"], markers)
    for payload in payloads.values():
        _markers(payload.get("entries"), markers)
    described = {row["section_path"] for row in root["shards"]}
    if markers != described:
        raise ValueError("manifest root and shard path sets differ")
    return _expand(root["manifest"], payloads)


def read_manifest_file(root_path):
    """Read a local legacy manifest or verify and expand its v2 shard set."""
    return read_manifest_file_parts(root_path)[0]


def read_manifest_file_parts(root_path):
    """Return a verified logical manifest and the exact local shard payloads."""
    root_path = Path(root_path)
    if root_path.stat().st_size > ROOT_LIMIT:
        raise ValueError("manifest root exceeds the per-asset limit")
    root = json.loads(root_path.read_text(encoding="utf-8"))
    if root.get("format") != FORMAT:
        return root, {}
    _validate_records(root)
    payloads = {}
    for record in root["shards"]:
        path = (root_path.parent / record["path"]).resolve()
        path.relative_to(root_path.parent.resolve())
        if path.stat().st_size > ROOT_LIMIT:
            raise ValueError("manifest shard exceeds the per-asset limit")
        data = path.read_bytes()
        if len(data) != record["size"] or hashlib.sha256(data).hexdigest() != record["sha256"]:
            raise ValueError(f"manifest shard verification failed: {record['name']}")
        payloads[record["name"]] = json.loads(data)
    return materialize_manifest(root, payloads), payloads


def read_ledger_manifest(db, day, revision, encoded=None, *, payload_loader=None):
    """Read a cumulative manifest, fetching missing published shards if needed."""
    if encoded is None:
        row = db.execute(
            "SELECT manifest_json FROM revisions WHERE day=? AND revision=?",
            (str(day), revision),
        ).fetchone()
        encoded = row[0]
    root = encoded if isinstance(encoded, dict) else decode_ledger_json(encoded)
    if root.get("format") != FORMAT:
        return root
    payloads = {
        row["name"]: decode_ledger_json(row["payload_json"])
        for row in db.execute(
            "SELECT name,payload_json FROM manifest_shards WHERE day=? AND revision=?",
            (str(day), revision),
        )
    }
    records = {row["name"]: row for row in root.get("shards", [])}
    if not set(payloads).issubset(records):
        raise ValueError("manifest shard ledger has unreferenced rows")
    missing = set(records) - set(payloads)
    if missing and payload_loader is None:
        raise ValueError("manifest shard ledger set incomplete")
    for name in sorted(missing):
        payloads[name] = payload_loader(records[name])
    for name, payload in payloads.items():
        data = _asset_bytes(payload)
        record = records[name]
        if len(data) != record["size"] or hashlib.sha256(data).hexdigest() != record["sha256"]:
            raise ValueError(f"manifest shard ledger verification failed: {name}")
    return materialize_manifest(root, payloads)


def ledger_shards(db, day, revision):
    """Return decoded shard payloads for an atomic sealing transaction."""
    return {
        row["name"]: decode_ledger_json(row["payload_json"])
        for row in db.execute(
            "SELECT name,payload_json FROM manifest_shards WHERE day=? AND revision=?",
            (str(day), revision),
        )
    }

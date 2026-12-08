"""GitHub releases: sealed bytes first; a verified public body commits them."""

import hashlib
import json
import os
import re
import selectors
import shutil
import subprocess
import tempfile
import time
from datetime import date, datetime
from pathlib import Path
from urllib.parse import quote

from .archive import bundle_path, verify_journal
from .config import Config, remaining_seconds
from .manifest import FORMAT as SHARDED_MANIFEST_FORMAT
from .manifest import manifest_summary, read_ledger_manifest
from .storage import decode_ledger_json, encode_ledger_json, publication_db

POINTER = re.compile(
    r"^Active revision: ([1-9][0-9]*), (manifest-rev[0-9]+\.json), sha256 ([0-9a-f]{64})$",
    re.MULTILINE,
)
_STREAM_RETRIES = 2
_ERROR_TAIL_BYTES = 4096
_SAFE_ERROR_CHARS = 400


class AssetStreamError(RuntimeError):
    """A bounded, sanitized remote-asset stream failure."""

    def __init__(self, asset_id, name, returncode, stderr):
        text = _sanitize_stderr(stderr)
        retryable = _retryable_stream_error(returncode, text)
        super().__init__(
            f"GitHub asset stream failed: id={asset_id} name={_safe_asset_name(name)} "
            f"exit={returncode} retryable={str(retryable).lower()} stderr={text!r}"
        )
        self.retryable = retryable


def _safe_asset_name(value):
    text = str(value or "unknown")
    return "".join(c for c in text if c.isprintable() and c not in "\r\n")[:120]


def _sanitize_stderr(value):
    text = value.decode("utf-8", errors="replace") if isinstance(value, bytes) else str(value)
    text = "".join(c for c in text if c.isprintable() or c in "\t")
    text = re.sub(r"(?i)\b(?:gh[pousr]_[A-Za-z0-9_]{16,}|github_pat_[A-Za-z0-9_]{16,})\b", "[REDACTED]", text)
    text = re.sub(r"(?i)(authorization\s*[:=]\s*(?:bearer\s+)?)[^\s,;]+", r"\1[REDACTED]", text)
    text = re.sub(r"(?i)(https?://[^\s?]+)\?[^\s]+", r"\1?[REDACTED]", text)
    text = re.sub(r"(?i)(token|secret|password)(\s*[:=]\s*)[^\s,;]+", r"\1\2[REDACTED]", text)
    return text[-_SAFE_ERROR_CHARS:]


def _retryable_stream_error(returncode, stderr):
    if returncode == 0 or re.search(r"(?i)HTTP\s+(401|403|404)\b", stderr):
        return False
    return bool(
        re.search(
            r"(?i)(?:HTTP\s+(?:429|500|502|503|504)\b|rate.?limit|temporar(?:y|ily)|"
            r"timed?\s*out|connection\s+(?:reset|refused)|network is unreachable|"
            r"TLS handshake|unexpected EOF|bad gateway|service unavailable)",
            stderr,
        )
    )


def _pointer(release):
    matches = list(POINTER.finditer(release.get("body") or ""))
    match = matches[0] if len(matches) == 1 else None
    if match and match[2] == f"manifest-rev{int(match[1]):02d}.json":
        return int(match[1]), match[2], match[3]
    return None


def _fds():
    value = os.environ.get("GRVT_PUBLICATION_LOCK_FD")
    return (int(value),) if value is not None else ()


class GitHub:
    """Host-side gh owns authentication. No token is read or sent by this code."""

    def __init__(self, config: Config, *, deadline=None):
        self.config, self.deadline = config, deadline
        if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", config.repo):
            raise ValueError("invalid GitHub repository")
        self.base = f"repos/{config.repo}"

    def _run(self, args, *, payload=None, absent=False, json_output=True, maximum=None):
        with tempfile.TemporaryDirectory(prefix="grvt-gh-") as temp:
            command = ["gh", *args]
            if payload is not None:
                path = os.path.join(temp, "request.json")
                with open(path, "w") as stream:
                    json.dump(payload, stream)
                command += ["--input", path]
            result = subprocess.run(
                command,
                capture_output=True,
                timeout=remaining_seconds(
                    self.deadline,
                    self.config.request_timeout_seconds if maximum is None else maximum,
                ),
                pass_fds=_fds(),
                check=False,
            )
        if result.returncode:
            message = result.stderr.decode(errors="replace")
            if absent and "(HTTP 404)" in message:
                return None
            raise RuntimeError(
                f"GitHub command failed ({result.returncode}): {message[:500]}"
            )
        if not json_output:
            return result.stdout
        if not result.stdout.strip():
            return None
        if "--paginate" in args:
            # gh 2.46 has --paginate but no --slurp: stdout is consecutive
            # complete JSON arrays, not one JSON document or JSON lines.
            decoder = json.JSONDecoder()
            remaining = result.stdout.decode().lstrip()
            pages = []
            while remaining:
                page, end = decoder.raw_decode(remaining)
                if not isinstance(page, list):
                    raise TypeError("expected a JSON array from paginated REST list")
                pages.append(page)
                remaining = remaining[end:].lstrip()
            return pages
        return json.loads(result.stdout)

    def release(self, day):
        release = self._run(
            ["api", f"{self.base}/releases/tags/data-{day}"], absent=True
        )
        if release is None:
            # A draft does not create its Git tag until publication. GitHub's
            # by-tag endpoint can therefore return 404 for an existing draft.
            pages = self._run(
                ["api", f"{self.base}/releases?per_page=100", "--paginate"]
            )
            matches = [
                row
                for page in pages
                for row in page
                if row["tag_name"] == f"data-{day}"
            ]
            if len(matches) > 1:
                raise ValueError("multiple releases for date; fail closed")
            release = matches[0] if matches else None
        if release is not None:
            pages = self._run(
                [
                    "api",
                    f"{self.base}/releases/{release['id']}/assets?per_page=100",
                    "--paginate",
                ]
            )
            release["assets"] = [asset for page in pages for asset in page]
        return release

    def create(self, day):
        return self._run(
            ["api", "--method", "POST", f"{self.base}/releases"],
            payload={
                "tag_name": f"data-{day}",
                "name": f"GRVT data {day}",
                "draft": True,
            },
        )

    def upload(self, release, path, *, clobber=False):
        # `gh release upload` performs a GraphQL release-by-tag lookup for
        # every asset. That lookup can exhaust GraphQL quota on sharded
        # manifests. Use the REST upload endpoint directly through `gh api`,
        # which retains gh's authentication without invoking GraphQL.
        path = Path(path)
        if clobber:
            existing = next(
                (
                    asset
                    for asset in release.get("assets", [])
                    if asset.get("name") == path.name
                ),
                None,
            )
            if existing is not None:
                # This is called only after publish_revision has proved that
                # the asset is an unprotected starter on an unpublished draft.
                self.delete(existing)
        url = (
            f"https://uploads.github.com/{self.base}/releases/"
            f"{release['id']}/assets?name={quote(path.name, safe='')}"
        )
        args = [
            "api",
            "--method",
            "POST",
            url,
            "--input",
            str(path),
            "--header",
            "Content-Type: application/octet-stream",
        ]
        try:
            attempt = 0
            rate_limit_delays = (60.0, 120.0, 300.0, 600.0, 900.0)
            while True:
                try:
                    return self._run(
                        args,
                        json_output=True,
                        maximum=self.config.per_date_deadline_seconds,
                    )
                except RuntimeError as error:
                    message = str(error).lower()
                    if "rate limit" in message or "secondary rate" in message:
                        if attempt >= len(rate_limit_delays):
                            raise
                        delay = rate_limit_delays[attempt]
                        remaining_seconds(self.deadline, delay)
                        time.sleep(delay)
                        attempt += 1
                        continue
                    raise
        except RuntimeError:
            # GitHub can finish creating an asset but return an ambiguous upload
            # error (for example, a retry gets HTTP 422 because that name now
            # exists). Treat it as success only after observing an uploaded
            # asset with the exact local bytes. A `starter` asset is incomplete
            # and remains an error for the caller to repair safely.
            tag = release["tag_name"]
            if not tag.startswith("data-"):
                raise
            try:
                observed = self.release(tag.removeprefix("data-"))
                remote = next(
                    (
                        asset
                        for asset in observed["assets"]
                        if asset["name"] == Path(path).name
                    ),
                    None,
                ) if observed else None
                if (
                    remote is not None
                    and remote.get("state") == "uploaded"
                    and remote["size"] == Path(path).stat().st_size
                ):
                    digest = hashlib.sha256()
                    with Path(path).open("rb") as stream:
                        for block in iter(lambda: stream.read(1024**2), b""):
                            digest.update(block)
                    if self.hash(remote) == digest.hexdigest():
                        return remote
            except RuntimeError:
                pass
            raise

    def delete(self, asset):
        self._run(
            ["api", "--method", "DELETE", f"{self.base}/releases/assets/{asset['id']}"]
        )

    def patch(self, release, *, body=None, draft=None):
        # Preserve a draft's requested tag even before that Git ref exists.
        # Omitting it on PATCH can replace it with GitHub's untagged-* identity.
        payload = {"tag_name": release["tag_name"]}
        if body is not None:
            payload["body"] = body
        if draft is not None:
            payload["draft"] = draft
        return self._run(
            ["api", "--method", "PATCH", f"{self.base}/releases/{release['id']}"],
            payload=payload,
        )

    def hash(self, asset):
        digest = asset.get("digest")
        if isinstance(digest, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            return digest[7:]
        # Stream binary stdout directly into the digest. No second local copy,
        # no line buffering, no blocking read that hides a trickle overrun.
        command = [
            "gh",
            "api",
            f"{self.base}/releases/assets/{asset['id']}",
            "-H",
            "Accept: application/octet-stream",
        ]
        # A finite command budget also applies when no worker deadline exists.
        end = time.monotonic() + remaining_seconds(
            self.deadline, self.config.per_date_deadline_seconds
        )
        for attempt in range(_STREAM_RETRIES + 1):
            with tempfile.TemporaryFile() as errors:
                process = subprocess.Popen(
                    command, stdout=subprocess.PIPE, stderr=errors, pass_fds=_fds()
                )
                digest = hashlib.sha256()
                selector = selectors.DefaultSelector()
                selector.register(process.stdout, selectors.EVENT_READ)
                try:
                    while selector.get_map():
                        remaining_seconds(self.deadline)
                        budget = end - time.monotonic()
                        if budget <= 0:
                            raise TimeoutError("remote hash command exceeded budget")
                        for key, _ in selector.select(min(0.1, budget)):
                            chunk = os.read(key.fd, 1024**2)
                            if chunk:
                                digest.update(chunk)
                            else:
                                selector.unregister(key.fileobj)
                    process.wait(
                        timeout=remaining_seconds(
                            self.deadline, max(0.001, end - time.monotonic())
                        )
                    )
                    if process.returncode:
                        errors.seek(0, os.SEEK_END)
                        length = errors.tell()
                        errors.seek(max(0, length - _ERROR_TAIL_BYTES))
                        failure = AssetStreamError(
                            asset.get("id"),
                            asset.get("name"),
                            process.returncode,
                            errors.read(_ERROR_TAIL_BYTES),
                        )
                        if not failure.retryable or attempt >= _STREAM_RETRIES:
                            raise failure
                    else:
                        return digest.hexdigest()
                finally:
                    selector.close()
                    process.stdout.close()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
            delay = min(0.5 * (2**attempt), 2.0)
            remaining_seconds(self.deadline, min(delay, max(0.001, end - time.monotonic())))
            time.sleep(min(delay, max(0.0, end - time.monotonic())))
        raise RuntimeError("unreachable asset stream retry state")

    def _manifest_loader(self, day):
        release = None
        assets = None

        def load_json_asset(record):
            nonlocal release, assets
            if assets is None:
                release = self.release(day)
                if release is None:
                    raise ValueError(f"missing GitHub release for manifest {day}")
                assets = {asset["name"]: asset for asset in release["assets"]}
            remote = assets.get(record["name"])
            if (
                remote is None
                or remote.get("state") != "uploaded"
                or remote.get("size") != record["size"]
            ):
                raise ValueError(
                    f"published manifest asset missing or changed: {record['name']}"
                )
            if not 0 < record["size"] <= 1024**3:
                raise ValueError(f"invalid published manifest asset size: {record['name']}")
            payload = self._run(
                [
                    "api",
                    f"{self.base}/releases/assets/{remote['id']}",
                    "-H",
                    "Accept: application/octet-stream",
                ],
                json_output=False,
                maximum=self.config.per_date_deadline_seconds,
            )
            if len(payload) != record["size"]:
                raise ValueError(
                    f"published manifest asset size mismatch: {record['name']}"
                )
            if hashlib.sha256(payload).hexdigest() != record["sha256"]:
                raise ValueError(
                    f"published manifest asset hash mismatch: {record['name']}"
                )
            value = json.loads(payload)
            if not isinstance(value, dict):
                # Integrity failure of remote data, handled with the other
                # manifest checks as ValueError (fail closed).
                raise ValueError(  # noqa: TRY004
                    f"published manifest asset is not an object: {record['name']}"
                )
            return value

        return load_json_asset

    def ledger_root(self, db, day, row):
        if row["manifest_json"]:
            return decode_ledger_json(row["manifest_json"])
        load_json_asset = self._manifest_loader(day)
        return load_json_asset(_manifest_asset(db, row))

    def ledger_manifest(self, db, day, row, root=None):
        root = root if root is not None else self.ledger_root(db, day, row)
        load_json_asset = self._manifest_loader(day)
        return read_ledger_manifest(
            db,
            day,
            row["revision"],
            root,
            payload_loader=load_json_asset,
        )


def _revision_assets(db, row):
    if row["journal_json"]:
        return decode_ledger_json(row["journal_json"])["assets"]
    return [
        decode_ledger_json(part[0])
        for part in db.execute(
            "SELECT record_json FROM parts WHERE day=? AND revision=? ORDER BY name",
            (row["day"], row["revision"]),
        )
    ]


def _manifest_asset(db, row):
    return next(
        a for a in _revision_assets(db, row) if a["dataset"] == "manifest"
    )


# Per-instrument pagination bookkeeping that is never needed once a revision
# is committed and can be large (one entry per page).
_PRUNABLE_INSTRUMENT_FIELDS = frozenset({"seen_cursors", "page_fingerprints"})


def _pruned_request(request):
    """Keep request fields used by scheduling and tick reuse after pruning.

    ``run_date`` reuses a committed complete trade report when re-sealing a
    day (e.g. a later snapshot of yesterday), and sealing re-validates its
    window identity and query provenance, so those fields must survive.
    """
    report = request.get("trade_report") or {}
    compacted = {
        "end_ns": request.get("end_ns"),
        "trade_report": {
            **{k: v for k, v in report.items() if k != "instruments"},
            "complete": report.get("complete", False),
            "instruments": {
                name: {
                    k: v
                    for k, v in record.items()
                    if k not in _PRUNABLE_INSTRUMENT_FIELDS
                }
                for name, record in (report.get("instruments") or {}).items()
            },
        },
    }
    if "recovery_journals" in request:
        compacted["recovery_journals"] = request["recovery_journals"]
    return compacted


def _manifest_shards(stored_manifest):
    if stored_manifest.get("format") == SHARDED_MANIFEST_FORMAT:
        return stored_manifest.get("shards", [])
    return []


def _expected(manifest, manifest_asset, manifest_shards=()):
    assets = [
        *manifest["depth"]["assets"],
        *manifest["trades"]["assets"],
        *manifest.get("ohlcv", {}).get("assets", []),
        *manifest.get("market", {}).get("assets", []),
        *manifest_shards,
        manifest_asset,
    ]
    result = {}
    for asset in assets:
        if (
            asset["name"] in result
            and result[asset["name"]]["sha256"] != asset["sha256"]
        ):
            raise ValueError("cumulative manifest asset identity collision")
        result[asset["name"]] = asset
    return result


def _matches(release, revision, asset):
    return (
        release is not None
        and not release["draft"]
        and _pointer(release) == (revision, asset["name"], asset["sha256"])
    )


def _commit(db, day, revision):
    with db:
        if db.execute(
            "SELECT count(*) FROM parts WHERE day=? AND revision=? AND verified=0",
            (str(day), revision),
        ).fetchone()[0]:
            raise ValueError("cannot commit unverified parts")
        db.execute(
            "UPDATE revisions SET status='committed',remote_verified=1 WHERE day=? AND revision=?",
            (str(day), revision),
        )


def publish_revision(
    config: Config, day: date, revision: int, *, deadline=None, github=None
) -> dict:
    github = github or GitHub(config, deadline=deadline)
    db = publication_db(config)
    try:
        row = db.execute(
            "SELECT * FROM revisions WHERE day=? AND revision=?", (str(day), revision)
        ).fetchone()
        if row is None or row["status"] == "sealing":
            raise ValueError("publication requires a sealed revision")
        manifest = github.ledger_root(db, day, row)
        logical_manifest = github.ledger_manifest(db, day, row, manifest)
        asset = _manifest_asset(db, row)
        shards = _manifest_shards(manifest)
        expected = _expected(logical_manifest, asset, shards)
        own = {a["name"]: a for a in _revision_assets(db, row)}
        journal = {"day": str(day), "revision": revision, "assets": list(own.values())}
        release = github.release(day)
        pointer = _pointer(release) if release else None
        protected = {
            previous[0]
            for previous in db.execute(
                "SELECT p.name FROM parts p JOIN revisions r USING(day,revision) "
                "WHERE p.day=? AND (r.status='committed' OR r.commit_attempted=1)",
                (str(day),),
            )
        }
        if release and not release["draft"]:
            if pointer is None:
                raise ValueError(
                    "public release has unknown body; cannot establish asset ownership"
                )
            if pointer[0] > revision:
                later = db.execute(
                    "SELECT * FROM revisions WHERE day=? AND revision=? AND status='committed'",
                    (str(day), pointer[0]),
                ).fetchone()
                if (
                    row["status"] == "committed"
                    and later
                    and _matches(release, pointer[0], _manifest_asset(db, later))
                ):
                    return {
                        "day": str(day),
                        "revision": revision,
                        "status": "committed",
                        "active_revision": pointer[0],
                    }
                raise ValueError("refusing to roll back public manifest pointer")
            current = db.execute(
                "SELECT * FROM revisions WHERE day=? AND revision=?",
                (str(day), pointer[0]),
            ).fetchone()
            if (
                current is None
                or not _matches(release, pointer[0], _manifest_asset(db, current))
            ):
                raise ValueError("unknown public manifest pointer; fail closed")
            current_root = github.ledger_root(db, day, current)
            protected.update(
                _expected(
                    github.ledger_manifest(db, day, current, current_root),
                    _manifest_asset(db, current),
                    _manifest_shards(current_root),
                )
            )
        already_public = _matches(release, revision, asset)
        if not already_public and row["status"] == "committed":
            raise ValueError("committed revision lost its public body pointer")
        if not already_public:
            verify_journal(bundle_path(config, day, revision), journal, deadline)
        assets = {a["name"]: a for a in release["assets"]} if release else {}
        if not 1 <= config.release_asset_cap <= 1000:
            raise ValueError("release_asset_cap must be 1..1000")
        if len(assets) + len(set(expected) - set(assets)) > config.release_asset_cap:
            raise ValueError("GitHub release asset cap exceeded; no bytes pruned")
        if release is None:
            release = github.create(day)
        for name, record in expected.items():
            remaining_seconds(deadline)
            remote = assets.get(name)
            if remote is not None and remote.get("state") == "starter":
                if (
                    row["status"] == "committed"
                    or already_public
                    or name in protected
                    or name not in own
                ):
                    raise ValueError(
                        f"incomplete immutable release asset: {name}"
                    )
                if not release["draft"]:
                    observed = github.release(day)
                    if observed is None or observed["draft"] or _pointer(observed) != pointer:
                        raise ValueError(
                            "public pointer changed before draft asset repair"
                        )
                # A prior interrupted upload can leave a named but unreadable
                # `starter` asset. Replace it only when the public pointer does
                # not reference it and this revision owns the uncommitted name.
                github.upload(
                    release,
                    bundle_path(config, day, revision) / record["path"],
                    clobber=True,
                )
                release = github.release(day)
                assets = {a["name"]: a for a in release["assets"]}
                remote = assets.get(name)
                if remote is None or remote.get("state") != "uploaded":
                    raise ValueError(f"draft asset repair did not complete: {name}")
            if remote is None:
                if already_public or name in protected or name not in own:
                    raise ValueError(f"referenced asset missing: {name}")
                github.upload(
                    release, bundle_path(config, day, revision) / record["path"]
                )
                release = github.release(day)
                assets = {a["name"]: a for a in release["assets"]}
                remote = assets.get(name)
                if remote is None:
                    raise ValueError(f"upload did not create asset: {name}")
            valid = (
                remote["size"] == record["size"]
                and github.hash(remote) == record["sha256"]
            )
            if not valid:
                if (
                    already_public
                    or row["status"] == "committed"
                    or name in protected
                    or name not in own
                ):
                    raise ValueError(
                        f"immutable referenced asset hash mismatch: {name}"
                    )
                # Re-observe the pointer BEFORE deleting an orphan. A successful
                # remote commit followed by process death must never enter here.
                observed = github.release(day)
                if not observed["draft"] and _pointer(observed) != pointer:
                    raise ValueError(
                        "public pointer changed during upload; refusing orphan repair"
                    )
                github.delete(remote)
                github.upload(
                    release, bundle_path(config, day, revision) / record["path"]
                )
                release = github.release(day)
                assets = {a["name"]: a for a in release["assets"]}
                remote = assets[name]
                if (
                    remote["size"] != record["size"]
                    or github.hash(remote) != record["sha256"]
                ):
                    raise ValueError(f"reuploaded asset hash mismatch: {name}")
            if name in own:
                with db:
                    db.execute(
                        "UPDATE parts SET remote_id=?,verified=1 WHERE day=? AND revision=? AND name=?",
                        (remote["id"], str(day), revision, name),
                    )
        if not already_public:
            # Recheck sealed bytes immediately before changing the public pointer.
            verify_journal(bundle_path(config, day, revision), journal, deadline)
            body = (
                f"Active revision: {revision}, {asset['name']}, sha256 {asset['sha256']}\n"
                f"Ticks: {'full day' if logical_manifest['trades']['full_day_complete'] else 'incomplete/provisional'}; "
                f"depth: {logical_manifest['depth']['status']} (received_ns; trades use exchange time)."
            )
            if "ohlcv" in logical_manifest:
                body += f"\nOHLCV: {logical_manifest['ohlcv']['status']}; historical snapshot at {logical_manifest['ohlcv']['latest_snapshot']['snapshot_at_ns']} ns; see interval coverage."
            if "market" in logical_manifest:
                for name, coverage in logical_manifest["market"]["latest_snapshot"][
                    "datasets"
                ].items():
                    body += f"\n{name}: {'complete returned pagination/snapshot' if coverage['complete'] else 'partial; scheduled continuation'}; see market coverage."
            current_release = github.release(day)
            if current_release is None or (
                not current_release["draft"] and _pointer(current_release) != pointer
            ):
                raise ValueError("public pointer changed before commit")
            # A killed/ambiguous remote transition may have become public even
            # if a subsequent outside edit reverts its pointer. Record conservative
            # reference history BEFORE the transition, so retries cannot erase it.
            if not current_release["draft"]:
                with db:
                    db.execute(
                        "UPDATE revisions SET commit_attempted=1 WHERE day=? AND revision=?",
                        (str(day), revision),
                    )
            github.patch(current_release, body=body)
            if current_release["draft"]:
                with db:
                    db.execute(
                        "UPDATE revisions SET commit_attempted=1 WHERE day=? AND revision=?",
                        (str(day), revision),
                    )
                github.patch(current_release, draft=False)
        observed = github.release(day)
        if not _matches(observed, revision, asset):
            raise ValueError("public manifest body pointer not confirmed")
        _commit(db, day, revision)
        return {
            "day": str(day),
            "revision": revision,
            "status": "committed",
            "asset_count": len(observed["assets"]),
            "url": observed.get("html_url"),
        }
    finally:
        db.close()


def _remove_uploaded_snapshot_caches(config, request, removed):
    """Remove upload-backed page envelopes and now-disabled market copies."""
    root = config.data_dir.resolve()

    def remove(entry, *, page_only=False):
        relative = Path(entry["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("unsafe uploaded snapshot path during pruning")
        path = (config.data_dir / relative).resolve()
        path.relative_to(root)
        if not path.is_file():
            return
        if page_only and not (path.name.startswith("page-") and path.suffix == ".json"):
            return
        path.unlink()
        removed.append(path)

    ohlcv = request.get("ohlcv_report") or {}
    for entry in ohlcv.get("files", []):
        relative = Path(entry["path"])
        if relative.parts[:3] == ("state", "ohlcv", "queries"):
            remove(entry, page_only=True)

    market = request.get("market_report") or {}
    for entry in market.get("files", []):
        group = entry.get("dataset")
        if group not in {"funding", "ticker", "metadata", "ohlcv_extra"}:
            raise ValueError("unknown market dataset during pruning")
        relative = Path(entry["path"])
        if group not in config.datasets:
            # These exact source files are frozen into a remotely verified
            # revision, and their datasets are no longer collected locally.
            remove(entry)
        elif relative.parts[:3] == ("state", "market", "pages"):
            remove(entry, page_only=True)


def prune_verified(
    config: Config, now: datetime, *, deadline=None, github=None
) -> list:
    """Delete exact inputs of proven commits, preserving all small state files.

    `now` is accepted for CLI compatibility; no age-based policy exists. Previous
    revisions keep their historical public-commit proof as the pointer advances.
    Remote hashes were verified at commit; recheck public pointer before cleanup.
    """
    github = github or GitHub(config, deadline=deadline)
    db = publication_db(config)
    removed = []
    try:
        rows = list(
            db.execute(
                "SELECT * FROM revisions WHERE status='committed' AND remote_verified=1 AND pruned=0 ORDER BY day,revision"
            )
        )
        protected_trade_directories = set()
        for unfinished in db.execute(
            "SELECT request_json FROM revisions WHERE status!='committed'"
        ):
            request = decode_ledger_json(unfinished[0])
            protected_trade_directories.update(
                Path(s["path"]).resolve().parent
                for s in request["trade_report"]["instruments"].values()
                if s.get("path")
            )
        validated = set()
        for row in rows:
            remaining_seconds(deadline)
            day, revision = date.fromisoformat(row["day"]), row["revision"]
            if day not in validated:
                latest = db.execute(
                    "SELECT * FROM revisions WHERE day=? AND status='committed' ORDER BY revision DESC LIMIT 1",
                    (str(day),),
                ).fetchone()
                if not _matches(
                    github.release(day), latest["revision"], _manifest_asset(db, latest)
                ):
                    raise ValueError("prune requires verified public manifest pointer")
                validated.add(day)
            if db.execute(
                "SELECT 1 FROM parts WHERE day=? AND revision=? AND verified=0",
                (str(day), revision),
            ).fetchone():
                continue
            manifest = github.ledger_manifest(db, day, row)
            identities = {
                r[0]
                for r in db.execute(
                    "SELECT identity FROM segments WHERE day=? AND revision=?",
                    (str(day), revision),
                )
            }
            for identity in manifest["inputs"]["segments"]:
                path = config.data_dir / identity
                if identity not in identities or path.suffix != ".frames":
                    raise ValueError("prune segment identity not reserved by revision")
                path.resolve().relative_to(
                    (config.data_dir / "raw" / "depth" / str(day)).resolve()
                )
                if path.exists():
                    path.unlink()
                    removed.append(path)
            for identity in manifest["inputs"]["trades"]:
                path = config.data_dir / identity
                path.resolve().relative_to(
                    (config.data_dir / "trades" / str(day)).resolve()
                )
                if any(
                    directory == path.resolve().parent
                    or directory in path.resolve().parents
                    for directory in protected_trade_directories
                ):
                    continue
                # Canonical Parquet is the durable local target, alongside the
                # release. Page envelopes are transient after verified commit.
                if path.name == "trades.parquet":
                    continue
                if path.exists():
                    path.unlink()
                    removed.append(path)
            request = decode_ledger_json(row["request_json"])
            _remove_uploaded_snapshot_caches(config, request, removed)
            request_payload = encode_ledger_json(_pruned_request(request))
            bundle = bundle_path(config, day, revision)
            if bundle.exists():
                shutil.rmtree(bundle)
                removed.append(bundle)
            with db:
                db.execute(
                    "UPDATE revisions SET pruned=1,request_json=?,manifest_json=NULL,"
                    "manifest_summary_json=?,journal_json=NULL "
                    "WHERE day=? AND revision=?",
                    (
                        request_payload,
                        json.dumps(manifest_summary(manifest), sort_keys=True),
                        str(day),
                        revision,
                    ),
                )
                # The verified release now holds the immutable manifest bytes.
                # Keep only the small summary locally; roots and shards can be
                # recovered from the release using the asset records in parts.
                db.execute(
                    "DELETE FROM manifest_shards WHERE day=? AND revision=?",
                    (str(day), revision),
                )
        return removed
    finally:
        db.close()


def prune_if_critical(
    config: Config, now: datetime, *, deadline=None, github=None
) -> list:
    """Publication-lock owner calls this from the frequent local status check."""
    from .storage import disk_status

    if disk_status(config.data_dir, config)["cleanup_requested"]:
        return prune_verified(config, now, deadline=deadline, github=github)
    return []

"""Download SSB reference code lists (KLASS) into Bronze, unchanged and versioned.

Each configured reference (config `references:`) is a small set of JSON files from SSB's
KLASS API. They are fetched on every Bronze run and stored exactly as received:

    bronze/<reference name>/source_version=<sha256>/
        <file key>.json     the API response, byte for byte
        _snapshot.json      URLs, fetch time, hashes and row counts

The version hash covers all files of the reference, so an unchanged code list is
skipped (idempotent) and a changed one becomes a new version next to the old one.
"""

from __future__ import annotations

import hashlib
import json
import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.request import Request, urlopen

from bronze.manifest import write_json
from common.config import layer_path
from common.contracts import RunContext

log = logging.getLogger(__name__)

# file key -> URL setting in the reference config, and the JSON list each file must hold
FILES: dict[str, tuple[str, str]] = {
    "municipality_codes": ("municipality_codes_url", "codes"),
    "municipality_changes": ("municipality_changes_url", "codeChanges"),
    "county_codes": ("county_codes_url", "codes"),
}


def reference_root(name: str, ctx: RunContext) -> Path:
    return Path(layer_path(ctx.config, "bronze")).resolve() / name


def _url(spec: dict[str, Any], setting: str) -> str:
    return spec[setting].format(
        target_date=spec["target_date"], **{"from": spec["from"], "to": spec["to"]}
    )


def _fetch(url: str, timeout: int) -> bytes:
    request = Request(url, headers={"Accept": "application/json"})
    with urlopen(request, timeout=timeout) as response:
        return response.read()


def _check(key: str, content: bytes, list_key: str) -> int:
    """The file must be JSON with a non-empty list under `list_key`. Returns its length."""
    try:
        data = json.loads(content.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Reference file {key!r} is not valid JSON: {exc}") from exc
    rows = data.get(list_key) if isinstance(data, dict) else None
    if not isinstance(rows, list) or not rows:
        raise ValueError(f"Reference file {key!r} has no {list_key!r} entries")
    return len(rows)


def newest_snapshot(name: str, ctx: RunContext) -> Path:
    """The most recently fetched, completed version of a reference."""
    versions = []
    for marker in reference_root(name, ctx).glob("source_version=*/_snapshot.json"):
        snapshot = json.loads(marker.read_text(encoding="utf-8"))
        versions.append((snapshot.get("fetched_at", ""), marker.parent))
    if not versions:
        raise ValueError(f"No Bronze snapshot of reference {name!r}; run the Bronze layer first")
    return max(versions)[1]


def ingest(name: str, spec: dict[str, Any], ctx: RunContext) -> dict[str, Any]:
    """Fetch one reference, store it if it is new, and return a manifest record."""
    timeout = int(spec.get("timeout_seconds", 60))
    fetched_at = datetime.now(timezone.utc).isoformat()
    contents: dict[str, bytes] = {}
    files: dict[str, dict[str, Any]] = {}
    for key, (setting, list_key) in FILES.items():
        url = _url(spec, setting)
        content = _fetch(url, timeout)
        files[key] = {
            "url": url,
            "bytes": len(content),
            "sha256": hashlib.sha256(content).hexdigest(),
            "rows": _check(key, content, list_key),
        }
        contents[key] = content

    # one hash over every file of the reference, in a fixed order
    digest = hashlib.sha256()
    for key in sorted(files):
        digest.update(f"{key}:{files[key]['sha256']}\n".encode())
    sha256 = digest.hexdigest()

    root = reference_root(name, ctx)
    destination = root / f"source_version={sha256}"
    record = {
        "reference": name,
        "source_name": spec.get("source_name", name),
        "sha256": sha256,
        "fetched_at": fetched_at,
        "files": files,
    }
    if (destination / "_snapshot.json").is_file() and not ctx.force:
        log.info("run_id=%s reference=%s status=skipped sha256=%s", ctx.run_id, name, sha256)
        return {**record, "status": "skipped", "output": str(destination)}

    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".staging-", dir=root) as temporary:
        staging = Path(temporary) / "snapshot"
        staging.mkdir()
        for key, content in contents.items():
            (staging / f"{key}.json").write_bytes(content)
        snapshot = {
            **record,
            "status": "ingested",
            "target_date": spec["target_date"],
            "ingestion_run_id": ctx.run_id,
            "output": str(destination),
        }
        write_json(staging / "_snapshot.json", snapshot)
        if destination.exists():  # --force on an unchanged version: replace it
            shutil.rmtree(destination)
        staging.rename(destination)
    log.info("run_id=%s reference=%s status=ingested sha256=%s", ctx.run_id, name, sha256)
    return snapshot


def ingest_all(ctx: RunContext) -> list[dict[str, Any]]:
    return [ingest(name, spec, ctx) for name, spec in (ctx.config.get("references") or {}).items()]

"""Input verification and the landing zone (an immutable, checksummed archive of deliveries).

A *delivery* is the set of five Olist files received together. It is identified by the
sha256 of its files, archived once under `data/landing/<utc-ts>_<id12>/` with a manifest, and
never modified afterwards. An append-only ledger (`runs.jsonl`) records every run outcome so
the database can be rebuilt from landing alone (`replay`, R18).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from olist_pipeline.errors import BlockingError
from olist_pipeline.logs import get_logger
from olist_pipeline.sources import ENTITIES, EntitySpec

log = get_logger("landing")

MANIFEST = "manifest.json"
LEDGER = "runs.jsonl"


@dataclass(frozen=True)
class Delivery:
    delivery_id: str
    path: Path  # archived folder in landing
    files: dict[str, str]  # file name -> sha256
    is_new: bool  # False when this exact delivery was already archived


@dataclass
class VerifiedInput:
    source_dir: Path
    frames: dict[str, pl.DataFrame] = field(default_factory=dict)  # entity -> all-string frame


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_source(path: Path, spec: EntitySpec) -> pl.DataFrame:
    """Read a CSV with every column as text: no type inference, so no float ever appears."""
    try:
        frame = pl.read_csv(path, infer_schema=False, encoding="utf8")
    except Exception as exc:  # polars raises several error types for unreadable files
        raise BlockingError(
            "readable_file", f"{path.name}: cannot be read as UTF-8 CSV ({exc})", spec.name
        ) from exc
    duplicated = sorted({re.sub(r"_duplicated_\d+$", "", c) for c in frame.columns
                         if re.search(r"_duplicated_\d+$", c)})  # fmt: skip
    if duplicated:  # polars renames a repeated header; silently taking one of them is unsafe
        raise BlockingError(
            "required_columns",
            f"{path.name}: duplicated column name(s) in the header ({', '.join(duplicated)})",
            spec.name,
        )
    missing = [c for c in spec.columns if c not in frame.columns]
    if missing:
        raise BlockingError(
            "required_columns",
            f"{path.name}: missing required column(s) {', '.join(missing)}",
            spec.name,
        )
    if frame.height == 0:
        raise BlockingError("non_empty_file", f"{path.name}: file has no data rows", spec.name)
    # Canonical column order; extra columns are ignored (tolerant to additive source changes).
    return frame.select(spec.columns)


def verify_inputs(source_dir: Path) -> VerifiedInput:
    """File-level blocking checks: all five files present, readable, with required columns."""
    if not source_dir.is_dir():
        raise BlockingError("input_dir_exists", f"input folder not found: {source_dir}")
    missing = [e.file_name for e in ENTITIES if not (source_dir / e.file_name).is_file()]
    if missing:
        raise BlockingError(
            "files_present",
            "missing input file(s): "
            + ", ".join(missing)
            + f" (expected in {source_dir}; see README 'Getting the data')",
        )
    verified = VerifiedInput(source_dir=source_dir)
    for spec in ENTITIES:
        verified.frames[spec.name] = read_source(source_dir / spec.file_name, spec)
    return verified


def delivery_id_for(files: dict[str, str]) -> str:
    joined = "\n".join(f"{name}:{digest}" for name, digest in sorted(files.items()))
    return hashlib.sha256(joined.encode()).hexdigest()


def find_delivery(landing_dir: Path, delivery_id: str) -> Path | None:
    if not landing_dir.is_dir():
        return None
    for manifest in sorted(landing_dir.glob(f"*_{delivery_id[:12]}/{MANIFEST}")):
        if json.loads(manifest.read_text())["delivery_id"] == delivery_id:
            return manifest.parent
    return None


def archive(source_dir: Path, landing_dir: Path) -> Delivery:
    """Copy the five files into landing (once per distinct delivery) with a manifest."""
    files = {e.file_name: sha256_file(source_dir / e.file_name) for e in ENTITIES}
    delivery_id = delivery_id_for(files)
    existing = find_delivery(landing_dir, delivery_id)
    if existing is not None:
        return Delivery(delivery_id, existing, files, is_new=False)

    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    target = landing_dir / f"{stamp}_{delivery_id[:12]}"
    tmp = target.with_name(target.name + ".tmp")
    tmp.mkdir(parents=True)
    for name in files:
        shutil.copy2(source_dir / name, tmp / name)
    manifest = {
        "delivery_id": delivery_id,
        "archived_at": datetime.now(UTC).isoformat(),
        "source_dir": str(source_dir),
        "files": files,
    }
    (tmp / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n")
    tmp.rename(target)  # atomic: a half-copied delivery is never visible in landing
    return Delivery(delivery_id, target, files, is_new=True)


def append_ledger(landing_dir: Path, entry: dict[str, object]) -> None:
    """Append-only record of run outcomes; replay re-applies the accepted ones in order."""
    landing_dir.mkdir(parents=True, exist_ok=True)
    path = landing_dir / LEDGER
    torn = path.is_file() and path.stat().st_size > 0 and not path.read_bytes().endswith(b"\n")
    with path.open("a", encoding="utf-8") as fh:
        if torn:  # a crash mid-write left a partial line: never glue the new entry onto it
            fh.write("\n")
        fh.write(json.dumps(entry, sort_keys=True) + "\n")
        fh.flush()
        os.fsync(fh.fileno())  # durable before the caller moves on


def read_ledger(landing_dir: Path) -> list[dict[str, object]]:
    path = landing_dir / LEDGER
    if not path.is_file():
        return []
    entries = []
    for number, line in enumerate(path.read_text().splitlines(), start=1):
        if not line.strip():
            continue
        try:
            entries.append(json.loads(line))
        except json.JSONDecodeError:  # torn line from a crash mid-write: skip it, loudly
            log.warning("ledger line skipped (not valid JSON)", extra={"line": number})
    return entries

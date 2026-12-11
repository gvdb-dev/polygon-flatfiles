"""Write files so a crash leaves either the old file or the new one, never half of one.

Every write goes to a temporary name beside the destination, is flushed to disk with fsync, and is then renamed over
the destination. The directory is fsynced afterwards (best effort) so the rename itself survives a power cut.

On macOS, ``os.fsync`` reaches the drive but not necessarily past its write cache. Treat a dataset as complete only
when its manifest exists: the manifest is always written last.
"""
from __future__ import annotations

import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping, Optional

import pyarrow as pa
import pyarrow.parquet as pq

MANIFEST_NAME = '_manifest.json'


class NotEnoughSpace(OSError):
    """The target filesystem has less free space than the write needs."""


def ensure_room(path, need_bytes: int, *, reserve_bytes: int = 0) -> None:
    """Raise NotEnoughSpace unless the filesystem holding ``path`` has ``need_bytes + reserve_bytes`` free.

    ``path`` may not exist yet: the nearest existing parent is checked. Nothing is created.
    """
    p = Path(path).resolve()
    while not p.exists():
        p = p.parent
    free = shutil.disk_usage(p).free
    if free < need_bytes + reserve_bytes:
        raise NotEnoughSpace(f'{p}: {free:,} bytes free, need {need_bytes + reserve_bytes:,}')


def fsync_file(path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_dir(path) -> None:
    """Best effort: not every platform or filesystem allows fsync on a directory."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def replace_durably(tmp, dest) -> None:
    """fsync ``tmp``, rename it over ``dest``, then fsync the directory."""
    fsync_file(tmp)
    os.replace(tmp, dest)
    fsync_dir(Path(dest).parent)


def write_parquet(table: pa.Table, dest, *, compression: str = 'zstd', row_group_size: int = 1_000_000) -> Path:
    """Write ``table`` to ``dest`` atomically. The temporary file is removed on any failure."""
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + '.tmp')
    try:
        pq.write_table(table, str(tmp), compression=compression, write_statistics=True,
                       row_group_size=row_group_size)
        replace_durably(tmp, dest)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return dest


def write_json(dest, body: Mapping) -> Path:
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + '.tmp')
    try:
        tmp.write_text(json.dumps(body, indent=2, sort_keys=True, default=str))
        replace_durably(tmp, dest)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return dest


def write_manifest(partition_dir, data_file: str, *, schema_version: int, source_key: Optional[str] = None,
                   source_bytes: Optional[int] = None, source_etag: Optional[str] = None,
                   extra: Optional[Mapping] = None) -> Path:
    """Write ``_manifest.json`` beside ``data_file``. Call it after the data file is in place, never before.

    The row count is read from the Parquet footer, so the manifest cannot disagree with the file it describes.
    """
    d = Path(partition_dir)
    part = d / data_file
    if not part.is_file():
        raise FileNotFoundError(f'no {data_file} in {d}: the manifest is written after the data, never before')
    body = {
        'schema_version': schema_version,
        'file': data_file,
        'rows': pq.read_metadata(part).num_rows,
        'bytes': part.stat().st_size,
        'source_key': source_key,
        'source_bytes': source_bytes,
        'source_etag': source_etag,
        'written_at': datetime.now(timezone.utc).isoformat(),
    }
    if extra:
        body.update(extra)
    return write_json(d / MANIFEST_NAME, body)


def read_manifest(partition_dir) -> Optional[dict]:
    """The manifest as a dict, or None when it is missing, unreadable or not a JSON object."""
    p = Path(partition_dir) / MANIFEST_NAME
    try:
        man = json.loads(p.read_text())
    except (OSError, ValueError):
        return None
    return man if isinstance(man, dict) else None


def is_complete(partition_dir, *, schema_version: Optional[int] = None) -> bool:
    """True when the partition has a readable manifest whose row count matches its Parquet footer."""
    man = read_manifest(partition_dir)
    if man is None or (schema_version is not None and man.get('schema_version') != schema_version):
        return False
    part = Path(partition_dir) / str(man.get('file', ''))
    try:
        return part.is_file() and pq.read_metadata(part).num_rows == man.get('rows')
    except Exception:
        return False

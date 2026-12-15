from __future__ import annotations

"""Object metadata and pin/release helpers for NodeControl storage."""

import contextlib
import hashlib
import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

from pycloud_parallel.controlplane.node.filesystem import (
    _atomic_write_json,
    _object_meta_path,
    _objects_meta_dir,
    _segment_path_from_relpath,
)
from pycloud_parallel.controlplane.state_time import utc_now
from pycloud_parallel.data.ref import normalize_object_format, normalize_object_id

logger = logging.getLogger(__name__)
_OBJECT_LAST_AT_TOUCH_INTERVAL_SEC = 60.0
_OBJECT_LAST_AT_TOUCH_MAX_ENTRIES = 10000
_OBJECT_LAST_AT_TOUCH_LOCK = threading.Lock()
_OBJECT_LAST_AT_TOUCH_TIMES: Dict[Tuple[str, str], float] = {}


def _object_guard(object_dir: Path, object_id: str):
    """Serialize storage and pin changes across node and worker processes."""
    return _storage_guard(object_dir, normalize_object_id(object_id).split(":")[1][:2])


def _segment_shard(segment_relpath: str) -> str:
    return "segment-" + hashlib.sha256(segment_relpath.encode("utf-8")).hexdigest()[:2]


def _segment_guard(object_dir: Path, segment_relpath: str):
    # Writers and collectors acquire object locks before segment locks.
    return _storage_guard(object_dir, _segment_shard(segment_relpath))


@contextlib.contextmanager
def _storage_guard(object_dir: Path, shard: str):
    # Lock stable sidecars, since publishing metadata replaces its inode.
    # Sharding bounds the number of lock files in a long-lived object store.
    locks = Path(object_dir) / ".locks"
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / shard).open("a+b") as fp:
        if os.name == "nt":
            import msvcrt

            fp.seek(0)
            msvcrt.locking(fp.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(fp.fileno(), fcntl.LOCK_EX)
        # Closing the descriptor releases the lock, including on error.
        yield


def _write_object_meta(
    object_dir: Path,
    *,
    object_id: str,
    fmt: str,
    size_bytes: int,
    created_at: datetime,
    last_at: Optional[datetime] = None,
    storage_backend: str = "file",
    segment_relpath: str = "",
    segment_offset: int = 0,
    segment_length: int = 0,
    pinned_ref_ids: Optional[Sequence[str]] = None,
) -> None:
    meta_dir = _objects_meta_dir(object_dir)
    meta_dir.mkdir(parents=True, exist_ok=True)
    meta_path = _object_meta_path(object_dir, object_id=object_id)
    if pinned_ref_ids is None:
        pinned_ref_ids = _object_meta_pinned_ref_ids(_load_object_meta(object_dir, object_id=object_id))
    timestamp = (last_at or created_at).astimezone(timezone.utc).isoformat()
    payload = {
        "object_id": normalize_object_id(object_id),
        "format": normalize_object_format(fmt, default="bin"),
        "size_bytes": max(0, int(size_bytes or 0)),
        "created_at": created_at.astimezone(timezone.utc).isoformat(),
        "last_at": timestamp,
        "storage_backend": str(storage_backend or "file").strip() or "file",
        "pinned_ref_ids": [str(item).strip() for item in pinned_ref_ids if str(item).strip()],
    }
    if payload["storage_backend"] == "segment":
        payload["segment_relpath"] = str(segment_relpath or "").strip()
        payload["segment_offset"] = max(0, int(segment_offset or 0))
        payload["segment_length"] = max(0, int(segment_length or 0))
    _atomic_write_json(meta_path, payload)


def _load_object_meta(object_dir: Path, *, object_id: str) -> Dict[str, Any]:
    meta_path = _object_meta_path(object_dir, object_id=object_id)
    try:
        return json.loads(meta_path.read_text(encoding="utf-8") or "{}")
    except FileNotFoundError:
        return {}


def _touch_object_last_at(object_dir: Path, *, object_id: str, fallback_path: Optional[Path] = None) -> None:
    object_root = Path(object_dir)
    meta = _load_object_meta(object_root, object_id=object_id)
    now = utc_now()
    if meta:
        meta["object_id"] = normalize_object_id(object_id)
        meta["format"] = normalize_object_format(str(meta.get("format", "") or "bin"), default="bin")
        meta["size_bytes"] = max(0, int(meta.get("size_bytes", 0) or 0))
        created_at_raw = str(meta.get("created_at", "") or "").strip()
        if not created_at_raw:
            meta["created_at"] = now.astimezone(timezone.utc).isoformat()
        meta["last_at"] = now.astimezone(timezone.utc).isoformat()
        meta["pinned_ref_ids"] = [
            str(item).strip()
            for item in list(meta.get("pinned_ref_ids") or ())
            if str(item).strip()
        ]
        _atomic_write_json(_object_meta_path(object_root, object_id=object_id), meta)
        return
    candidate = Path(fallback_path) if fallback_path is not None else None
    if candidate is None or not candidate.exists():
        return
    _write_object_meta(
        object_root,
        object_id=object_id,
        fmt=normalize_object_format("", source_name=candidate.name, default="bin"),
        size_bytes=candidate.stat().st_size,
        created_at=datetime.fromtimestamp(candidate.stat().st_ctime, tz=timezone.utc),
        last_at=now,
        storage_backend="file",
        pinned_ref_ids=(),
    )


def touch_object_last_at(object_dir: Path, *, object_id: str, fallback_path: Optional[Path] = None) -> None:
    with _object_guard(object_dir, object_id):
        _touch_object_last_at(object_dir, object_id=object_id, fallback_path=fallback_path)


def touch_object_last_at_throttled(object_dir: Path, *, object_id: str, fallback_path: Optional[Path] = None) -> None:
    object_root = Path(object_dir).resolve()
    normalized_object_id = normalize_object_id(object_id)
    key = (str(object_root), normalized_object_id)
    now = time.monotonic()
    with _OBJECT_LAST_AT_TOUCH_LOCK:
        last_touched_at = float(_OBJECT_LAST_AT_TOUCH_TIMES.get(key, 0.0) or 0.0)
        if now - last_touched_at < _OBJECT_LAST_AT_TOUCH_INTERVAL_SEC:
            return
        if len(_OBJECT_LAST_AT_TOUCH_TIMES) >= _OBJECT_LAST_AT_TOUCH_MAX_ENTRIES:
            cutoff = now - _OBJECT_LAST_AT_TOUCH_INTERVAL_SEC
            stale_keys = [item_key for item_key, touched_at in _OBJECT_LAST_AT_TOUCH_TIMES.items() if touched_at < cutoff]
            for item_key in stale_keys:
                _OBJECT_LAST_AT_TOUCH_TIMES.pop(item_key, None)
            if len(_OBJECT_LAST_AT_TOUCH_TIMES) >= _OBJECT_LAST_AT_TOUCH_MAX_ENTRIES:
                _OBJECT_LAST_AT_TOUCH_TIMES.pop(next(iter(_OBJECT_LAST_AT_TOUCH_TIMES)), None)
        _OBJECT_LAST_AT_TOUCH_TIMES[key] = now
    try:
        touch_object_last_at(object_root, object_id=normalized_object_id, fallback_path=fallback_path)
    except PermissionError as exc:
        logger.warning(
            "skip object last_at touch after metadata permission error object_id=%s err=%s",
            normalized_object_id,
            exc,
        )
    except OSError as exc:
        logger.warning(
            "skip object last_at touch after metadata os error object_id=%s err=%s",
            normalized_object_id,
            exc,
        )


def _normalize_pinned_ref_ids(values: Sequence[str]) -> List[str]:
    out: List[str] = []
    seen: set[str] = set()
    for item in values or ():
        value = str(item or "").strip()
        if not value or value in seen:
            continue
        seen.add(value)
        out.append(value)
    return out


def _object_meta_pinned_ref_ids(meta: Dict[str, Any]) -> List[str]:
    return _normalize_pinned_ref_ids(list(meta.get("pinned_ref_ids") or ()))


def _pin_object_meta(object_dir: Path, *, object_id: str, ref_id: str, fallback_path: Optional[Path] = None) -> bool:
    normalized_ref_id = str(ref_id or "").strip()
    if not normalized_ref_id:
        raise ValueError("ref_id is required")
    object_root = Path(object_dir)
    meta = _load_object_meta(object_root, object_id=object_id)
    now = utc_now()
    if not meta:
        candidate = Path(fallback_path) if fallback_path is not None else None
        if candidate is None or not candidate.exists():
            return False
        _write_object_meta(
            object_root,
            object_id=object_id,
            fmt=normalize_object_format("", source_name=candidate.name, default="bin"),
            size_bytes=candidate.stat().st_size,
            created_at=datetime.fromtimestamp(candidate.stat().st_ctime, tz=timezone.utc),
            last_at=now,
            storage_backend="file",
            pinned_ref_ids=(normalized_ref_id,),
        )
        return True

    pinned = _object_meta_pinned_ref_ids(meta)
    if normalized_ref_id not in pinned:
        pinned.append(normalized_ref_id)
    meta["pinned_ref_ids"] = pinned
    meta["last_at"] = now.astimezone(timezone.utc).isoformat()
    _atomic_write_json(_object_meta_path(object_root, object_id=object_id), meta)
    return True


def _release_object_meta_pin(object_dir: Path, *, object_id: str, ref_id: str) -> Tuple[bool, bool]:
    normalized_ref_id = str(ref_id or "").strip()
    if not normalized_ref_id:
        raise ValueError("ref_id is required")
    object_root = Path(object_dir)
    meta = _load_object_meta(object_root, object_id=object_id)
    if not meta:
        return False, False
    pinned = _object_meta_pinned_ref_ids(meta)
    if normalized_ref_id not in pinned:
        return False, bool(pinned)
    pinned.remove(normalized_ref_id)
    meta["pinned_ref_ids"] = pinned
    meta["last_at"] = utc_now().astimezone(timezone.utc).isoformat()
    _atomic_write_json(_object_meta_path(object_root, object_id=object_id), meta)
    return True, bool(pinned)


def _live_segment_relpaths(object_dir: Path) -> Iterator[str]:
    for meta_path in _objects_meta_dir(object_dir).glob("*.json"):
        meta = _load_object_meta(object_dir, object_id=f"sha256:{meta_path.stem}")
        if str(meta.get("storage_backend", "")).strip() == "segment":
            yield str(meta.get("segment_relpath", "")).strip()


def _segment_has_live_refs(object_dir: Path, *, segment_relpath: str) -> bool:
    relpath = str(segment_relpath or "").strip()
    return bool(relpath) and relpath in _live_segment_relpaths(object_dir)


def _cleanup_orphan_segments(object_dir: Path, relpaths: Sequence[str]) -> None:
    """Recheck many GC candidates without a full metadata scan per file."""
    groups: Dict[str, set[str]] = {}
    for relpath in relpaths:
        groups.setdefault(_segment_shard(relpath), set()).add(relpath)
    # Bound open descriptors and lock in a fixed order. No object lock may
    # be acquired during a scan. There are at most 256 segment lock shards.
    shards = sorted(groups)
    for start in range(0, len(shards), 32):
        with contextlib.ExitStack() as locks:
            candidates = set()
            for shard in shards[start:start + 32]:
                locks.enter_context(_storage_guard(object_dir, shard))
                candidates.update(groups[shard])
            candidates.difference_update(_live_segment_relpaths(object_dir))
            for relpath in candidates:
                _segment_path_from_relpath(object_dir, relpath).unlink(missing_ok=True)


def _cleanup_orphan_segment_file(object_dir: Path, *, segment_relpath: str) -> None:
    normalized_relpath = str(segment_relpath or "").strip()
    if not normalized_relpath:
        return
    with _segment_guard(object_dir, normalized_relpath):
        if _segment_has_live_refs(object_dir, segment_relpath=normalized_relpath):
            return
        segment_path = _segment_path_from_relpath(object_dir, normalized_relpath)
        with contextlib.suppress(FileNotFoundError):
            segment_path.unlink()


__all__ = [
    "_cleanup_orphan_segment_file",
    "_cleanup_orphan_segments",
    "_load_object_meta",
    "_object_guard",
    "_normalize_pinned_ref_ids",
    "_object_meta_pinned_ref_ids",
    "_pin_object_meta",
    "_release_object_meta_pin",
    "_segment_guard",
    "_segment_has_live_refs",
    "_touch_object_last_at",
    "_write_object_meta",
    "touch_object_last_at",
    "touch_object_last_at_throttled",
]

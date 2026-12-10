"""Publish a verified file only after the entire object has been received."""
from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path

from pycloud_parallel.controlplane.config import OBJECT_CHUNK_SIZE_BYTES


def write_download(response, target_path, *, object_id: str, size_bytes: int = 0) -> Path:
    path = Path(target_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    headers = getattr(response, "headers", {})
    lengths = {
        int(headers[key])
        for key in ("Content-Length", "X-Pycloud-Object-Size-Bytes")
        if headers.get(key) is not None
    }
    if size_bytes:
        lengths.add(size_bytes)
    if len(lengths) > 1:
        raise IOError("conflicting result download lengths")
    expected = next(iter(lengths), None)
    digests = {str(value)[7:] for value in (object_id, headers.get("X-Pycloud-Object-Id"))
               if str(value).startswith("sha256:")}
    if len(digests) > 1:
        raise IOError("conflicting result download checksums")
    digest = hashlib.sha256() if digests else None
    total = 0
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".pycloud-download-", delete=False) as output:
            tmp = Path(output.name)
            while True:
                chunk = response.read(OBJECT_CHUNK_SIZE_BYTES)
                if not chunk:
                    break
                total += len(chunk)
                if expected is not None and total > expected:
                    raise IOError("result download exceeds advertised length")
                output.write(chunk)
                if digest is not None:
                    digest.update(chunk)
        if expected is not None and total != expected:
            raise IOError(f"incomplete result download: expected {expected} bytes, received {total}")
        if digest is not None and digest.hexdigest() not in digests:
            raise IOError("result download SHA-256 mismatch")
        os.replace(tmp, path)
        return path
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)

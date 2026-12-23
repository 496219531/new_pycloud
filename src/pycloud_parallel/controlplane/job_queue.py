from __future__ import annotations

import base64
import contextlib
import gc
import hashlib
import importlib
import json
import os
import logging
import pickle
import shutil
import sqlite3
import sys
import threading
import time
import warnings
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
from concurrent.futures import CancelledError, ThreadPoolExecutor
import math
from typing import Any, Dict, Iterator, List, Optional, Sequence

from pycloud_parallel.controlplane.artifact import Artifact, ArtifactDeps
from pycloud_parallel.controlplane.data_registry import DataRegistryClient
from pycloud_parallel.controlplane.config import (
    OBJECT_CHUNK_SIZE_BYTES,
    get_job_staged_ref_ttl_sec,
    get_jobqueue_resolve_refs,
    get_payload_policy,
    get_taskpool_heartbeat_timeout_sec,
)
from pycloud_parallel.data.ref import DataRef, maybe_data_ref, object_storage_path
from pycloud_parallel.controlplane.effective_policy import resolve_effective_policy
from pycloud_parallel.controlplane.infocenter_client import InfoCenterClient
from pycloud_parallel.controlplane.job_recovery import JobStore, retry_checkpoint_write
from pycloud_parallel.controlplane.node_control_client import NodeControlClient
from pycloud_parallel.controlplane.policy_profile import (
    get_default_mode_for_binding,
    get_default_policy_id_for_binding,
    get_policy_profile,
)
from pycloud_parallel.controlplane.payload_transport import estimate_payload_inline_size, normalize_inbound_payload
from pycloud_parallel.controlplane.result_container import write_result_container
from pycloud_parallel.controlplane.serialization import (
    convert_dict_to_arrow,
)
from pycloud_parallel.controlplane.serialization_mode import resolve_effective_serialization_mode
from pycloud_parallel.controlplane.node.execution import (
    _invoke_local_user_callable,
    _load_user_module,
    _purge_loaded_artifact_modules,
)
from pycloud_parallel.execution.task_pool import TaskPool
from pycloud_parallel.execution.support import _retry_infocenter_request
from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
from pycloud_parallel.runtime.executors import _shutdown_executor

logger = logging.getLogger(__name__)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _artifact_suffix(package_format: str) -> str:
    normalized = str(package_format or "").strip().lower()
    if normalized == "tar.gz":
        return ".tar.gz"
    if normalized == "zip":
        return ".zip"
    if normalized == "whl":
        return ".whl"
    return ".py"


def _create_job_task_pool(**kwargs: Any) -> TaskPool:
    data = dict(kwargs or {})
    target = str(data.pop("target", "") or data.pop("infocenter_target", "") or "").strip()
    source = data.pop("source", None)
    entry_module = str(data.pop("entry_module", "") or "").strip()
    entry_callable = str(data.pop("entry_callable", "") or "run").strip() or "run"
    package_format = str(data.pop("package_format", "") or "").strip()
    runtime = str(data.get("runtime", "py3") or "py3")
    managed_global_names = tuple(data.get("managed_global_names") or ())
    deps = data.get("deps")
    if source is not None and "artifact" not in data:
        if isinstance(source, (bytes, bytearray, memoryview)):
            if not package_format:
                package_format = "py"
            data["artifact"] = Artifact.from_bytes(
                bytes(source),
                package_format=package_format,
                runtime=runtime,
                entry_module=entry_module,
                entry_callable=entry_callable,
                deps=deps,
                managed_global_names=managed_global_names,
            )
        else:
            data["source"] = source
            if entry_module:
                data["entry_module"] = entry_module
            if entry_callable:
                data["entry_callable"] = entry_callable
            if package_format:
                data["package_format"] = package_format
    return TaskPool.open(target=target, **data)


_JOB_ORCH_TASKPOOL_BINDING_ID = "taskpool_default"
_DEFAULT_JOB_QUEUE_POOL_IDLE_TTL_SEC = 300


def _close_executor(executor: Any) -> None:
    if executor is None:
        return
    try:
        executor.close()
    except Exception:
        pass


_TASKPOOL_SHARED_BINDING_ID = "taskpool_default"
_TASKPOOL_SHARED_POLICY_ID = get_default_policy_id_for_binding(_TASKPOOL_SHARED_BINDING_ID)
_TASKPOOL_SHARED_DEFAULT_MODE = get_default_mode_for_binding(_TASKPOOL_SHARED_BINDING_ID)


@dataclass
class _SharedPoolState:
    executor: TaskPool
    artifact_key: str
    policy_id: str
    current_mode: str
    last_used_at: datetime


@dataclass(frozen=True)
class _JobSharedPoolRequest:
    raw_requested_mode: str
    requested_mode: str
    reset_pool: bool
    default_worker_count: int
    default_node_count: int


@dataclass(frozen=True)
class _JobTaskPoolSpec:
    artifact_key: str
    create_pool: Any


def _payload_object_ref(value: object) -> Optional[DataRef]:
    return maybe_data_ref(value)


_JOB_DELAYED_RESOLVE_SKIP_KEYS = {
    "blob_ref",
    "blob_b64",
    "blob_control_addr",
}


def _should_skip_delayed_resolve_key(*, path: str, key: str) -> bool:
    return str(path or "").strip() == "payload" and str(key or "").strip() in _JOB_DELAYED_RESOLVE_SKIP_KEYS


def _collect_payload_data_ref_ids(value: object) -> List[str]:
    out: List[str] = []
    seen: set[str] = set()

    def _walk(item: object, *, path: str = "payload") -> None:
        ref = maybe_data_ref(item)
        if ref is not None:
            ref_id = str(ref.ref_id or "").strip()
            if ref_id and ref_id not in seen:
                seen.add(ref_id)
                out.append(ref_id)
            return
        if isinstance(item, dict):
            for key, nested in item.items():
                normalized_key = str(key)
                if _should_skip_delayed_resolve_key(path=path, key=normalized_key):
                    continue
                _walk(nested, path=f"{path}.{normalized_key}")
            return
        if isinstance(item, (list, tuple)):
            for idx, nested in enumerate(item):
                _walk(nested, path=f"{path}[{idx}]")

    _walk(value)
    return out


def _validate_delayed_resolve_refs(value: object) -> None:
    def _walk(item: object, *, path: str = "payload") -> None:
        ref = maybe_data_ref(item)
        if ref is not None:
            locator_kind = str(ref.locator_kind or "").strip().lower()
            locator_token = str(ref.locator_token or "").strip()
            control_addr = str(ref.control_addr or "").strip()
            if locator_kind == "node_local" and not locator_token and not control_addr:
                raise ValueError(
                    f"{path} contains a large-data reference without a resolvable locator; "
                    "use controlplane staging for business payload data"
                )
            if locator_kind == "node_control" and not locator_token and not control_addr:
                raise ValueError(f"{path} contains a node_control DataRef without control_addr")
            return
        if isinstance(item, dict):
            for key, nested in item.items():
                normalized_key = str(key)
                if _should_skip_delayed_resolve_key(path=path, key=normalized_key):
                    continue
                _walk(nested, path=f"{path}.{normalized_key}")
            return
        if isinstance(item, (list, tuple)):
            for idx, nested in enumerate(item):
                _walk(nested, path=f"{path}[{idx}]")

    _walk(value)


def _resolve_payload_data_refs(
    value: object,
    *,
    registry_target: str,
    timeout_sec: float = 10.0,
) -> object:
    if get_jobqueue_resolve_refs() == "defer_to_worker":
        _validate_delayed_resolve_refs(value)
        return value

    registry = DataRegistryClient(registry_target, timeout_sec=max(0.1, float(timeout_sec)))

    def _resolve(item: object, *, path: str = "payload") -> object:
        data_ref = maybe_data_ref(item)
        if data_ref is not None:
            last_exc: Optional[Exception] = None
            for backoff in (0.0, 0.5, 1.0, 2.0):
                if backoff > 0.0:
                    time.sleep(backoff)
                try:
                    resolved = registry.resolve(data_ref)
                except Exception as exc:
                    last_exc = exc
                    continue
                replicas = [
                    dict(candidate)
                    for candidate in getattr(resolved, "replicas", ()) or ()
                    if isinstance(candidate, dict) and str(candidate.get("control_addr", "") or "").strip()
                ]
                if not replicas and str(resolved.control_addr or "").strip():
                    replicas = [
                        {
                            "control_addr": str(resolved.control_addr or "").strip(),
                            "node_id": str(resolved.node_id or "").strip(),
                            "node_instance_id": str(resolved.node_instance_id or "").strip(),
                        }
                    ]
                for replica in replicas:
                    control_addr = str(replica.get("control_addr", "") or "").strip()
                    if not control_addr:
                        continue
                    try:
                        with NodeControlClient(control_addr, timeout_sec=max(0.1, float(timeout_sec))) as client:
                            return client.fetch_result_ref_data(data_ref)
                    except Exception as exc:
                        last_exc = exc
                        continue
            if last_exc is None:
                raise RuntimeError(
                    f"staging data unavailable for ref_id={data_ref.ref_id}: no readable replica"
                )
            raise RuntimeError(
                f"staging data unavailable for ref_id={data_ref.ref_id}: {last_exc}"
            )
        if isinstance(item, dict):
            out: Dict[str, object] = {}
            for key, value in item.items():
                normalized_key = str(key)
                if _should_skip_delayed_resolve_key(path=path, key=normalized_key):
                    out[normalized_key] = value
                else:
                    out[normalized_key] = _resolve(value, path=f"{path}.{normalized_key}")
            return out
        if isinstance(item, list):
            return [_resolve(nested, path=f"{path}[{idx}]") for idx, nested in enumerate(item)]
        if isinstance(item, tuple):
            return tuple(_resolve(nested, path=f"{path}[{idx}]") for idx, nested in enumerate(item))
        return item

    return _resolve(value)


def _resolve_job_blob_bytes(
    payload: Dict[str, object],
    *,
    b64_key: str,
    ref_key: str,
    control_addr_key: str,
) -> Optional[bytes]:
    blob_b64 = str(payload.get(b64_key, "") or "").strip()
    if blob_b64:
        return base64.b64decode(blob_b64.encode("utf-8"))

    ref_value = payload.get(ref_key)
    if isinstance(ref_value, (bytes, bytearray, memoryview)):
        return bytes(ref_value)
    if isinstance(ref_value, os.PathLike):
        return Path(ref_value).read_bytes()
    if isinstance(ref_value, str):
        path = Path(ref_value).expanduser()
        if path.exists() and path.is_file():
            return path.read_bytes()

    ref = _payload_object_ref(ref_value)
    if ref is None:
        return None
    control_addr = str(payload.get(control_addr_key, "") or "").strip()
    if not control_addr:
        raise RuntimeError(f"{ref_key} is missing {control_addr_key}")
    timeout_sec = max(0.1, float(payload.get("timeout_sec", 10.0) or 10.0))
    from pycloud_parallel.controlplane.node_object_http import make_node_object_client

    with make_node_object_client(control_addr, timeout_sec=timeout_sec) as client:
        return client.download_object_bytes(object_id=ref.object_id)


def _job_source_mode(payload: Dict[str, object]) -> str:
    return str(payload.get("source_mode", "") or "").strip().lower()


def _is_local_module_import_job(payload: Dict[str, object], *, controlplane_target: str) -> bool:
    return (
        str(controlplane_target or "").strip().lower() == "local"
        and _job_source_mode(payload) == "module_import"
    )


@contextlib.contextmanager
def _job_module_import_path(source_root: object):
    normalized = str(source_root or "").strip()
    if not normalized:
        yield
        return
    path = str(Path(normalized).expanduser().resolve())
    inserted = False
    if path and path not in sys.path:
        sys.path.insert(0, path)
        inserted = True
    try:
        yield
    finally:
        if inserted:
            with contextlib.suppress(ValueError):
                sys.path.remove(path)


def _job_queue_object_dir() -> Path:
    custom = str(os.environ.get("PYCLOUD_JOB_QUEUE_OBJECT_DIR", "") or "").strip()
    if custom:
        return Path(custom).expanduser().resolve()
    home = str(os.environ.get("PYCLOUD_HOME", "") or "").strip()
    if home:
        return Path(home).expanduser().resolve() / "code_cache" / "objects"
    return (Path.cwd() / "code_cache" / "objects").resolve()


def _resolve_job_hook_mapping(
    value: object,
    *,
    module: Any,
    label: str,
    payload: Dict[str, object],
) -> Dict[str, object]:
    prepared = value
    if isinstance(prepared, str):
        callable_name = str(prepared or "").strip()
        if callable_name:
            candidate = getattr(module, callable_name, None)
            if candidate is None or not callable(candidate):
                raise RuntimeError(f"{label} callable not found: {callable_name}")
            prepared = _invoke_local_user_callable(candidate, payload)
    elif callable(prepared):
        prepared = _invoke_local_user_callable(prepared, payload)

    if prepared is None:
        return {}
    if not isinstance(prepared, dict):
        raise RuntimeError(f"{label} must be dict or callable returning dict")
    return dict(prepared)


def _normalize_job_payload(value: object) -> Dict[str, object]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise RuntimeError("job_payload must be dict")
    return dict(value)


def _resolve_task_generator_output(
    task_generator_spec: object,
    *,
    module: Any,
    payload: Dict[str, object],
) -> Any:
    produced = task_generator_spec
    if isinstance(produced, str):
        callable_name = str(produced or "").strip() or "task_generator"
        candidate = getattr(module, callable_name, None)
        if candidate is None or not callable(candidate):
            raise RuntimeError(f"task generator callable not found: {callable_name}")
        produced = _invoke_local_user_callable(candidate, payload)
    elif callable(produced):
        produced = _invoke_local_user_callable(produced, payload)

    if isinstance(produced, dict) and isinstance(produced.get("payloads"), list):
        produced = produced["payloads"]
    elif isinstance(produced, dict) and isinstance(produced.get("subtasks"), list):
        produced = produced["subtasks"]
    if produced is None:
        raise RuntimeError("task_generator returned no payloads")
    if isinstance(produced, dict):
        raise RuntimeError("task_generator must return an iterable of dict payloads")
    return produced


def _preview_json_parts(value: object, limit: int) -> Iterator[str]:
    # Emit containers incrementally so collecting a prefix never walks their tail.
    if isinstance(value, dict):
        yield "{"
        for index, (key, item) in enumerate(value.items()):
            if index:
                yield ","
            if isinstance(key, str):
                key_text = key
            elif key is None or isinstance(key, (bool, int, float)):
                key_text = next(_preview_json_parts(key, limit))
            else:
                key_text = f"<{type(key).__name__}>"
            yield json.dumps(key_text[:limit], ensure_ascii=False)
            yield ":"
            yield from _preview_json_parts(item, limit)
        yield "}"
    elif isinstance(value, (list, tuple)):
        yield "["
        for index, item in enumerate(value):
            if index:
                yield ","
            yield from _preview_json_parts(item, limit)
        yield "]"
    elif isinstance(value, str):
        yield json.dumps(value[:limit], ensure_ascii=False)
    elif isinstance(value, int) and value.bit_length() > limit * 4:
        yield '"<large integer>"'
    elif value is None or isinstance(value, (int, float)):
        yield json.dumps(value)
    elif isinstance(value, datetime):
        yield json.dumps(str(value))
    else:
        yield json.dumps(f"<{type(value).__name__}>")


def _preview_job_value(value: object, *, limit: int = 160) -> str:
    if value is None:
        return ""
    limit = max(16, int(limit))
    parts = []
    remaining = limit
    try:
        for part in _preview_json_parts(value, limit + 1):
            if len(part) > remaining:
                parts.append(part[:remaining])
                prefix = " ".join("".join(parts).split())
                return prefix[:limit - 3] + "..."
            parts.append(part)
            remaining -= len(part)
    except Exception:
        # A user-defined container can fail during iteration. Previewing is best effort.
        return f"<{type(value).__name__}>"[:limit]
    return " ".join("".join(parts).split())


def _ms(delta_sec: float) -> float:
    return round(max(0.0, float(delta_sec or 0.0)) * 1000.0, 3)


def _artifact_key_preview(value: str) -> str:
    text = str(value or "").strip()
    if len(text) <= 24:
        return text
    return text[:24] + "..."


def _default_timing_summary() -> Dict[str, object]:
    return {
        "queue_wait_ms": 0.0,
        "resolve_refs_ms": 0.0,
        "select_nodes_ms": 0.0,
        "pool_prepare_ms": 0.0,
        "executor_create_ms": 0.0,
        "executor_rebuild_ms": 0.0,
        "warmup_ms": 0.0,
        "fanout_globals_ms": 0.0,
        "running_tasks_ms": 0.0,
        "first_result_wait_ms": 0.0,
        "finalize_ms": 0.0,
        "terminal_writeback_ms": 0.0,
        "total_ms": 0.0,
        "executor_create_count": 0,
        "executor_rebuild_count": 0,
        "pool_reuse_count": 0,
        "result_count": 0,
        "task_count": 0,
        "pool_action": "",
    }


def _resolve_job_executor_max_in_flight(executor: object, requested: object) -> int:
    if requested is not None:
        try:
            normalized = int(requested)
        except Exception:
            normalized = 0
        if normalized > 0:
            return max(1, normalized)
    pools = getattr(executor, "_pools", None)
    if isinstance(pools, dict) and pools:
        total_workers = sum(
            max(0, int(getattr(pool, "worker_count", 0) or 0))
            for pool in pools.values()
        )
        if total_workers > 0:
            return max(1, int(math.ceil(float(total_workers) * 1.5)))
    resolver = getattr(executor, "_resolve_max_in_flight", None)
    if callable(resolver):
        try:
            return max(1, int(resolver(None)))
        except Exception:
            pass
    worker_count = max(0, int(getattr(executor, "worker_count", 0) or 0))
    return max(1, int(worker_count or 1))


def _uses_job_hooks(payload: Dict[str, object]) -> bool:
    if str(payload.get("job_mode", "") or "").strip().lower() == "hooks":
        return True
    return any(
        str(payload.get(name, "") or "").strip()
        for name in (
            "task_generator_callable",
            "handle_result_callable",
            "finalize_callable",
            "update_globals",
        )
    )


def _submission_digest(payload: Dict[str, object]) -> str:
    """Identify code by its content and job inputs independently of staging leases."""
    digest = hashlib.sha256()

    def header(tag: bytes, count: int) -> None:
        digest.update(tag)
        digest.update(count.to_bytes(8, "big"))

    def add(value: object) -> None:
        # Frame each value separately. A pickle memo shared by the whole request
        # would encode whether two equal parameters were the same Python object.
        ref = maybe_data_ref(value) if isinstance(value, (DataRef, dict)) else None
        if ref is not None:
            if ref.ref_id.startswith("job-input-"):
                digest.update(b"I")
                add((ref.storage_id, ref.format, ref.materialize_as))
            else:
                digest.update(b"R")
                add(next(iter(ref.to_payload().values())))
        elif isinstance(value, dict):
            header(b"D", len(value))
            for key in sorted(value, key=lambda item: pickle.dumps(item, protocol=4)):
                add(key)
                add(value[key])
        elif isinstance(value, (list, tuple)):
            header(b"L" if isinstance(value, list) else b"T", len(value))
            for item in value:
                add(item)
        elif isinstance(value, bytes):
            header(b"B", len(value))
            digest.update(value)
        else:
            if type(value).__module__.split(".")[0] in {"pandas", "numpy"}:
                from pycloud_parallel.controlplane.pickle_stable_v1 import normalize_for_pickle_stable

                normalized = normalize_for_pickle_stable(value)
                if normalized is not value:
                    digest.update(b"N")
                    add(normalized)
                    return
            raw = pickle.dumps(value, protocol=4)
            header(b"P", len(raw))
            digest.update(raw)

    fields = dict(payload)
    code_ref = maybe_data_ref(fields.get("blob_ref"))
    if code_ref is not None and code_ref.storage_id.startswith("sha256:") and not fields.get("blob_b64"):
        digest.update(b"C")
        add((code_ref.storage_id, code_ref.format))
        fields.pop("blob_ref")
        fields.pop("blob_control_addr", None)
    add(fields)
    return digest.hexdigest()


def _auth_token_digest(token: str) -> str:
    normalized = str(token or "").strip()
    if not normalized:
        return ""
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _job_auth_ttl_sec() -> int:
    for key in ("PYCLOUD_JOB_AUTH_TTL_SEC", "PYCLOUD_JOB_CLIENT_AUTH_TTL_SEC"):
        raw = str(os.environ.get(key, "") or "").strip()
        if not raw:
            continue
        try:
            return max(60, int(raw))
        except Exception:
            continue
    return 24 * 60 * 60


def _default_job_worker_count() -> int:
    return max(1, int((os.cpu_count() or 1) * 0.5))


def _default_job_node_count(
    *,
    controlplane_target: str,
    payload: Dict[str, object],
) -> int:
    if str(controlplane_target or "").strip().lower() == "local":
        return 0
    explicit_node_ids = [str(item).strip() for item in list(payload.get("node_ids") or ()) if str(item).strip()]
    if explicit_node_ids:
        return len(explicit_node_ids)

    runtime = str(payload.get("runtime", "py3") or "py3")
    tags = list(payload.get("tags") or ())
    node_limit = int(payload.get("node_limit", 100) or 100)
    try:
        timeout_sec = float(payload.get("timeout_sec", 10.0) or 10.0)

        def _select_nodes() -> List[Any]:
            with InfoCenterClient(controlplane_target, timeout_sec=timeout_sec) as infocenter:
                return list(
                    infocenter.select_task_nodes(
                        healthy_only=bool(payload.get("healthy_only", True)),
                        tags=tags,
                        node_ids=explicit_node_ids or None,
                        node_count=0,
                        limit=node_limit,
                        require_credit=False,
                        preferred_runtime_key=str(payload.get("preferred_runtime_key", "") or "").strip(),
                        runtime=runtime,
                    )
                )

        selected = _retry_infocenter_request(
            _select_nodes,
            timeout_sec=max(0.5, timeout_sec),
            target=controlplane_target,
            action="job default node discovery",
        )
    except Exception:
        return 0
    return len(selected)


@dataclass
class JobState:
    job_id: str
    client_id: str
    priority: int
    status: str
    submitted_at: datetime
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    code_version: str = ""
    entry_module: str = ""
    entry_callable: str = "run"
    payload: Dict[str, object] = field(default_factory=dict)
    checkpoint: Dict[str, object] = field(default_factory=dict)
    cancel_requested: bool = False
    error: str = ""
    results: List[Dict[str, object]] = field(default_factory=list)
    final_result: object = None
    enqueue_seq: int = 0
    submission_digest: str = ""
    cancel_event: threading.Event = field(default_factory=threading.Event, repr=False, compare=False)
    owner_token_digest: str = ""
    owner_token_expires_at: Optional[datetime] = None
    staged_ref_ids: List[str] = field(default_factory=list)
    last_ref_touch_at: Optional[datetime] = None
    payload_schema_version: int = 1
    timing: Dict[str, object] = field(default_factory=_default_timing_summary)
    final_result_preview: str = ""
    error_preview: str = ""
    final_result_from_rows: bool = False
    result_chunks: List[DataRef] = field(default_factory=list)
    retired_local_refs: List[str] = field(default_factory=list)
    final_result_ref: Optional[DataRef] = None
    _timing_marks: Dict[str, float] = field(default_factory=dict, repr=False)

    def as_dict(
        self,
        *,
        include_payload: bool = True,
        include_results: bool = True,
        include_final_result: bool = True,
    ) -> Dict[str, object]:
        return {
            "job_id": self.job_id,
            "client_id": self.client_id,
            "priority": self.priority,
            "status": self.status,
            "submitted_at": self.submitted_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else "",
            "finished_at": self.finished_at.isoformat() if self.finished_at else "",
            "code_version": self.code_version,
            "entry_module": self.entry_module,
            "entry_callable": self.entry_callable,
            "payload": dict(self.payload) if include_payload else {},
            "checkpoint": dict(self.checkpoint),
            "cancel_requested": bool(self.cancel_requested),
            "error": self.error,
            "error_preview": self.error_preview,
            "results": list(self.results) if include_results else [],
            **({"final_result_from_rows": True} if include_final_result and self.final_result_from_rows else {}),
            "result_count": int(self.timing["result_count"]) if self.result_chunks else len(self.results),
            **({"result_chunks": [ref.to_payload() for ref in self.result_chunks]} if include_results and self.result_chunks else {}),
            **({"final_result_ref": self.final_result_ref.to_payload()} if include_final_result and self.final_result_ref else {}),
            "final_result": self.final_result if include_final_result else None,
            "final_result_preview": self.final_result_preview,
            "enqueue_seq": int(self.enqueue_seq or 0),
            "staged_ref_ids": list(self.staged_ref_ids),
            "last_ref_touch_at": self.last_ref_touch_at.isoformat() if self.last_ref_touch_at else "",
            "payload_schema_version": int(self.payload_schema_version or 0),
            "timing": dict(self.timing or {}),
        }


class JobConflictError(ValueError):
    """The requested job or input lease conflicts with existing state."""


class JobQueueManager:
    def __init__(
        self,
        *,
        taskpool_policy_id: str = "",
        pool_idle_ttl_sec: Optional[int] = None,
        api_token: str = "",
        state_dir: Optional[os.PathLike | str] = None,
    ) -> None:
        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._jobs: Dict[str, JobState] = {}
        self._waiting_order: List[str] = []
        self._max_waiting_key: Optional[tuple] = None
        self._enqueue_seq = 0
        self._running_job_id = ""
        self._current_executor: Any = None
        self._shared_pool: Optional[_SharedPoolState] = None
        self.result_object_dir: Optional[Path] = None
        self._pending_releases: set[str] = set()
        self._releasing_refs: set[str] = set()
        self._input_users: Dict[str, int] = {}
        self._local_results: Dict[str, Path] = {}
        self._controlplane_target = ""
        self._stop = False
        self._started = False
        self._thread: Optional[threading.Thread] = None
        self._ref_thread: Optional[threading.Thread] = None
        self._ref_stop = threading.Event()
        self._maintenance_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="jobq-maint")
        self._summary_cache: Optional[Dict[str, object]] = None
        self._summary_cache_revision: int = 0
        self._summary_cache_built_at_monotonic: float = 0.0
        self._summary_cache_ttl_sec = max(0.0, float(os.getenv("PYCLOUD_JOB_QUEUE_SUMMARY_CACHE_TTL_SEC", "1.0") or 1.0))
        self._retention_sec = max(60, int(os.getenv("PYCLOUD_JOB_QUEUE_RETENTION_SEC", "3600") or 3600))
        self._taskpool_policy_id = str(taskpool_policy_id or "").strip().lower() or _TASKPOOL_SHARED_POLICY_ID
        self._taskpool_profile = get_policy_profile(self._taskpool_policy_id)
        self._api_token = str(api_token or os.getenv("PYCLOUD_API_TOKEN", "") or "").strip()
        self._pool_idle_ttl_sec = max(
            0,
            int(
                pool_idle_ttl_sec
                if pool_idle_ttl_sec is not None
                else (
                    os.getenv("PYCLOUD_JOB_QUEUE_POOL_IDLE_TTL_SEC", str(_DEFAULT_JOB_QUEUE_POOL_IDLE_TTL_SEC))
                    or _DEFAULT_JOB_QUEUE_POOL_IDLE_TTL_SEC
                )
            ),
        )

        if state_dir is None:
            state_dir = os.getenv("PYCLOUD_JOB_STATE_DIR", "").strip()
        self._store = JobStore(state_dir) if state_dir else None
        if self._store:
            try:
                self._restore_jobs()
            except BaseException:
                self._store.close()
                raise

    def _restore_jobs(self) -> None:
        ordered, pending, interrupted = [], [], []
        for fields, position, restore_error in self._store.restore():
            job = JobState(**fields)
            self._jobs[job.job_id] = job
            self._enqueue_seq = max(self._enqueue_seq, job.enqueue_seq)
            if restore_error and not job.cancel_requested:
                job.status = "FAILED"
                job.error = job.error_preview = restore_error
                job.finished_at = job.finished_at or utc_now()
                self._store.save(job)
            if job.cancel_requested and job.status in {"WAITING", "RUNNING"}:
                job.status = "CANCELLED"
                job.finished_at = utc_now()
                self._store.save(job)
            if job.status not in {"WAITING", "RUNNING"}:
                job.staged_ref_ids = []
                continue
            for ref_id in job.staged_ref_ids:
                self._input_users[ref_id] = self._input_users.get(ref_id, 0) + 1
            if job.status == "RUNNING":
                job.status = "WAITING"
                job.checkpoint.update(phase="recovering", recoveries=job.checkpoint.get("recoveries", 0) + 1)
                interrupted.append(job.job_id)
            elif position is not None:
                ordered.append((position, job.job_id))
            else:
                pending.append(job)
        self._waiting_order = [job_id for _, job_id in sorted(ordered)]
        for job in pending:
            self._insert_waiting_job_locked(job)
        self._waiting_order[:0] = interrupted

    def _transition_locked(self, job: JobState, *, scheduler=False, terminal=None, **changes) -> bool:
        """Commit before exposing changes to callers holding the original JobState."""
        if self._store:
            candidate = replace(job, **changes)
            delay = 0.25
            while True:
                try:
                    self._store.save(candidate, terminal=terminal)
                    break
                except (sqlite3.OperationalError, OSError):
                    if not scheduler:
                        raise
                    logger.warning("checkpoint write deferred job=%s", job.job_id, exc_info=True)
                    job.checkpoint["phase"] = "waiting_for_storage"
                    self._invalidate_summary_locked()
                    # Release the queue lock so shutdown and cancellation can proceed.
                    self._cv.wait_for(
                        lambda: self._stop or job.cancel_requested != candidate.cancel_requested, timeout=delay,
                    )
                    # A pending claim must be picked again: the job may have
                    # been cancelled or reordered while the lock was released.
                    if self._stop or candidate.status == "RUNNING":
                        return False
                    if job.cancel_requested != candidate.cancel_requested:
                        if candidate.status == "SUCCEEDED":
                            return False
                        changes.update(status="CANCELLED", error="", error_preview="")
                        candidate = replace(job, **changes)
                    delay = min(5.0, delay * 2)
        vars(job).update(changes)
        self._invalidate_summary_locked()
        return True

    def _submit_executor_close(self, executor: Any) -> None:
        if executor is None:
            return
        try:
            self._maintenance_executor.submit(_close_executor, executor)
        except RuntimeError:
            _close_executor(executor)

    def _job_state_locked(self, job_id: str) -> Optional[JobState]:
        return self._jobs.get(str(job_id or "").strip())

    def _invalidate_summary_locked(self) -> None:
        self._summary_cache_revision += 1
        self._summary_cache = None

    def _job_timing_mark_locked(self, job_id: str, mark: str) -> None:
        state = self._job_state_locked(job_id)
        if state is None:
            return
        state._timing_marks[str(mark)] = time.monotonic()

    def _job_timing_finish_locked(self, job_id: str, mark: str, metric_key: str) -> float:
        state = self._job_state_locked(job_id)
        if state is None:
            return 0.0
        started = state._timing_marks.pop(str(mark), None)
        if started is None:
            return 0.0
        elapsed_ms = _ms(time.monotonic() - started)
        timing = state.timing if isinstance(state.timing, dict) else _default_timing_summary()
        state.timing = timing
        timing[str(metric_key)] = elapsed_ms
        self._invalidate_summary_locked()
        return elapsed_ms

    def _job_timing_finalize_locked(self, job_id: str) -> None:
        state = self._job_state_locked(job_id)
        if state is None:
            return
        submitted_mark = state._timing_marks.get("submitted_at_monotonic")
        if submitted_mark is None:
            return
        timing = state.timing if isinstance(state.timing, dict) else _default_timing_summary()
        state.timing = timing
        timing["total_ms"] = _ms(time.monotonic() - submitted_mark)
        self._invalidate_summary_locked()

    def _refresh_job_previews_locked(self, job_id: str) -> None:
        state = self._job_state_locked(job_id)
        if state is None:
            return
        state.error_preview = _preview_job_value(state.error)
        state.final_result_preview = _preview_job_value(state.final_result)
        self._invalidate_summary_locked()

    def _aggregate_job_timing_locked(self, jobs: Sequence[JobState]) -> Dict[str, object]:
        numeric_keys = [
            "queue_wait_ms",
            "resolve_refs_ms",
            "select_nodes_ms",
            "pool_prepare_ms",
            "executor_create_ms",
            "executor_rebuild_ms",
            "warmup_ms",
            "fanout_globals_ms",
            "running_tasks_ms",
            "first_result_wait_ms",
            "finalize_ms",
            "terminal_writeback_ms",
            "total_ms",
        ]
        out: Dict[str, object] = {
            "job_count": 0,
            "executor_create_count": 0,
            "executor_rebuild_count": 0,
            "pool_reuse_count": 0,
            "pool_create_count": 0,
            "pool_rebuild_count": 0,
            "max_total_ms": 0.0,
        }
        sums = {key: 0.0 for key in numeric_keys}
        counted = 0
        for job in jobs:
            timing = dict(job.timing or {})
            if not timing:
                continue
            counted += 1
            for key in numeric_keys:
                sums[key] += float(timing.get(key, 0.0) or 0.0)
            out["executor_create_count"] = int(out["executor_create_count"]) + int(timing.get("executor_create_count", 0) or 0)
            out["executor_rebuild_count"] = int(out["executor_rebuild_count"]) + int(timing.get("executor_rebuild_count", 0) or 0)
            out["pool_reuse_count"] = int(out["pool_reuse_count"]) + (1 if str(timing.get("pool_action", "") or "") == "reuse" else 0)
            out["pool_create_count"] = int(out["pool_create_count"]) + (1 if str(timing.get("pool_action", "") or "") == "create" else 0)
            out["pool_rebuild_count"] = int(out["pool_rebuild_count"]) + (1 if str(timing.get("pool_action", "") or "") == "rebuild" else 0)
            out["max_total_ms"] = round(max(float(out["max_total_ms"] or 0.0), float(timing.get("total_ms", 0.0) or 0.0)), 3)
        out["job_count"] = counted
        for key, total in sums.items():
            out[f"avg_{key}"] = round((total / counted), 3) if counted > 0 else 0.0
        return out

    def _restore_local_results_locked(self) -> None:
        from pycloud_parallel.controlplane.node.results import _sha256_file

        root = Path(self.result_object_dir or _job_queue_object_dir())
        for job in self._jobs.values():
            for ref_id in job.retired_local_refs:
                self._local_results[ref_id] = root / ref_id
            for ref in [*job.result_chunks, job.final_result_ref]:
                if ref is not None and ref.locator_kind == "job_local":
                    self._local_results[ref.ref_id] = root / ref.ref_id
        for expired in self._cleanup_jobs_locked():
            self._maintenance_executor.submit(self._release_expired_job, expired)

        if self._controlplane_target != "local":
            return
        for job in self._jobs.values():
            if job.status != "SUCCEEDED":
                continue
            refs = [ref for ref in [*job.result_chunks, job.final_result_ref] if ref is not None]
            for ref in refs:
                if ref.locator_kind != "job_local":
                    continue
                path = object_storage_path(root / ref.ref_id, object_id=ref.object_id, fmt=ref.format)
                try:
                    info = path.stat()
                    # Avoid hashing all retained output on each startup. Downloads
                    # always verify content, including files with unchanged mtime.
                    if info.st_size == ref.size_bytes and (
                        (job.finished_at and info.st_mtime <= job.finished_at.timestamp())
                        or "sha256:" + _sha256_file(path) == ref.object_id
                    ):
                        continue
                except FileNotFoundError:
                    pass
                # Publish fresh references after replay. Keep any still readable
                # old references until the job's normal retention cleanup.
                retired = [item.ref_id for item in refs if item.locator_kind == "job_local"]
                self._transition_locked(
                    job, status="WAITING", finished_at=None, results=[], result_chunks=[],
                    final_result=None, final_result_ref=None, final_result_from_rows=False,
                    final_result_preview="", retired_local_refs=job.retired_local_refs + retired,
                    checkpoint=dict(job.checkpoint, phase="rebuilding_results"),
                )
                self._insert_waiting_job_locked(job)
                break

    def start(self, *, controlplane_target: str) -> None:
        with self._lock:
            self._controlplane_target = str(controlplane_target or "").strip()
            self._started = True
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop = False
            if self._store:
                self._restore_local_results_locked()
            self._ref_stop.clear()
            if self._ref_thread is None or not self._ref_thread.is_alive():
                self._ref_thread = threading.Thread(target=self._renew_job_refs, name="jobq-ref-renewal", daemon=True)
                self._ref_thread.start()
            self._thread = threading.Thread(target=self._loop, name="job-queue-scheduler", daemon=True)
            self._thread.start()

    def close(self) -> None:
        with self._cv:
            self._stop = True
            self._started = False
            for state in self._jobs.values():
                if not self._store and state.status == "WAITING":
                    state.cancel_requested = True
                    state.status = "CANCELLED"
                    state.finished_at = state.finished_at or utc_now()
            if self._running_job_id:
                state = self._jobs.get(self._running_job_id)
                if state is not None:
                    if not self._store:
                        state.cancel_requested = True
                    state.cancel_event.set()
            self._cv.notify_all()
        self._ref_stop.set()
        if self._ref_thread is not None:
            self._ref_thread.join()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=None if self._store else 5.0)
        self._thread = None
        with self._lock:
            executor = self._current_executor
            shared_executor = self._shared_pool.executor if self._shared_pool is not None else None
            self._shared_pool = None
            release_states = [] if self._store else list(self._jobs.values())
        self._submit_executor_close(executor)
        if shared_executor is not None and shared_executor is not executor:
            self._submit_executor_close(shared_executor)
        for state in release_states:
            self._release_job_refs(state)
            self._release_result_refs(state)
        _shutdown_executor(self._maintenance_executor, wait=True, cancel_futures=False)
        self._retry_releases()
        if self._store:
            self._store.close()

    def _resolve_requested_task_mode(self, payload: Dict[str, object]) -> str:
        requested_mode = str(payload.get("task_serialization_mode", "") or "").strip()
        effective = resolve_effective_policy(
            self._taskpool_profile,
            requested_mode=requested_mode or _TASKPOOL_SHARED_DEFAULT_MODE,
            context="taskpool_session",
        )
        return effective.resolved_mode

    def _resolve_job_shared_pool_request(self, payload: Dict[str, object]) -> _JobSharedPoolRequest:
        return _JobSharedPoolRequest(
            raw_requested_mode=str(payload.get("task_serialization_mode", "") or "").strip(),
            requested_mode=self._resolve_requested_task_mode(payload),
            reset_pool=bool(payload.get("reset_pool", False)),
            default_worker_count=_default_job_worker_count(),
            default_node_count=_default_job_node_count(
                controlplane_target=self._controlplane_target,
                payload=payload,
            ),
        )

    def _shared_pool_artifact_key(
        self,
        *,
        blob: Optional[bytes] = None,
        artifact_path: str = "",
        runtime: str = "",
        entry_module: str = "",
        entry_callable: str = "",
        package_format: str = "",
        dependency_allowlist: Sequence[str] = (),
        managed_global_names: Sequence[str] = (),
        task_resource_paths: Sequence[str] = (),
    ) -> str:
        if blob is not None:
            code_key = hashlib.sha256(bytes(blob)).hexdigest()
        elif artifact_path:
            code_key = f"path:{str(artifact_path).strip()}"
        else:
            code_key = f"module:{str(entry_module).strip()}"
        return self._artifact_key_from_code_key(
            code_key=code_key,
            runtime=runtime,
            entry_module=entry_module,
            entry_callable=entry_callable,
            package_format=package_format,
            dependency_allowlist=dependency_allowlist,
            managed_global_names=managed_global_names,
            task_resource_paths=task_resource_paths,
        )

    def _artifact_key_from_code_key(
        self,
        *,
        code_key: str,
        runtime: str,
        entry_module: str,
        entry_callable: str,
        package_format: str,
        dependency_allowlist: Sequence[str],
        managed_global_names: Sequence[str],
        task_resource_paths: Sequence[str],
    ) -> str:
        return "|".join(
            [
                str(code_key or "").strip(),
                str(runtime or "").strip(),
                str(entry_module or "").strip(),
                str(entry_callable or "").strip(),
                str(package_format or "").strip(),
                ",".join(sorted(str(item).strip() for item in (dependency_allowlist or ()) if str(item).strip())),
                ",".join(sorted(str(item).strip() for item in (managed_global_names or ()) if str(item).strip())),
                ",".join(sorted(str(item).strip() for item in (task_resource_paths or ()) if str(item).strip())),
            ]
        )

    def _switch_pool_mode_for_job(self, requested_mode: str, *, reset_pool: bool = False) -> None:
        shared = self._shared_pool
        if shared is None:
            raise RuntimeError("shared task pool is not initialized")
        pool = shared.executor
        pending = getattr(pool, "_pending_result_count", lambda: 0)()
        if int(pending or 0) > 0:
            raise RuntimeError("shared task pool still has pending results")
        if reset_pool:
            raise RuntimeError("shared task pool backend does not support reset_pool")
        effective = resolve_effective_policy(
            self._taskpool_profile,
            requested_mode=requested_mode or _TASKPOOL_SHARED_DEFAULT_MODE,
            context="taskpool_session",
        )
        pool._serialization_mode = effective.resolved_mode  # noqa: SLF001
        pool.effective_policy = effective
        pool.globals_digests = {}
        shared.current_mode = effective.resolved_mode
        shared.last_used_at = utc_now()
        logger.info(
            "[JobQueue] shared pool mode switch artifact_key=%s policy_id=%s mode=%s",
            _artifact_key_preview(shared.artifact_key),
            shared.policy_id,
            shared.current_mode,
        )

    def _close_shared_pool_locked(self) -> Any:
        shared = self._shared_pool
        self._shared_pool = None
        if shared is not None:
            logger.info(
                "[JobQueue] shared pool detached artifact_key=%s policy_id=%s mode=%s",
                _artifact_key_preview(shared.artifact_key),
                shared.policy_id,
                shared.current_mode,
            )
        return shared.executor if shared is not None else None

    def _detach_stale_running_locked(self) -> Any:
        current = str(self._running_job_id or "").strip()
        if not current:
            return None
        current_state = self._jobs.get(current)
        if current_state is not None and current_state.status not in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            return None
        executor = self._current_executor
        shared_executor = self._shared_pool.executor if self._shared_pool is not None else None
        self._running_job_id = ""
        self._current_executor = None
        self._cv.notify_all()
        if shared_executor is not None and executor is shared_executor:
            return None
        return executor

    def _ensure_scheduler_thread_locked(self) -> None:
        if self._stop or not self._started or not self._controlplane_target:
            return
        if self._thread is not None and self._thread.is_alive():
            return
        self._thread = threading.Thread(target=self._loop, name="job-queue-scheduler", daemon=True)
        self._thread.start()

    def _shared_pool_idle_expired_locked(self, *, now: datetime) -> bool:
        if self._shared_pool is None:
            return False
        if self._pool_idle_ttl_sec <= 0:
            return False
        return (now - self._shared_pool.last_used_at).total_seconds() >= float(self._pool_idle_ttl_sec)

    def _get_or_create_shared_pool(
        self,
        *,
        artifact_key: str,
        requested_mode: str,
        reset_pool: bool = False,
        create_pool: Any,
    ) -> TaskPool:
        pool_to_close = None
        with self._lock:
            shared = self._shared_pool
            if shared is not None and shared.artifact_key == artifact_key:
                try:
                    self._switch_pool_mode_for_job(requested_mode, reset_pool=reset_pool)
                    shared.last_used_at = utc_now()
                    logger.info(
                        "[JobQueue] shared pool reuse artifact_key=%s policy_id=%s mode=%s",
                        _artifact_key_preview(shared.artifact_key),
                        shared.policy_id,
                        shared.current_mode,
                    )
                    return shared.executor
                except Exception as exc:
                    logger.warning(
                        "job-orch shared pool soft switch failed; rebuilding pool "
                        "artifact_key=%s current_mode=%s requested_mode=%s policy_id=%s reset_pool=%s err=%r",
                        artifact_key,
                        shared.current_mode,
                        requested_mode,
                        shared.policy_id,
                        bool(reset_pool),
                        exc,
                    )
                    pool_to_close = self._close_shared_pool_locked()
            elif shared is not None:
                logger.info(
                    "[JobQueue] shared pool rebuild due to artifact change old=%s new=%s",
                    _artifact_key_preview(shared.artifact_key),
                    _artifact_key_preview(artifact_key),
                )
                pool_to_close = self._close_shared_pool_locked()
        if pool_to_close is not None:
            self._submit_executor_close(pool_to_close)

        pool = create_pool(requested_mode or _TASKPOOL_SHARED_DEFAULT_MODE)
        if not hasattr(pool, "unordered") and hasattr(pool, "imap_unordered"):
            try:
                setattr(pool, "unordered", getattr(pool, "imap_unordered"))
            except Exception:
                pass
        effective = resolve_effective_policy(
            self._taskpool_profile,
            requested_mode=requested_mode or _TASKPOOL_SHARED_DEFAULT_MODE,
            context="taskpool_session",
        )
        pool._serialization_mode = effective.resolved_mode  # noqa: SLF001
        pool.effective_policy = effective
        with self._lock:
            self._shared_pool = _SharedPoolState(
                executor=pool,
                artifact_key=artifact_key,
                policy_id=self._taskpool_policy_id,
                current_mode=effective.resolved_mode,
                last_used_at=utc_now(),
            )
        logger.info(
            "[JobQueue] shared pool create artifact_key=%s policy_id=%s mode=%s",
            _artifact_key_preview(artifact_key),
            self._taskpool_policy_id,
            effective.resolved_mode,
        )
        return pool

    def _record_pool_prepare_timing_locked(
        self,
        *,
        state: Optional[JobState],
        action: str,
        pool_prepare_ms: float,
    ) -> None:
        if state is None:
            return
        state.timing["pool_action"] = action
        state.timing["pool_prepare_ms"] = pool_prepare_ms
        state.timing["executor_create_ms"] = pool_prepare_ms if action == "create" else 0.0
        state.timing["executor_rebuild_ms"] = pool_prepare_ms if action == "rebuild" else 0.0
        state.timing["executor_create_count"] = 1 if action == "create" else 0
        state.timing["executor_rebuild_count"] = 1 if action == "rebuild" else 0
        state.timing["pool_reuse_count"] = 1 if action == "reuse" else 0

    def _prepare_shared_pool_for_job(
        self,
        *,
        job_id: str,
        job_id_snapshot: str,
        artifact_key: str,
        requested_mode: str,
        reset_pool: bool,
        create_pool: Any,
    ) -> TaskPool:
        with self._lock:
            shared_before = self._shared_pool.executor if self._shared_pool is not None else None
        pool_prepare_started = time.monotonic()
        executor = self._get_or_create_shared_pool(
            artifact_key=artifact_key,
            requested_mode=requested_mode,
            reset_pool=reset_pool,
            create_pool=create_pool,
        )
        pool_prepare_ms = _ms(time.monotonic() - pool_prepare_started)
        executor._job_id = job_id_snapshot  # noqa: SLF001
        action = "reuse" if shared_before is not None and shared_before is executor else ("rebuild" if shared_before is not None else "create")
        with self._lock:
            self._current_executor = executor
            self._record_pool_prepare_timing_locked(
                state=self._jobs.get(job_id),
                action=action,
                pool_prepare_ms=pool_prepare_ms,
            )
        return executor

    def _fanout_job_update_globals(
        self,
        *,
        job_id: str,
        job_id_snapshot: str,
        executor: Any,
        prepared_update_globals: Dict[str, object],
        phase_log: bool,
    ) -> float:
        if not prepared_update_globals:
            return 0.0
        warmup_started = time.monotonic()
        with self._lock:
            current_state = self._jobs.get(job_id)
            if current_state is not None:
                current_state.checkpoint["phase"] = "fanout_globals"
        if phase_log:
            logger.info(
                "[JobQueue] phase=fanout_globals job_id=%s key_count=%d",
                job_id_snapshot,
                len(prepared_update_globals),
            )
        else:
            logger.info(
                "[JobQueue] update_globals job_id=%s key_count=%d",
                job_id_snapshot,
                len(prepared_update_globals),
            )
        executor.update_globals(dict(prepared_update_globals))
        warmup_ms = _ms(time.monotonic() - warmup_started)
        with self._lock:
            current_state = self._jobs.get(job_id)
            if current_state is not None:
                current_state.timing["warmup_ms"] = warmup_ms
                current_state.timing["fanout_globals_ms"] = warmup_ms
        if phase_log:
            logger.info(
                "[JobQueue] phase=fanout_globals_done job_id=%s key_count=%d",
                job_id_snapshot,
                len(prepared_update_globals),
            )
        return warmup_ms

    def _build_hook_job_task_pool_spec(
        self,
        *,
        payload: Dict[str, object],
        client_id: str,
        job_id_snapshot: str,
        pool_request: _JobSharedPoolRequest,
        blob: Optional[bytes],
        package_format: str,
        entry_module: str,
        task_entry_callable: str,
        task_resource_paths: Sequence[str],
        effective_managed_global_names: Sequence[str],
    ) -> _JobTaskPoolSpec:
        is_local_module_import = _is_local_module_import_job(
            payload,
            controlplane_target=self._controlplane_target,
        )
        artifact_key = self._shared_pool_artifact_key(
            blob=None if is_local_module_import else blob,
            artifact_path=(
                f"module_import:{str(payload.get('source_root', '') or '').strip()}:{entry_module}"
                if is_local_module_import
                else ""
            ),
            runtime=str(payload.get("runtime", "py3") or "py3"),
            entry_module=entry_module,
            entry_callable=task_entry_callable,
            package_format=package_format,
            dependency_allowlist=list(payload.get("dependency_allowlist") or ()),
            managed_global_names=effective_managed_global_names,
            task_resource_paths=task_resource_paths,
        )

        def _create_pool(mode: str) -> TaskPool:
            dependency_allowlist = list(payload.get("dependency_allowlist") or ())
            task_pool_kwargs = {
                "target": self._controlplane_target,
                "job_id": job_id_snapshot,
                "owner_client_id": client_id,
                "pool_name": str(payload.get("pool_name", "") or f"job-pool-{job_id_snapshot}"),
                "runtime": str(payload.get("runtime", "py3") or "py3"),
                "serialization_mode": pool_request.raw_requested_mode or "",
                "policy_id": self._taskpool_policy_id,
                "deps": ArtifactDeps.allow_install(dependency_allowlist) if dependency_allowlist else None,
                "managed_global_names": list(effective_managed_global_names or ()),
                "worker_count": max(1, int(payload.get("pool_worker_count", payload.get("worker_count", pool_request.default_worker_count)) or pool_request.default_worker_count)),
                "heartbeat_timeout_sec": get_taskpool_heartbeat_timeout_sec(
                    int(payload.get("pool_heartbeat_timeout_sec", 0) or 0)
                ),
                "idle_ttl_sec": max(0, int(payload.get("pool_idle_ttl_sec", 0) or 0)),
                "healthy_only": bool(payload.get("healthy_only", True)),
                "tags": list(payload.get("tags") or ()),
                "node_ids": list(payload.get("node_ids") or ()),
                "node_count": max(0, int(payload.get("pool_node_count", payload.get("node_count", pool_request.default_node_count) or pool_request.default_node_count) or 0)),
                "node_limit": int(payload.get("node_limit", 100) or 100),
                "timeout_sec": float(payload.get("timeout_sec", 10.0) or 10.0),
                "api_token": self._api_token,
            }
            if task_resource_paths:
                task_pool_kwargs["resource_paths"] = list(task_resource_paths)
            if str(self._controlplane_target or "").strip().lower() == "local":
                task_pool_kwargs["node_count"] = 0
            if is_local_module_import:
                task_pool_kwargs.update(
                    source=entry_module,
                    entry_module=entry_module,
                    entry_callable=task_entry_callable,
                )
                return _create_job_task_pool(**task_pool_kwargs)
            task_pool_kwargs.update(
                source=blob,
                entry_module=entry_module,
                entry_callable=task_entry_callable,
                package_format=package_format,
            )
            return _create_job_task_pool(**task_pool_kwargs)

        return _JobTaskPoolSpec(artifact_key=artifact_key, create_pool=_create_pool)

    def submit_job(self, payload: Dict[str, object], *, auth_token: str = "") -> JobState:
        raw_payload = dict(payload or {})
        normalized_payload = normalize_inbound_payload(
            raw_payload,
            object_dir=str(_job_queue_object_dir()),
            policy=get_payload_policy("job_submit"),
            resolve_object_refs=lambda value: value,
        )
        if not isinstance(normalized_payload, dict):
            raise ValueError("job payload must resolve to a dict")
        if any(str(normalized_payload.get(field, "") or "").strip() for field in ("policy_id", "taskpool_policy_id")):
            raise ValueError(
                "job submit policy_id/taskpool_policy_id is not supported; policy is owned by startup node/deployment"
            )
        if not _uses_job_hooks(normalized_payload):
            raise ValueError(
                "job submit requires hook mode; use JobQueue.submit(source=...) "
                "or provide job_mode='hooks' with task_generator_callable"
            )
        for field_name in ("submit_timeout_sec", "result_timeout_sec"):
            if field_name in normalized_payload:
                seconds = float(normalized_payload[field_name])
                if not math.isfinite(seconds) or seconds <= 0:
                    raise ValueError(f"{field_name} must be finite and positive")
        if "retry_on_result_timeout" in normalized_payload and not isinstance(normalized_payload["retry_on_result_timeout"], bool):
            raise ValueError("retry_on_result_timeout must be a boolean")
        if "staging_ttl_sec" in normalized_payload:
            normalized_payload["staging_ttl_sec"] = int(normalized_payload["staging_ttl_sec"] or 0)
        _validate_delayed_resolve_refs(normalized_payload)
        explicit_id = str(normalized_payload.get("job_id", "") or "").strip()
        digest = _submission_digest(normalized_payload) if explicit_id else ""
        job_id = explicit_id or f"jobq-{uuid.uuid4().hex}"
        client_id = str(normalized_payload.get("client_id", "") or "").strip() or f"job-client-{uuid.uuid4().hex[:8]}"
        priority = max(0, int(normalized_payload.get("priority", 0) or 0))
        owner_token_digest = _auth_token_digest(auth_token)
        submitted_at = utc_now()
        owner_token_expires_at = submitted_at + timedelta(seconds=_job_auth_ttl_sec()) if owner_token_digest else None
        staged_ref_ids = _collect_payload_data_ref_ids(normalized_payload)
        executor_to_close = None
        with self._cv:
            existing = self._jobs.get(job_id)
            if existing is not None:
                # A replay can bring fresh staging leases for identical content.
                self._pending_releases.update(
                    ref_id for ref_id in staged_ref_ids
                    if ref_id.startswith("job-input-") and ref_id not in self._input_users
                )
                if existing.owner_token_digest != owner_token_digest or existing.submission_digest != digest:
                    raise JobConflictError("job_id already exists with different owner or payload")
                # If staging moved, a queued job must use the newly confirmed location.
                if existing.status == "WAITING" and normalized_payload.get("blob_control_addr"):
                    existing.payload["blob_ref"] = normalized_payload.get("blob_ref")
                    existing.payload["blob_control_addr"] = normalized_payload["blob_control_addr"]
                    if self._store:
                        self._store.update_request(existing)
                return existing
            if any(ref in self._releasing_refs or ref in self._pending_releases for ref in staged_ref_ids):
                raise JobConflictError("input reference is being released, stage the input again with a new ref_id")
            executor_to_close = self._detach_stale_running_locked()
            self._enqueue_seq += 1
            enqueue_seq = self._enqueue_seq
            state = JobState(
                job_id=job_id,
                client_id=client_id,
                priority=priority,
                status="WAITING",
                submitted_at=submitted_at,
                code_version=str(normalized_payload.get("code_version", "") or "").strip(),
                entry_module=str(normalized_payload.get("entry_module", "") or "").strip(),
                entry_callable=str(normalized_payload.get("entry_callable", "") or "run").strip() or "run",
                payload=dict(normalized_payload),
                enqueue_seq=enqueue_seq,
                submission_digest=digest,
                owner_token_digest=owner_token_digest,
                owner_token_expires_at=owner_token_expires_at,
                staged_ref_ids=staged_ref_ids,
                last_ref_touch_at=submitted_at if staged_ref_ids else None,
                payload_schema_version=2 if staged_ref_ids else 1,
            )
            state.error_preview = ""
            state.final_result_preview = ""
            if self._store:
                self._store.submit(state)
            self._jobs[job_id] = state
            for ref_id in staged_ref_ids:
                self._input_users[ref_id] = self._input_users.get(ref_id, 0) + 1
            state._timing_marks["submitted_at_monotonic"] = time.monotonic()
            self._insert_waiting_job_locked(state)
            self._invalidate_summary_locked()
            self._ensure_scheduler_thread_locked()
            self._cv.notify_all()
        logger.info(
            "[JobQueue] submit job_id=%s client_id=%s status=%s entry_module=%s entry_callable=%s job_mode=%s task_mode=%s reset_pool=%s priority=%s",
            job_id,
            client_id,
            state.status,
            state.entry_module,
            state.entry_callable,
            str(normalized_payload.get("job_mode", "") or ""),
            str(normalized_payload.get("task_serialization_mode", "") or ""),
            bool(normalized_payload.get("reset_pool", False)),
            priority,
        )
        self._submit_executor_close(executor_to_close)
        return state

    def _refresh_job_connections_locked(self) -> None:
        job = self._jobs.get(self._running_job_id)
        counts = getattr(self._current_executor, "_connection_counts", None)
        if not callable(counts) or job is None or job.status != "RUNNING":
            return
        if job.checkpoint.get("phase") not in {"running_tasks", "reconnecting"}:
            return
        active, target = counts()
        job.checkpoint.update(
            active_nodes=active, target_nodes=target,
            phase="reconnecting" if not active else "running_tasks",
        )

    def get_job(self, job_id: str) -> Optional[JobState]:
        with self._lock:
            executor_to_close = self._detach_stale_running_locked()
            self._refresh_job_connections_locked()
            if any(item.status == "WAITING" and not item.cancel_requested for item in self._jobs.values()):
                self._ensure_scheduler_thread_locked()
            state = self._jobs.get(str(job_id or "").strip())
        self._submit_executor_close(executor_to_close)
        return state

    def summary(self, *, recent_limit: int = 5, waiting_limit: int = 50) -> Dict[str, object]:
        with self._lock:
            executor_to_close = self._detach_stale_running_locked()
            self._refresh_job_connections_locked()
            if any(item.status == "WAITING" and not item.cancel_requested for item in self._jobs.values()):
                self._ensure_scheduler_thread_locked()
            if (
                self._summary_cache is not None
                and (time.monotonic() - self._summary_cache_built_at_monotonic) <= self._summary_cache_ttl_sec
            ):
                cached = dict(self._summary_cache)
                self._submit_executor_close(executor_to_close)
                return cached
            jobs = list(self._jobs.values())
            current = str(self._running_job_id or "").strip()
            current_state = self._jobs.get(current) if current else None
            waiting_order = list(self._waiting_order)
            current_job_status = str(current_state.status) if current_state is not None else ""
            current_job_phase = str(((current_state.checkpoint or {}).get("phase", "") if current_state is not None else "") or "")
            current_job_timing = dict(current_state.timing or {}) if current_state is not None else {}
            current_checkpoint = dict(current_state.checkpoint or {}) if current_state is not None else {}
            aggregate_timing = self._aggregate_job_timing_locked(jobs)
            cache_revision = self._summary_cache_revision
        self._submit_executor_close(executor_to_close)
        waiting = sum(1 for item in jobs if item.status == "WAITING" and not item.cancel_requested)
        running = sum(1 for item in jobs if item.status == "RUNNING")
        succeeded = sum(1 for item in jobs if item.status == "SUCCEEDED")
        failed = sum(1 for item in jobs if item.status == "FAILED")
        cancelled = sum(1 for item in jobs if item.status == "CANCELLED")
        recent_jobs = sorted(
            jobs,
            key=lambda item: (
                (item.finished_at or item.started_at or item.submitted_at).timestamp(),
                item.submitted_at.timestamp(),
                item.job_id,
            ),
            reverse=True,
        )[: max(0, int(recent_limit or 0))]
        waiting_jobs: List[Dict[str, object]] = []
        job_map = {item.job_id: item for item in jobs}
        for position, job_id in enumerate(waiting_order[: max(0, int(waiting_limit or 0))], start=1):
            item = job_map.get(job_id)
            if item is None or item.status != "WAITING" or item.cancel_requested:
                continue
            waiting_jobs.append(
                {
                    "job_id": str(item.job_id or ""),
                    "priority": int(item.priority or 0),
                    "submitted_at": item.submitted_at.isoformat(),
                    "position": position,
                }
            )
        summary_payload = {
            "job_count": len(jobs),
            "waiting": waiting,
            "running": running,
            "succeeded": succeeded,
            "failed": failed,
            "cancelled": cancelled,
            "terminal": succeeded + failed + cancelled,
            "current_job_id": current,
            "current_job_status": current_job_status,
            "current_job_phase": current_job_phase,
            "current_checkpoint": current_checkpoint,
            "current_job_timing": current_job_timing,
            "recent_jobs": [
                {
                    "job_id": str(item.job_id or ""),
                    "status": str(item.status or ""),
                    "submitted_at": item.submitted_at.isoformat(),
                    "finished_at": item.finished_at.isoformat() if item.finished_at else "",
                    "final_result_preview": str(item.final_result_preview or ""),
                    "error_preview": str(item.error_preview or ""),
                    "timing": dict(item.timing or {}),
                }
                for item in recent_jobs
            ],
            "waiting_jobs": waiting_jobs,
            "timing": aggregate_timing,
        }
        with self._lock:
            if cache_revision == self._summary_cache_revision:
                self._summary_cache = dict(summary_payload)
                self._summary_cache_built_at_monotonic = time.monotonic()
        return summary_payload

    def cancel_job(self, job_id: str, *, auth_token: str = "") -> Optional[JobState]:
        normalized = str(job_id or "").strip()
        release_state: Optional[JobState] = None
        with self._cv:
            state = self._jobs.get(normalized)
            if state is None:
                return None
            if state.owner_token_digest:
                expires_at = state.owner_token_expires_at
                if expires_at is not None and utc_now() > expires_at:
                    raise PermissionError("cancel auth expired")
                provided_digest = _auth_token_digest(auth_token)
                if not provided_digest or provided_digest != state.owner_token_digest:
                    raise PermissionError("cancel auth failed")
            if state.status == "WAITING":
                self._transition_locked(state, status="CANCELLED", finished_at=utc_now(), cancel_requested=True)
                self._refresh_job_previews_locked(normalized)
                self._remove_waiting_job_locked(state.job_id)
                release_state = state
            elif state.status == "RUNNING":
                self._transition_locked(state, cancel_requested=True)
                # The imap owner is the only thread allowed to mutate its pending tasks.
                state.cancel_event.set()
                self._cv.notify_all()
                return state
            else:
                return state
        if release_state is not None:
            self._release_job_refs(release_state)
            return self.get_job(normalized)
        return None

    def _pick_next_job_locked(self) -> Optional[JobState]:
        self._prune_waiting_order_locked()
        for job_id in self._waiting_order:
            job = self._jobs.get(job_id)
            if job is None or job.status != "WAITING" or job.cancel_requested:
                continue
            return job
        waiting = [job for job in self._jobs.values() if job.status == "WAITING" and not job.cancel_requested]
        if not waiting:
            return None
        waiting.sort(key=self._waiting_key)
        self._max_waiting_key = self._waiting_key(waiting[-1])
        self._waiting_order = [item.job_id for item in waiting]
        return waiting[0]

    def reorder_job(self, job_id: str, *, direction: str) -> Optional[JobState]:
        normalized = str(job_id or "").strip()
        move = str(direction or "").strip().lower()
        with self._cv:
            state = self._jobs.get(normalized)
            if state is None or state.status != "WAITING" or state.cancel_requested:
                return state
            self._prune_waiting_order_locked()
            if normalized not in self._waiting_order:
                self._insert_waiting_job_locked(state)
            order = list(self._waiting_order)
            idx = order.index(normalized)
            if move == "up" and idx > 0:
                order[idx - 1], order[idx] = order[idx], order[idx - 1]
            elif move == "down" and idx < len(order) - 1:
                order[idx + 1], order[idx] = order[idx], order[idx + 1]
            elif move not in {"up", "down"}:
                raise ValueError("direction must be 'up' or 'down'")
            if self._store:
                self._store.reorder(order)
            self._waiting_order = order
            self._invalidate_summary_locked()
            self._cv.notify_all()
            return state

    def _remove_waiting_job_locked(self, job_id: str) -> None:
        normalized = str(job_id or "").strip()
        if not normalized:
            return
        self._waiting_order = [item for item in self._waiting_order if item != normalized]

    def _prune_waiting_order_locked(self) -> None:
        seen: set[str] = set()
        kept: List[str] = []
        for job_id in self._waiting_order:
            if job_id in seen:
                continue
            seen.add(job_id)
            state = self._jobs.get(job_id)
            if state is None or state.status != "WAITING" or state.cancel_requested:
                continue
            kept.append(job_id)
        self._waiting_order = kept

    @staticmethod
    def _waiting_key(state: JobState) -> tuple:
        return (-state.priority, state.submitted_at.timestamp(), state.enqueue_seq, state.job_id)

    def _insert_waiting_job_locked(self, state: JobState) -> None:
        key = self._waiting_key(state)
        # An upper bound stays valid even when the operator moves jobs out of priority order.
        if not self._waiting_order or (self._max_waiting_key is not None and key >= self._max_waiting_key):
            self._waiting_order.append(state.job_id)
            self._max_waiting_key = key
            return
        for idx, job_id in enumerate(self._waiting_order):
            if key < self._waiting_key(self._jobs[job_id]):
                self._waiting_order.insert(idx, state.job_id)
                return
        self._waiting_order.append(state.job_id)

    def _cleanup_jobs_locked(self) -> List[JobState]:
        if self._retention_sec <= 0:
            return []
        now = utc_now()
        expired = []
        for job_id, state in self._jobs.items():
            if job_id == self._running_job_id:
                continue
            if state.status not in ("SUCCEEDED", "FAILED", "CANCELLED"):
                continue
            finished_at = state.finished_at or state.submitted_at
            if (now - finished_at).total_seconds() > self._retention_sec:
                expired.append(job_id)
        released: List[JobState] = []
        for job_id in expired:
            if self._store:
                directory = self._store.delete(job_id)
                self._maintenance_executor.submit(shutil.rmtree, directory, True)
            self._remove_waiting_job_locked(job_id)
            state = self._jobs.pop(job_id, None)
            if state is not None:
                released.append(state)
        if released:
            self._invalidate_summary_locked()
        return released

    def _job_ref_touch_interval_sec(self, state: JobState) -> float:
        ttl_sec = max(
            1,
            get_job_staged_ref_ttl_sec(int((state.payload or {}).get("staging_ttl_sec", 0) or 0)),
        )
        return min(float(ttl_sec) / 3.0, 300.0)

    def _jobs_needing_ref_touch_locked(self, *, now: datetime) -> List[JobState]:
        out: List[JobState] = []
        for state in self._jobs.values():
            if state.status not in {"WAITING", "RUNNING"} or state.cancel_requested:
                continue
            if not state.staged_ref_ids:
                continue
            last_touch = state.last_ref_touch_at or state.submitted_at
            if (now - last_touch).total_seconds() >= self._job_ref_touch_interval_sec(state):
                out.append(state)
        return out

    def _job_ref_snapshot(self, state: Optional[JobState]) -> tuple[str, List[str]]:
        if state is None:
            return "", []
        return (
            str(state.job_id or "").strip(),
            [str(ref_id).strip() for ref_id in list(state.staged_ref_ids or ()) if str(ref_id).strip()],
        )

    def _touch_refs_for_job(
        self,
        *,
        job_id: str,
        ref_ids: Sequence[str],
        invalidate_summary: bool,
    ) -> None:
        snapshot = [str(ref_id).strip() for ref_id in list(ref_ids or ()) if str(ref_id).strip()]
        if not self._controlplane_target or not snapshot:
            return
        client = DataRegistryClient(self._controlplane_target, timeout_sec=5.0, infocenter_token=os.getenv("PYCLOUD_INFOCENTER_TOKEN", ""))
        all_touched = True
        for ref_id in snapshot:
            if self._ref_stop.is_set():
                return
            try:
                client.touch(ref_id)
            except Exception:
                all_touched = False
        if all_touched:
            with self._lock:
                current = self._jobs.get(str(job_id or "").strip())
                if current is not None:
                    current.last_ref_touch_at = utc_now()
                    if invalidate_summary:
                        self._invalidate_summary_locked()

    def _release_ids(self, ref_ids: Sequence[str]) -> None:
        if not ref_ids:
            return
        for ref_id in ref_ids:
            # A submit can reacquire a lease between dropping its last user and
            # starting this RPC. Reserve the lease under the same lock as submit.
            with self._lock:
                if ref_id in self._input_users or ref_id in self._releasing_refs:
                    continue
                self._pending_releases.discard(ref_id)
                self._releasing_refs.add(ref_id)
            try:
                if self._controlplane_target in ("", "local"):
                    with self._lock:
                        directory = self._local_results.get(ref_id)
                    if directory is not None:
                        with contextlib.suppress(FileNotFoundError):
                            shutil.rmtree(directory)
                        with self._lock:
                            self._local_results.pop(ref_id, None)
                else:
                    registry = DataRegistryClient(
                        self._controlplane_target, timeout_sec=5.0,
                        infocenter_token=os.getenv("PYCLOUD_INFOCENTER_TOKEN", ""),
                    )
                    registry.release(ref_id)
            except Exception:
                with self._lock:
                    self._pending_releases.add(ref_id)
                logger.warning("job reference release deferred ref_id=%s", ref_id, exc_info=True)
            finally:
                with self._lock:
                    self._releasing_refs.discard(ref_id)

    def _retry_releases(self) -> None:
        with self._lock:
            # A timeout leaves the remote outcome unknown. Keep the lease
            # reserved until its retry takes ownership under the same lock.
            pending = list(self._pending_releases)
        self._release_ids(pending)

    def _release_result_refs(self, state: JobState) -> None:
        refs = [*state.retired_local_refs, *(ref.ref_id for ref in state.result_chunks)]
        if state.final_result_ref is not None:
            refs.append(state.final_result_ref.ref_id)
        self._release_ids(refs)

    def _release_job_refs(self, state: JobState) -> None:
        with self._lock:
            if not state.staged_ref_ids:
                return
            # Legacy clients and explicitly supplied DataRefs can share a lease.
            release = []
            for ref_id in state.staged_ref_ids:
                users = self._input_users.get(ref_id, 1)
                if users > 1:
                    self._input_users[ref_id] = users - 1
                else:
                    self._input_users.pop(ref_id, None)
                    release.append(ref_id)
            state.staged_ref_ids = []
            self._invalidate_summary_locked()
        self._release_ids(release)

    def _release_expired_job(self, state: JobState) -> None:
        self._release_job_refs(state)
        self._release_result_refs(state)

    def _touch_job_refs_snapshot(self, *, job_id: str, ref_ids: Sequence[str]) -> None:
        self._touch_refs_for_job(job_id=job_id, ref_ids=ref_ids, invalidate_summary=False)

    def _renew_job_refs(self) -> None:
        maintenance_at = time.monotonic() + 5
        retry = None
        while not self._ref_stop.wait(0.25):
            if time.monotonic() >= maintenance_at:
                with self._lock:
                    try:
                        expired_jobs = self._cleanup_jobs_locked()
                    except (sqlite3.OperationalError, OSError):
                        logger.warning("job cleanup deferred", exc_info=True)
                        expired_jobs = []
                    pending = bool(self._pending_releases)
                for expired in expired_jobs:
                    self._maintenance_executor.submit(self._release_expired_job, expired)
                if pending and (retry is None or retry.done()):
                    retry = self._maintenance_executor.submit(self._retry_releases)
                maintenance_at = time.monotonic() + 5
            with self._lock:
                snapshots = [
                    self._job_ref_snapshot(state)
                    for state in self._jobs_needing_ref_touch_locked(now=utc_now())
                ]
            for job_id, ref_ids in snapshots:
                if self._ref_stop.is_set():
                    return
                self._touch_job_refs_snapshot(job_id=job_id, ref_ids=ref_ids)

    def _loop(self) -> None:
        while True:
            next_job: Optional[JobState] = None
            shared_pool_to_close: Any = None
            with self._cv:
                while not self._stop and self._running_job_id:
                    current_state = self._jobs.get(self._running_job_id)
                    if current_state is None or current_state.status in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                        if self._shared_pool is not None:
                            self._shared_pool.last_used_at = utc_now()
                        self._running_job_id = ""
                        self._current_executor = None
                        self._invalidate_summary_locked()
                        self._cv.notify_all()
                        break
                    self._cv.wait(timeout=0.1)
                if self._stop:
                    return
                next_job = self._pick_next_job_locked()
                if next_job is None:
                    if not self._running_job_id and self._shared_pool_idle_expired_locked(now=utc_now()):
                        if self._shared_pool is not None:
                            logger.info(
                                "[JobQueue] shared pool idle expiry artifact_key=%s idle_ttl_sec=%s",
                                _artifact_key_preview(self._shared_pool.artifact_key),
                                self._pool_idle_ttl_sec,
                            )
                        shared_pool_to_close = self._close_shared_pool_locked()
                    self._cv.wait(timeout=0.1)
                else:
                    if not self._transition_locked(
                        next_job, scheduler=True, status="RUNNING", started_at=utc_now(),
                        checkpoint=dict(next_job.checkpoint or {}, phase="preparing"),
                    ):
                        continue
                    submitted_mark = next_job._timing_marks.get("submitted_at_monotonic")
                    if submitted_mark is not None:
                        next_job.timing["queue_wait_ms"] = _ms(time.monotonic() - submitted_mark)
                    self._remove_waiting_job_locked(next_job.job_id)
                    self._running_job_id = next_job.job_id
                    logger.info(
                        "[JobQueue] start job_id=%s client_id=%s entry_module=%s job_mode=%s",
                        next_job.job_id,
                        next_job.client_id,
                        next_job.entry_module,
                        str(next_job.payload.get("job_mode", "") or ""),
                    )
            self._submit_executor_close(shared_pool_to_close)
            if next_job is None:
                continue
            cancelled_pool = None
            try:
                self._run_job(next_job.job_id)
            except Exception as exc:
                logger.exception("job dispatch failed job_id=%s", next_job.job_id)
                with self._lock:
                    if next_job.status == "RUNNING":
                        self._finish_interrupted_job_locked(next_job, exc)
            finally:
                with self._cv:
                    if next_job.cancel_requested and self._shared_pool is not None:
                        # Node cancellation marks running work. Retire this pool so
                        # unfinished workers cannot carry over into the next job.
                        if self._shared_pool.executor is self._current_executor or getattr(
                            self._shared_pool.executor, "job_id", ""
                        ) == next_job.job_id:
                            cancelled_pool = self._close_shared_pool_locked()
                    if self._shared_pool is not None:
                        self._shared_pool.last_used_at = utc_now()
                    self._running_job_id = ""
                    self._current_executor = None
                    self._invalidate_summary_locked()
                    self._cv.notify_all()
            self._submit_executor_close(cancelled_pool)
            if next_job.staged_ref_ids:
                with self._lock:
                    # close() drains the remaining leases after stopping dispatch.
                    if not self._stop:
                        self._maintenance_executor.submit(self._release_job_refs, next_job)

    def _finish_interrupted_job_locked(self, state: JobState, error: Exception) -> None:
        if self._jobs.get(state.job_id) is not state:
            return
        if self._store and self._stop and not state.cancel_requested:
            # Administrative stop interrupts the pool but keeps the checkpoint.
            return
        message = "" if state.cancel_requested else str(error)
        self._job_timing_finalize_locked(state.job_id)
        self._transition_locked(
            state, scheduler=True, status="CANCELLED" if state.cancel_requested else "FAILED",
            error=message, error_preview=_preview_job_value(message), finished_at=utc_now(),
        )

    def _run_job(self, job_id: str) -> None:
        with self._lock:
            state = self._jobs.get(job_id)
            if state is None:
                return
            payload = dict(state.payload)
            client_id = state.client_id
            job_id_snapshot = state.job_id

        try:
            with self._lock:
                state = self._jobs.get(job_id)
                if state is not None:
                    state.checkpoint["phase"] = "resolving_refs"
                    self._job_timing_mark_locked(job_id, "resolve_refs")
            snapshot = self._store.snapshot(job_id) if self._store else None
            resolved_payload = snapshot["payload"] if snapshot is not None else _resolve_payload_data_refs(
                payload,
                registry_target=self._controlplane_target,
                timeout_sec=float(payload.get("timeout_sec", 10.0) or 10.0),
            )
            if isinstance(resolved_payload, dict):
                payload = dict(resolved_payload)
            with self._lock:
                state = self._jobs.get(job_id)
                if state is not None:
                    self._job_timing_finish_locked(job_id, "resolve_refs", "resolve_refs_ms")
                    state.checkpoint["phase"] = "selecting_nodes"
        except Exception as exc:
            with self._lock:
                state = self._jobs.get(job_id)
                if state is not None:
                    self._job_timing_finish_locked(job_id, "resolve_refs", "resolve_refs_ms")
                    self._finish_interrupted_job_locked(state, exc)
            return

        if _uses_job_hooks(payload):
            self._run_job_with_hooks(
                job_id=job_id,
                payload=payload,
                client_id=client_id,
                job_id_snapshot=job_id_snapshot,
                snapshot=snapshot,
            )
            return
        with self._lock:
            state = self._jobs.get(job_id)
            if state is not None:
                self._finish_interrupted_job_locked(state, ValueError("job submit requires hook mode"))

    def _publish_result_file(self, path: Path, fmt: str, *, timeout_sec: float) -> DataRef:
        from pycloud_parallel.controlplane.node.results import _commit_result_file
        from pycloud_parallel.controlplane.data_store import DataStore
        from pycloud_parallel.execution.support import (
            _replicas_for_uploaded_ref, _select_job_staging_clients, _upload_file_via_clients,
        )

        if self._controlplane_target in ("", "local"):
            ref_id = f"job-result-{uuid.uuid4().hex}"
            root = Path(self.result_object_dir or _job_queue_object_dir()) / ref_id
            try:
                artifact = _commit_result_file(
                    path, object_dir=str(root), fmt=fmt, size_bytes=path.stat().st_size,
                    materialize_as="json", copy_source=True,
                )
                ref = DataStore(str(root)).result_ref_from_stored_artifact(artifact)
            except Exception:
                shutil.rmtree(root, ignore_errors=True)
                raise
            with self._lock:
                self._local_results[ref_id] = root
            return replace(ref, ref_id=ref_id, locator_kind="job_local")
        target = self._controlplane_target
        clients, replicas = _select_job_staging_clients(target=target, runtime="py3", timeout_sec=timeout_sec, replica_count=0)
        with contextlib.ExitStack() as stack:
            for client in clients:
                stack.callback(client.close)
            uploaded = _upload_file_via_clients(
                clients, str(path), fmt=fmt, chunk_size=OBJECT_CHUNK_SIZE_BYTES,
                materialize_as="json", no_clients_msg="no node available to store job result",
            )
            # The job's retention lease is independent of input references to identical content.
            ref = DataRef(ref_id=f"job-result-{uuid.uuid4().hex}", storage_id=uploaded.object_id,
                          logical_type="json", format=fmt, size_bytes=uploaded.size_bytes,
                          materialize_as="json", locator_kind="controlplane", locator_token=target)
            registry = DataRegistryClient(target, timeout_sec=timeout_sec, infocenter_token=os.getenv("PYCLOUD_INFOCENTER_TOKEN", ""))
            try:
                registry.register(
                    ref, replicas=_replicas_for_uploaded_ref(uploaded, replicas),
                    ttl_sec=max(self._retention_sec * 2, get_job_staged_ref_ttl_sec()),
                    locator_kind="controlplane", locator_token=target,
                )
            except Exception:
                self._release_ids([ref.ref_id])
                raise
            return ref

    def _run_job_with_hooks(
        self,
        *,
        job_id: str,
        payload: Dict[str, object],
        client_id: str,
        job_id_snapshot: str,
        snapshot: Optional[dict] = None,
    ) -> None:
        with self._lock:
            job = self._jobs[job_id]
        is_local_module_import = _is_local_module_import_job(
            payload,
            controlplane_target=self._controlplane_target,
        )
        blob: Optional[bytes] = None
        if snapshot is not None:
            blob = snapshot["blob"]
        elif not is_local_module_import:
            blob = _resolve_job_blob_bytes(
                payload,
                b64_key="blob_b64",
                ref_key="blob_ref",
                control_addr_key="blob_control_addr",
            )
        if not is_local_module_import and not blob:
            with self._lock:
                self._finish_interrupted_job_locked(job, ValueError("job hook mode requires blob_b64/blob_ref"))
            return

        package_format = str(payload.get("package_format", "py") or "py").strip() or "py"
        entry_module = str(payload.get("entry_module", "") or "").strip()
        task_entry_callable = str(payload.get("entry_callable", "run") or "run").strip() or "run"
        raw_task_generator = payload.get("task_generator_callable", "task_generator")
        task_resource_paths = [str(item).strip() for item in list(payload.get("task_resource_paths") or ()) if str(item).strip()]
        handle_result_callable = (
            str(payload.get("handle_result_callable", "") or "").strip()
        )
        finalize_callable = str(payload.get("finalize_callable", "") or "").strip()
        raw_job_payload = payload.get("job_payload")
        raw_update_globals = payload.get("update_globals")

        tmp_path: Optional[Path] = None
        executor: Optional[Any] = None
        module = None
        task_entry = None
        task_generator = None
        handle_result = None
        finalize = None
        produced = None
        stream = None
        result_files = contextlib.ExitStack()
        unpublished_ids = []
        import_path_context = _job_module_import_path(payload.get("source_root")) if is_local_module_import else contextlib.nullcontext()
        try:
            import_path_context.__enter__()
            logger.info(
                "[JobQueue] run job_id=%s mode=hooks entry_module=%s",
                job_id_snapshot,
                entry_module,
            )
            if is_local_module_import:
                if not entry_module:
                    raise RuntimeError("local module_import job requires entry_module")
                module = importlib.import_module(entry_module)
                if self._store:
                    module_hash = hashlib.sha256(Path(module.__file__).read_bytes()).hexdigest()
                    if snapshot is not None and module_hash != snapshot["module_hash"]:
                        raise RuntimeError("local job module changed since checkpoint")
            else:
                fd, tmp_name = tempfile.mkstemp(prefix="pycloud-job-hooks-", suffix=_artifact_suffix(package_format))
                os.close(fd)
                tmp_path = Path(tmp_name)
                tmp_path.write_bytes(blob or b"")
                module = _load_user_module(
                    str(tmp_path),
                    entry_module=entry_module,
                    package_format=package_format,
                    dependency_path="",
                )
            task_entry = getattr(module, task_entry_callable, None)
            if task_entry is None or not callable(task_entry):
                raise RuntimeError(f"task entry callable not found: {task_entry_callable}")
            task_generator = raw_task_generator
            handle_result = None
            if handle_result_callable:
                handle_result = getattr(module, handle_result_callable, None)
                if handle_result is None or not callable(handle_result):
                    raise RuntimeError(f"handle_result callable not found: {handle_result_callable}")
            finalize = None
            if finalize_callable:
                finalize = getattr(module, finalize_callable, None)
                if finalize is None or not callable(finalize):
                    raise RuntimeError(f"finalize callable not found: {finalize_callable}")

            hook_kwargs = _normalize_job_payload(raw_job_payload)
            hook_kwargs.setdefault("job_id", job_id_snapshot)
            hook_kwargs.setdefault("client_id", client_id)
            with self._lock:
                self._job_timing_mark_locked(job_id, "select_nodes")
            prepared_update_globals = snapshot["globals"] if snapshot is not None else _resolve_job_hook_mapping(
                raw_update_globals,
                module=module,
                label="update_globals",
                payload=hook_kwargs,
            )
            effective_managed_global_names = list(payload.get("managed_global_names") or ())
            if not effective_managed_global_names and isinstance(prepared_update_globals, dict):
                effective_managed_global_names = [
                    str(name).strip()
                    for name in prepared_update_globals.keys()
                    if str(name).strip()
                ]
            with self._lock:
                self._job_timing_finish_locked(job_id, "select_nodes", "select_nodes_ms")

            execution_id = job_id_snapshot
            if self._store:
                execution_id = f"{job_id_snapshot}-{uuid.uuid4().hex[:12]}"

            def prepare_pool():
                nonlocal executor
                pool_request = self._resolve_job_shared_pool_request(payload)
                pool_spec = self._build_hook_job_task_pool_spec(
                    payload=payload,
                    client_id=client_id,
                    job_id_snapshot=execution_id,
                    pool_request=pool_request,
                    blob=blob,
                    package_format=package_format,
                    entry_module=entry_module,
                    task_entry_callable=task_entry_callable,
                    task_resource_paths=task_resource_paths,
                    effective_managed_global_names=effective_managed_global_names,
                )
                if job.cancel_event.is_set():
                    raise CancelledError()
                executor = self._prepare_shared_pool_for_job(
                    job_id=job_id,
                    job_id_snapshot=execution_id,
                    artifact_key=pool_spec.artifact_key,
                    requested_mode=pool_request.requested_mode,
                    reset_pool=pool_request.reset_pool,
                    create_pool=pool_spec.create_pool,
                )
                self._fanout_job_update_globals(
                    job_id=job_id,
                    job_id_snapshot=execution_id,
                    executor=executor,
                    prepared_update_globals=prepared_update_globals,
                    phase_log=True,
                )

            if not self._store:
                prepare_pool()
            produced = None if snapshot is not None else _resolve_task_generator_output(
                task_generator,
                module=module,
                payload=hook_kwargs,
            )

            def _payload_stream() -> Any:
                for item in produced:
                    if job.cancel_event.is_set():
                        return
                    if not isinstance(item, dict):
                        raise RuntimeError("task_generator must yield dict payloads")
                    yield dict(item)

            if self._store and snapshot is None:
                self._store.prepare(job, {
                    "payload": payload, "globals": prepared_update_globals, "blob": blob,
                    "module_hash": module_hash if is_local_module_import else None,
                }, _payload_stream())
                produced = None

            default_aggregation = handle_result is None and finalize is None and payload.get("initial_state") is None
            state_obj: object = payload.get("initial_state")
            if state_obj is None:
                state_obj = {"results": []}
            if isinstance(produced, list):
                with self._lock:
                    current_state = self._jobs.get(job_id)
                    if current_state is not None:
                        current_state.timing["task_count"] = len(produced)
            rendered_results: List[Dict[str, object]] = []
            result_count = 0
            buffered_size = 0
            result_files_dir = None
            chunks = []
            threshold = min(get_payload_policy("result").inline_result_threshold_bytes,
                            get_policy_profile("default_safe").inline_result_threshold_bytes)

            def spool(value, name):
                nonlocal result_files_dir
                if result_files_dir is None:
                    result_files_dir = Path(result_files.enter_context(tempfile.TemporaryDirectory(prefix="pycloud-job-results-")))
                path = result_files_dir / name
                def write():
                    return write_result_container(value, result_files_dir, path)

                fmt = retry_checkpoint_write(job, write) if self._store else write()
                return path, fmt
            with self._lock:
                current_state = self._jobs.get(job_id)
                if current_state is not None:
                    current_state.checkpoint["phase"] = "running_tasks"
            logger.info(
                "[JobQueue] phase=running_tasks job_id=%s max_in_flight=%s receive_batch=%s",
                job_id_snapshot,
                _resolve_job_executor_max_in_flight(executor, payload.get("max_in_flight")),
                max(1, int(payload.get("receive_batch", 10) or 10)),
            )
            running_started = time.monotonic()
            first_result_wait_ms = 0.0

            def dispatch(tasks):
                if executor is None:
                    prepare_pool()
                    with self._lock:
                        job.checkpoint["phase"] = "running_tasks"
                return executor.imap_unordered(
                    tasks,
                    cancel_event=job.cancel_event,
                    max_in_flight=_resolve_job_executor_max_in_flight(executor, payload.get("max_in_flight")),
                    receive_batch=max(1, int(payload.get("receive_batch", 10) or 10)),
                    submit_timeout_sec=float(payload.get("submit_timeout_sec", 60.0) or 60.0),
                    result_timeout_sec=float(payload.get("result_timeout_sec", payload.get("wait_chunk_timeout_sec", 600.0))),
                    retry_on_result_timeout=bool(payload.get("retry_on_result_timeout", False)),
                    wait_ms=int(payload.get("wait_ms", 500) or 500),
                    raise_on_error=True,
                    node_window_factor=float(payload.get("node_window_factor", 2.0) or 2.0),
                    max_infra_retries=max(0, int(payload.get("max_infra_retries", payload.get("task_max_infra_retries", 1)) or 0)),
                    retry_backoff_ms=max(0, int(payload.get("retry_backoff_ms", payload.get("task_retry_backoff_ms", 0)) or 0)),
                    return_items=False,
                )

            stream = self._store.run(job, dispatch) if self._store else dispatch(_payload_stream())
            for task_index, result in stream:
                result_index = int(task_index)
                if job.cancel_event.is_set():
                    if executor is not None:
                        executor.cancel_job(reason="job queue cancel", job_id=execution_id)
                    raise CancelledError()
                rendered_results.append(
                    {
                        "index": result_index,
                        "job_id": job_id_snapshot,
                        "status": int(pb2.TASK_STATUS_SUCCEEDED),
                        "status_text": pb2.TaskStatus.Name(pb2.TASK_STATUS_SUCCEEDED),
                        "attempt": 1,
                        "result": result,
                    }
                )
                result_count += 1
                buffered_size += estimate_payload_inline_size(rendered_results[-1])
                if buffered_size >= threshold:
                    chunks.append(spool(rendered_results, f"rows-{len(chunks)}"))
                    rendered_results.clear()
                    buffered_size = 0
                if handle_result is None:
                    if not default_aggregation and isinstance(state_obj, dict):
                        state_obj.setdefault("results", [])
                        results_bucket = state_obj.get("results")
                        if isinstance(results_bucket, list):
                            results_bucket.append({"index": result_index, "result": result})
                else:
                    returned_state = handle_result(
                        result_index,
                        result,
                        state=state_obj,
                        job_payload=dict(hook_kwargs),
                        job_id=job_id_snapshot,
                        client_id=client_id,
                    )
                    if returned_state is not None:
                        state_obj = returned_state
                if first_result_wait_ms <= 0.0:
                    first_result_wait_ms = _ms(time.monotonic() - running_started)
            logger.info(
                "[JobQueue] phase=running_tasks_done job_id=%s count=%d",
                job_id_snapshot,
                result_count,
            )
            running_tasks_ms = _ms(time.monotonic() - running_started)
            with self._lock:
                current_state = self._jobs.get(job_id)
                if current_state is not None:
                    current_state.timing["result_count"] = result_count
                    current_state.timing["first_result_wait_ms"] = first_result_wait_ms
                    current_state.timing["running_tasks_ms"] = running_tasks_ms

            if job.cancel_event.is_set():
                raise CancelledError()
            final_from_rows = default_aggregation and bool(chunks)
            if default_aggregation and not chunks:
                state_obj = {"results": [{"index": row["index"], "result": row["result"]} for row in rendered_results]}
            final_result = None if final_from_rows else state_obj
            if finalize is not None:
                finalize_started = time.monotonic()
                with self._lock:
                    current_state = self._jobs.get(job_id)
                    if current_state is not None:
                        current_state.checkpoint["phase"] = "finalize"
                logger.info(
                    "[JobQueue] phase=finalize job_id=%s callable=%s",
                    job_id_snapshot,
                    finalize_callable or getattr(finalize, "__name__", "finalize"),
                )
                finalized = finalize(
                    state=state_obj,
                    job_payload=dict(hook_kwargs),
                    job_id=job_id_snapshot,
                    client_id=client_id,
                )
                if finalized is not None:
                    final_result = finalized
                finalize_ms = _ms(time.monotonic() - finalize_started)
                with self._lock:
                    current_state = self._jobs.get(job_id)
                    if current_state is not None:
                        current_state.timing["finalize_ms"] = finalize_ms
                logger.info(
                    "[JobQueue] phase=finalize_done job_id=%s final_type=%s",
                    job_id_snapshot,
                    type(final_result).__name__,
                )

            with self._lock:
                current_state = self._jobs.get(job_id)
                if current_state is not None:
                    current_state.checkpoint["phase"] = "terminal_writeback"
            logger.info(
                "[JobQueue] phase=terminal_writeback job_id=%s results=%d final_type=%s",
                job_id_snapshot,
                result_count,
                type(final_result).__name__,
            )
            terminal_writeback_started = time.monotonic()
            final_result_preview = f"{result_count} task results" if final_from_rows else _preview_job_value(final_result)
            timeout = float(payload.get("timeout_sec", 10.0) or 10.0)

            def publish(path: Path, fmt: str) -> DataRef:
                if job.cancel_event.is_set():
                    raise CancelledError()
                def write():
                    return self._publish_result_file(path, fmt, timeout_sec=timeout)

                if self._store and self._controlplane_target == "local":
                    ref = retry_checkpoint_write(job, write)
                else:
                    ref = write()
                unpublished_ids.append(ref.ref_id)
                return ref

            final_ref = None
            if not final_from_rows and buffered_size + estimate_payload_inline_size(final_result) >= threshold:
                final_ref = publish(*spool(final_result, "final"))
                final_result = None
            result_refs = [publish(path, fmt) for path, fmt in chunks]
            terminal = None
            if self._store:
                terminal = retry_checkpoint_write(
                    job, lambda: self._store.terminal(job_id, rendered_results, final_result),
                )
            with self._lock:
                state = self._jobs.get(job_id)
                if state is not job or job.cancel_requested:
                    raise CancelledError()
                self._job_timing_finalize_locked(job_id)
                if not self._transition_locked(
                    state, scheduler=True, terminal=terminal, status="SUCCEEDED", finished_at=utc_now(),
                    final_result_from_rows=final_from_rows, result_chunks=result_refs, final_result_ref=final_ref,
                    results=rendered_results, final_result=final_result, final_result_preview=final_result_preview,
                    error_preview=_preview_job_value(state.error),
                    checkpoint=dict(state.checkpoint, phase="terminal_done"),
                    timing=dict(state.timing, terminal_writeback_ms=_ms(time.monotonic() - terminal_writeback_started)),
                ):
                    raise CancelledError()
                unpublished_ids.clear()
            logger.info(
                "[JobQueue] phase=terminal_done job_id=%s status=%s results=%d",
                job_id_snapshot,
                "SUCCEEDED" if not state.cancel_requested else "CANCELLED",
                result_count,
            )
        except Exception as exc:
            if job.cancel_requested and not isinstance(exc, CancelledError):
                logger.warning("job interrupted during cancellation job_id=%s", job_id, exc_info=True)
            if not job.cancel_requested and not (self._store and self._stop):
                logger.exception("[JobQueue] run hooks job failed job_id=%s", job_id_snapshot)
            with self._lock:
                self._finish_interrupted_job_locked(job, exc)
        finally:
            self._release_ids(unpublished_ids)
            result_files.close()
            stream = None
            produced = None
            finalize = None
            handle_result = None
            task_generator = None
            extracted_dir = str(getattr(module, "__pycloud_temp_extract_dir__", "") or "").strip() if module is not None else ""
            task_entry = None
            module = None
            if tmp_path is not None:
                try:
                    _purge_loaded_artifact_modules(
                        str(tmp_path),
                        entry_module=entry_module,
                        package_format=package_format,
                        dependency_path="",
                        extra_prefixes=([extracted_dir] if extracted_dir else []),
                    )
                except Exception:
                    pass
                tmp_path.unlink(missing_ok=True)
            if extracted_dir:
                shutil.rmtree(extracted_dir, ignore_errors=True)
            with contextlib.suppress(Exception):
                import_path_context.__exit__(None, None, None)
            gc.collect()

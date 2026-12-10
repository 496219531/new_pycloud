from __future__ import annotations

"""NodeControl state backend."""

import contextlib
import hashlib
import inspect
import json
import logging
import os
import secrets
import shutil
import stat
import sys
import tarfile
import tempfile
import threading
import time
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple, Union
from urllib.parse import unquote

from pycloud_parallel.controlplane.policy_profile import get_policy_profile, get_default_policy_id_for_binding
from pycloud_parallel.controlplane.config import merge_payload_limits_with_effective_policy
from pycloud_parallel.controlplane.artifact import (
    _dependency_policy_allows_install,
    _normalize_dependency_policy_mode,
)
from pycloud_parallel.controlplane.config import (
    EXECUTOR_BACKEND,
    OBJECT_SEGMENT_MAX_BYTES,
    OBJECT_SEGMENT_TARGET_BYTES,
    get_payload_policy,
    validate_object_size_bytes,
)
from pycloud_parallel.controlplane.data_store import DataStore
from pycloud_parallel.controlplane.node_capability import NodeCapability, detect_local_node_capability
from pycloud_parallel.controlplane.executor_backend import ExecutorBackend, create_executor_backend, normalize_executor_backend
from pycloud_parallel.controlplane.http_gateway import StreamingHttpResponse
from pycloud_parallel.controlplane.hooks import InMemoryResultHook
from pycloud_parallel.controlplane.code_version import _code_version_from_digest
from pycloud_parallel.controlplane.infocenter.models import NodeTaskPoolInfo
from pycloud_parallel.controlplane.node_runtime_base import NodeRuntimeBase
from pycloud_parallel.controlplane.node.execution import (
    SOURCE_KIND_MODULE_IMPORT,
    _build_execute_spec,
    _describe_artifact_error,
    _discover_callable_methods,
    _install_dependency_allowlist,
    _is_user_artifact_error,
    _missing_import_name,
    _normalize_dependency_allowlist,
    _normalize_export_spec,
    _normalize_package_format,
    _package_suffix,
    _purge_loaded_artifact_modules,
    _resolve_apply_managed_globals_hook,
    _validate_python_runtime_or_raise,
    service_timing_logger,
)
from pycloud_parallel.controlplane.node.filesystem import (
    _code_archive_path,
    _code_artifact_exists,
    _code_content_dir,
    _code_content_storage_key,
    _code_data_dir,
    _code_dependency_dir,
    _code_exec_path,
    _code_globals_dir,
    _code_variant_dir,
    _load_managed_globals_snapshot_serialized,
    _managed_globals_binary_value,
    _managed_globals_scope_dir,
    _normalize_managed_global_names,
    _object_meta_path,
    _segment_path_from_relpath,
    _segment_relpath,
    _write_code_meta,
    _write_managed_globals_current,
    _write_managed_globals_snapshot,
    touch_code_last_at,
)
from pycloud_parallel.controlplane.node.object_meta import (
    _cleanup_orphan_segment_file,
    _load_object_meta,
    _pin_object_meta,
    _release_object_meta_pin,
    _write_object_meta,
)
from pycloud_parallel.controlplane.node.results import (
    _append_file_to_segment,
    _append_bytes_to_segment,
    _artifact_exists,
    _object_artifact_from_meta,
    _resolve_single_data_ref,
    _store_result_dataframe,
    _store_result_ndarray,
    _store_result_path,
    _store_result_series,
)
from pycloud_parallel.controlplane.node.models import (
    CodeArtifact,
    ManagedGlobalsState,
    ObjectArtifact,
    ServiceSession,
    StoredResultArtifact,
    TaskPoolState,
    TaskState,
)
from pycloud_parallel.controlplane.node.session_views import (
    build_service_report_payload as _build_service_report_payload,
    build_service_route_report as _build_service_route_report,
    build_service_status_info as _build_service_status_info,
    build_task_pool_info as _build_task_pool_info,
    build_task_pool_status_info as _build_task_pool_status_info,
    execute_warmup as _execute_session_warmup,
    log_warmup_result as _log_session_warmup_result,
)
from pycloud_parallel.controlplane.node.timing import (
    ExecutionTimingSample,
    build_execution_timing_event,
    record_execution_timing,
)
from pycloud_parallel.data.ref import (
    normalize_object_format,
    normalize_object_id,
    object_id_from_sha256_hex,
    object_storage_path,
)
from pycloud_parallel.controlplane.payload_transport import decode_payload_from_transport
from pycloud_parallel.controlplane.serialization import (
    INLINE_TRANSPORT_CARRIER_SENTINEL,
    _adapt_blob_for_json_transport,
    decode_transport_payload_bytes,
    detect_transport_mode,
    encode_transport_payload_bytes,
    is_inline_transport_carrier,
    log_payload_flow,
    make_validated_inline_transport_carrier,
    serialize_by_mode,
    serialize_arrow_compatible,
    struct_to_python,
    validate_inline_request_size,
    validate_transport_payload_bytes,
)
from pycloud_parallel.controlplane.serialization_mode import PICKLE_SERIALIZATION_MODES
from pycloud_parallel.controlplane.state_time import dt_to_ts, utc_now
from pycloud_parallel.controlplane.resource_signals import (
    ResourceOperation,
    ResourceSignal,
    ResourceSignalStore,
    signals_to_dicts,
)
from pycloud_parallel.execution.dependency_failover import dependency_failure_reason, dependency_missing_module
from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
from pycloud_parallel.runtime.errors import execution_error_code, normalize_invoke_error
from pycloud_parallel.runtime.executors import _shutdown_executor


logger = logging.getLogger(__name__)
_NATIVE_PATH = type(Path())
NODECONTROL_SHUTDOWN_EXECUTOR_TIMEOUT_SEC = 2.0
_CODE_LAST_AT_TOUCH_INTERVAL_SEC = 60.0
_CODE_LAST_AT_TOUCH_MAX_ENTRIES = 10000
HEARTBEAT_LOCK_WAIT_LOG_SEC = 0.25
HEARTBEAT_TOTAL_LOG_SEC = 0.5
EXECUTOR_EVENT_DRAIN_BATCH_SIZE = 128
RESOURCE_LIVENESS_ENABLED = False
RESOURCE_LIVENESS_REFRESH_INTERVAL_SEC = 200.0
CREATE_REQUEST_WAIT_TIMEOUT_SEC = 300.0
CREATE_REQUEST_MAX_RECORDS_PER_KIND = 200
DEPENDENCY_FAILURE_STATUS = "FAILED_DEPENDENCY"
DEFAULT_INACTIVE_RESOURCE_HISTORY_LIMIT = 100


def _path(value: Any = ".") -> Path:
    if isinstance(value, Path):
        return value
    return _NATIVE_PATH(value)


@dataclass(frozen=True)
class DeployHealthBlock:
    source: str
    reason: str
    resource_kind: str = ""
    resource_id: str = ""

    def message(self) -> str:
        source = str(self.source or "").strip()
        reason = str(self.reason or "").strip()
        parts = [part for part in (source, reason) if part]
        text = ": ".join(parts) if parts else "deploy health blocked"
        resource_kind = str(self.resource_kind or "").strip()
        resource_id = str(self.resource_id or "").strip()
        if resource_kind:
            text = f"{text} resource_kind={resource_kind}"
        if resource_id:
            text = f"{text} resource_id={resource_id}"
        return text


@dataclass
class _CreateRequestRecord:
    kind: str
    fingerprint: str
    status: str = "CREATING"
    resource_id: str = ""
    error: str = ""
    created_at_monotonic: float = field(default_factory=time.monotonic)
    updated_at_monotonic: float = field(default_factory=time.monotonic)


class CreateRequestStillCreating(TimeoutError):
    """Raised when a duplicate create request is still owned by the first caller."""


def _create_request_fingerprint(kind: str, fields: Dict[str, object]) -> str:
    raw = json.dumps(
        {"kind": str(kind or ""), "fields": fields},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=repr,
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _resource_stop_reason(
    reason: str,
    *,
    detail: str = "",
) -> str:
    normalized = str(reason or "").strip()
    if normalized == "owner heartbeat timeout":
        return "owner heartbeat timeout"
    if normalized == "nodecontrol shutdown":
        return "nodecontrol shutdown"
    if normalized == "executor host crashed":
        suffix = str(detail or "").strip()
        return f"executor host crashed: {suffix}" if suffix else "executor host crashed"
    return normalized or "resource stopped"


def _refresh_resource_lease(resource: object, *, now: datetime) -> None:
    resource.last_heartbeat_at = now
    resource.lease_expire_at = now + timedelta(seconds=max(1, int(getattr(resource, "heartbeat_timeout_sec", 0) or 0)))


def _is_resource_create_in_progress(resource: object) -> bool:
    stage = str(getattr(resource, "create_stage", "") or "").strip().lower()
    return stage in {
        "accepted",
        "artifact_prepare",
        "executor_create",
        "globals_warmup",
    }


class NodeControlState(NodeRuntimeBase):
    """NodeControl 状态管理。

    负责代码上传、任务提交、结果拉取等核心功能。

    Attributes:
        node_id: 节点 ID
        worker_capacity: 工作进程容量
        queue_capacity: 队列容量
        heartbeat_timeout_sec: 心跳超时
        max_retries: 最大重试次数
        monitor_interval_sec: 监控间隔
        artifact_dir: 制品目录
    """
    def __init__(
        self,
        *,
        node_id: str,
        worker_capacity: int = 32,
        queue_capacity: int = 4000,
        heartbeat_timeout_sec: int = 90,
        max_retries: int = 3,
        monitor_interval_sec: int = 10,
        artifact_dir: str = "./code_cache",
        enable_internal_executor: bool = True,
        executor_poll_interval_sec: float = 0.05,
        executor_backend: str = "",
        enable_service_session: bool = True,
        service_default_worker_count: int = 10,
        service_default_heartbeat_timeout_sec: int = 30,
        service_worker_capacity: int = 0,
        task_pool_worker_capacity: int = 0,
        service_http_bind: str = "0.0.0.0:18080",
        service_http_base_url: str = "",
        control_base_url: str = "",
    ) -> None:
        super().__init__(
            node_id=node_id,
            service_http_bind=service_http_bind,
            service_http_base_url=service_http_base_url,
            accept_service_deploy=True,
        )
        self.worker_capacity = max(1, worker_capacity)
        self.queue_capacity = max(1, queue_capacity)
        self.heartbeat_timeout_sec = max(5, heartbeat_timeout_sec)
        self.max_retries = max(0, max_retries)
        self.monitor_interval_sec = max(1, monitor_interval_sec)
        self.enable_internal_executor = bool(enable_internal_executor)
        self.executor_poll_interval_sec = max(0.01, float(executor_poll_interval_sec))
        self.executor_backend = normalize_executor_backend(executor_backend or EXECUTOR_BACKEND)
        self.enable_service_session = bool(enable_service_session)
        self.service_default_worker_count = max(1, service_default_worker_count)
        self.service_default_heartbeat_timeout_sec = max(5, service_default_heartbeat_timeout_sec)
        self.service_worker_capacity = max(1, int(service_worker_capacity or worker_capacity))
        default_task_pool_capacity = max(1, int(os.cpu_count() or 1))
        self.task_pool_worker_capacity = max(1, int(task_pool_worker_capacity or default_task_pool_capacity))
        self.control_base_url = str(control_base_url or "").strip()
        self.started_at = utc_now()
        self.node_instance_id = f"{str(node_id or 'node').strip() or 'node'}-{uuid.uuid4().hex[:12]}"

        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._pool_tasks: Dict[str, TaskState] = {}
        self._active_pool_task_ids: set[str] = set()
        self._pool_task_reserved_ids: set[str] = set()
        self._codes: Dict[str, CodeArtifact] = {}
        self._objects: Dict[str, ObjectArtifact] = {}
        self._services: Dict[str, ServiceSession] = {}
        self._pool_result_hook = InMemoryResultHook()
        self._task_pools: Dict[str, TaskPoolState] = {}
        self._service_create_requests: Dict[str, _CreateRequestRecord] = {}
        self._task_pool_create_requests: Dict[str, _CreateRequestRecord] = {}
        self._resource_signals = ResourceSignalStore(maxlen=2000)
        self._resource_operation_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="nodecontrol-resource-op")
        self._deploy_health_block: Optional[DeployHealthBlock] = None
        self._service_worker_reserved = 0
        self._task_pool_worker_reserved = 0
        self._last_resource_liveness_refresh_at = 0.0
        self._code_write_locks: Dict[str, threading.Lock] = {}
        self._object_write_locks: Dict[str, threading.Lock] = {}
        self._artifact_method_cache: Dict[Tuple[str, str, str, Tuple[str, ...], Tuple[str, ...], str, str], Dict[str, Tuple[str, str]]] = {}
        self._code_last_at_touch_lock = threading.Lock()
        self._code_last_at_touch_times: Dict[str, float] = {}
        self._executor_rebuild_in_progress = False

        # 检测并保存当前 Python 版本
        self._python_version = f"py{sys.version_info.major}.{sys.version_info.minor}"

        self._artifact_dir = _path(artifact_dir).expanduser().resolve()
        self._artifact_dir.mkdir(parents=True, exist_ok=True)
        self._codes_dir = self._artifact_dir / "codes"
        self._codes_dir.mkdir(parents=True, exist_ok=True)
        self._object_dir = self._artifact_dir / "objects"
        self._object_dir.mkdir(parents=True, exist_ok=True)
        object_dir = str(self._object_dir)
        self._data_store = DataStore(
            object_dir=object_dir,
            node_id=str(self.node_id or ""),
            control_addr="",
            put_uploaded_file_impl=self.put_object_from_uploaded_file,
            store_path_impl=lambda path: _store_result_path(path, object_dir=object_dir),
            store_dataframe_impl=lambda frame: _store_result_dataframe(frame, object_dir=object_dir),
            store_series_impl=lambda series: _store_result_series(series, object_dir=object_dir),
            store_ndarray_impl=lambda array: _store_result_ndarray(array, object_dir=object_dir),
            register_stored_result_impl=self._register_stored_result_artifact_locked,
            resolve_data_ref_impl=lambda ref: _resolve_single_data_ref(ref, object_dir=object_dir),
        )
        self._runtime_managed_globals: Dict[Tuple[str, str, str], ManagedGlobalsState] = {}
        self._client_code_tokens: Dict[Tuple[str, str], str] = {}
        self._client_code_managed_globals: Dict[Tuple[str, str, str], Tuple[str, ...]] = {}
        segment_max_bytes = max(0, int(OBJECT_SEGMENT_MAX_BYTES))
        segment_target_bytes = int(OBJECT_SEGMENT_TARGET_BYTES)
        self._object_segment_max_bytes = segment_max_bytes
        self._object_segment_target_bytes = max(segment_max_bytes, segment_target_bytes)

        self._stop_event = threading.Event()
        self._monitor = threading.Thread(target=self._monitor_loop, name="nodecontrol-monitor", daemon=True)
        self._monitor.start()
        self._executor_host: Optional[ExecutorBackend] = (
            self._create_executor_backend() if self._executor_host_required() else None
        )
        self._cleanup_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="nodecontrol-cleanup")
        self._dispatcher: Optional[threading.Thread] = None

        if self.enable_internal_executor:
            self._dispatcher = threading.Thread(
                target=self._dispatch_loop,
                name="nodecontrol-dispatcher",
                daemon=True,
            )
            self._dispatcher.start()

        self.start_node_service_gateway()

    def _touch_code_last_at_throttled(self, *, code_version: str) -> None:
        normalized = str(code_version or "").strip()
        if not normalized:
            return
        now = time.monotonic()
        with self._code_last_at_touch_lock:
            last_touched_at = float(self._code_last_at_touch_times.get(normalized, 0.0) or 0.0)
            if now - last_touched_at < _CODE_LAST_AT_TOUCH_INTERVAL_SEC:
                return
            if len(self._code_last_at_touch_times) >= _CODE_LAST_AT_TOUCH_MAX_ENTRIES:
                cutoff = now - _CODE_LAST_AT_TOUCH_INTERVAL_SEC
                stale_keys = [key for key, touched_at in self._code_last_at_touch_times.items() if touched_at < cutoff]
                for key in stale_keys:
                    self._code_last_at_touch_times.pop(key, None)
                if len(self._code_last_at_touch_times) >= _CODE_LAST_AT_TOUCH_MAX_ENTRIES:
                    self._code_last_at_touch_times.pop(next(iter(self._code_last_at_touch_times)), None)
            self._code_last_at_touch_times[normalized] = now
        try:
            touch_code_last_at(self._artifact_dir, code_version=normalized)
        except PermissionError as exc:
            logger.warning(
                "skip code_cache last_at touch after metadata replace permission error code_version=%s err=%s",
                normalized,
                exc,
            )
        except OSError as exc:
            logger.warning(
                "skip code_cache last_at touch after metadata replace os error code_version=%s err=%s",
                normalized,
                exc,
            )

    def start_node_service_gateway(self) -> None:
        if self.enable_service_session and self.service_http_bind:
            self.start_service_gateway(
                invoke_handler=self._invoke_service_http,
                status_handler=self._service_status_http,
                methods_handler=self._service_methods_http,
                extra_get_handler=self._service_extra_get_http,
            )

    def _record_service_timing_locked(
        self,
        session: ServiceSession,
        *,
        method: str,
        ok: bool,
        http_status: int,
        setup_ms: float,
        build_execute_spec_ms: float,
        executor_ms: float,
        finalize_ms: float,
        total_ms: float,
        subprocess_timings: Optional[Dict[str, object]] = None,
        error_type: str = "",
        error_message: str = "",
    ) -> None:
        try:
            sample = ExecutionTimingSample(
                method=str(method or ""),
                ok=bool(ok),
                http_status=int(http_status or 0),
                setup_ms=float(setup_ms or 0.0),
                build_execute_spec_ms=float(build_execute_spec_ms or 0.0),
                executor_ms=float(executor_ms or 0.0),
                finalize_ms=float(finalize_ms or 0.0),
                total_ms=float(total_ms or 0.0),
                subprocess_timings=dict(subprocess_timings or {}) or None,
                error_type=str(error_type or ""),
                error_message=str(error_message or ""),
            )
            session.timing_metrics = record_execution_timing(
                session.timing_metrics,
                sample=sample,
                include_http_status=True,
                include_queue_wait=True,
                updated_at=utc_now().isoformat(),
                event="service_timing",
                id_key="service_id",
                id_value=session.service_id,
                name_key="service_name",
                name_value=session.service_name,
                logger=service_timing_logger,
            )
        except Exception as exc:
            logger = logging.getLogger(__name__)
            logger.debug("failed to record service timing: %r", exc)

    def _record_task_pool_timing_locked(
        self,
        pool: TaskPoolState,
        *,
        method: str,
        ok: bool,
        setup_ms: float,
        build_execute_spec_ms: float,
        executor_ms: float,
        finalize_ms: float,
        total_ms: float,
        subprocess_timings: Optional[Dict[str, object]] = None,
        error_type: str = "",
        error_message: str = "",
    ) -> Optional[Tuple[ExecutionTimingSample, str, str]]:
        try:
            sample = ExecutionTimingSample(
                method=str(method or ""),
                ok=bool(ok),
                setup_ms=float(setup_ms or 0.0),
                build_execute_spec_ms=float(build_execute_spec_ms or 0.0),
                executor_ms=float(executor_ms or 0.0),
                finalize_ms=float(finalize_ms or 0.0),
                total_ms=float(total_ms or 0.0),
                subprocess_timings=dict(subprocess_timings or {}) or None,
                error_type=str(error_type or ""),
                error_message=str(error_message or ""),
            )
            pool.timing_metrics = record_execution_timing(
                pool.timing_metrics,
                sample=sample,
                include_http_status=False,
                include_queue_wait=True,
                updated_at=utc_now().isoformat(),
                event="task_pool_timing",
                id_key="pool_id",
                id_value=pool.pool_id,
                name_key="pool_name",
                name_value=pool.pool_name,
                logger=None,
            )
            return sample, str(pool.pool_id or ""), str(pool.pool_name or "")
        except Exception as exc:
            logger = logging.getLogger(__name__)
            logger.debug("failed to record task pool timing: %r", exc)
            return None

    def _record_task_pool_lifecycle_timing_locked(
        self,
        pool: TaskPoolState,
        *,
        metric: str,
        elapsed_ms: float,
    ) -> None:
        metrics = dict(pool.timing_metrics or {})
        count_key = f"{metric}_count"
        last_key = f"last_{metric}_ms"
        avg_key = f"avg_{metric}_ms"
        count = int(metrics.get(count_key, 0) or 0) + 1
        metrics[count_key] = count
        metrics[last_key] = round(float(elapsed_ms or 0.0), 3)
        prev_avg = float(metrics.get(avg_key, 0.0) or 0.0)
        metrics[avg_key] = round((((prev_avg * (count - 1)) + float(elapsed_ms or 0.0)) / count), 3)
        metrics["updated_at"] = utc_now().isoformat()
        pool.timing_metrics = metrics

    def _increment_task_pool_metric_locked(
        self,
        pool: TaskPoolState,
        *,
        key: str,
        delta: int = 1,
    ) -> None:
        metrics = dict(pool.timing_metrics or {})
        metrics[str(key)] = int(metrics.get(str(key), 0) or 0) + int(delta or 0)
        metrics["updated_at"] = utc_now().isoformat()
        pool.timing_metrics = metrics

    def service_timing_metadata(self) -> Dict[str, str]:
        with self._lock:
            return self._collect_registrar_timing_metadata_locked()

    def close(self) -> None:
        self._stop_event.set()
        self._monitor.join(timeout=1.0)
        if self._dispatcher is not None:
            self._dispatcher.join(timeout=1.0)
        self.stop_service_gateway()
        self._shutdown_all_services()
        self._shutdown_all_task_pools()
        _shutdown_executor(self._resource_operation_executor, wait=False, cancel_futures=True)
        _shutdown_executor(self._cleanup_executor, wait=False, cancel_futures=True)
        if self._executor_host is not None:
            self._executor_host.close(shutdown_timeout_sec=NODECONTROL_SHUTDOWN_EXECUTOR_TIMEOUT_SEC)
            self._executor_host = None

    def _token_node_instance_valid(self, token_node_instance_id: str) -> bool:
        normalized = str(token_node_instance_id or "").strip()
        return not normalized or normalized == str(self.node_instance_id or "").strip()

    def _require_service_token(self, session: ServiceSession, service_token: str) -> None:
        if not service_token or session.service_token != service_token:
            raise PermissionError("service_token mismatch")
        if not self._token_node_instance_valid(getattr(session, "token_node_instance_id", "")):
            raise PermissionError("service_token node_instance_id mismatch")

    def _service_token_allowed(self, session: ServiceSession, service_token: str) -> bool:
        token = str(service_token or "").strip()
        if token and token != session.service_token:
            return False
        if token and not self._token_node_instance_valid(getattr(session, "token_node_instance_id", "")):
            return False
        return True

    def _require_pool_token(self, pool: TaskPoolState, pool_token: str) -> None:
        if pool.pool_token != str(pool_token or "").strip():
            raise PermissionError("pool_token mismatch")
        if not self._token_node_instance_valid(getattr(pool, "token_node_instance_id", "")):
            raise PermissionError("pool_token node_instance_id mismatch")

    def require_runtime_globals_update_authorized(
        self,
        *,
        client_id: str,
        code_version: str,
        code_token: str,
    ) -> None:
        normalized_client_id = str(client_id or "").strip()
        normalized_code_version = str(code_version or "").strip()
        normalized_code_token = str(code_token or "").strip()
        with self._lock:
            if self._get_live_code_artifact_locked(normalized_code_version) is None:
                raise KeyError("code artifact not found")
            expected_code_token = self._client_code_tokens.get((normalized_client_id, normalized_code_version), "")
            if not normalized_code_token or not expected_code_token or expected_code_token != normalized_code_token:
                raise PermissionError("code_token mismatch")

    def require_service_globals_update_authorized(
        self,
        *,
        owner_client_id: str,
        service_id: str,
        service_token: str,
    ) -> None:
        with self._lock:
            session = self._services.get(service_id)
            if session is None:
                raise KeyError("service not found")
            if session.owner_client_id != str(owner_client_id or "").strip():
                raise PermissionError("owner_client_id mismatch")
            self._require_service_token(session, service_token)

    def _create_executor_backend(self) -> ExecutorBackend:
        return create_executor_backend(
            executor_backend=self.executor_backend,
            task_worker_capacity=self.worker_capacity,
        )

    def _submit_stop_task_pool(self, executor_host: ExecutorBackend, *, pool_id: str, reason: str = "") -> None:
        normalized = str(pool_id or "").strip()
        if not normalized:
            return
        stop_reason = str(reason or "").strip()

        def _stop() -> None:
            try:
                self._wait_until_nodecontrol_lock_released(operation="stop_task_pool")
                executor_host.stop_task_pool(pool_id=normalized, reason=stop_reason)
            except Exception:
                logger.exception("[NodeControl] async stop_task_pool failed pool_id=%s", normalized)

        try:
            self._cleanup_executor.submit(_stop)
        except RuntimeError:
            _stop()

    def _wait_until_nodecontrol_lock_released(self, *, operation: str, timeout_sec: float = 2.0) -> None:
        started_at = time.perf_counter()
        while self._lock.locked() and not self._stop_event.is_set():
            if time.perf_counter() - started_at >= max(0.0, float(timeout_sec)):
                logger.warning(
                    "nodecontrol deferred executor operation still waiting for lock operation=%s wait_sec=%.3f",
                    str(operation or ""),
                    time.perf_counter() - started_at,
                )
                return
            time.sleep(0.001)

    def _submit_stop_service(self, executor_host: ExecutorBackend, *, service_id: str, reason: str = "") -> None:
        normalized = str(service_id or "").strip()
        if not normalized:
            return
        stop_reason = str(reason or "").strip()

        def _stop() -> None:
            try:
                self._wait_until_nodecontrol_lock_released(operation="stop_service")
                executor_host.stop_service(service_id=normalized, reason=stop_reason)
                with self._lock:
                    self._clear_deploy_health_block_locked(
                        source="service cleanup failed",
                        resource_kind="service",
                        resource_id=normalized,
                    )
            except Exception as exc:
                reason_text = f"service_id={normalized} reason={exc!r}"
                with self._lock:
                    self._set_deploy_health_block_locked(
                        reason_text,
                        source="service cleanup failed",
                        resource_kind="service",
                        resource_id=normalized,
                    )
                logger.exception("[NodeControl] %s", reason_text)

        try:
            self._cleanup_executor.submit(_stop)
        except RuntimeError:
            _stop()

    def _stop_task_pool_resource_locked(
        self,
        pool: TaskPoolState,
        *,
        reason: str,
        async_stop: bool = True,
    ) -> Optional[Tuple[ExecutorBackend, str, str]]:
        stop_executor = None
        if self._executor_host is not None and pool.executor_ready:
            stop_executor = (self._executor_host, str(pool.pool_id))
        pool.executor_ready = False
        pool.alive_workers = 0
        if hasattr(pool, "degraded"):
            pool.degraded = False
        pool.readiness = "stopped"
        pool.readiness_reason = str(reason or "owner requested").strip() or "owner requested"
        pool.status = "STOPPED"
        pool.stop_reason = str(reason or "owner requested").strip() or "owner requested"
        stopped_at = utc_now()
        pool.failure_at = stopped_at
        pool.lease_expire_at = stopped_at
        self._fail_task_pool_tasks_locked(pool, reason=pool.stop_reason, now=stopped_at)
        self._drop_create_requests_for_resource_locked(kind="task_pool", resource_id=pool.pool_id)
        self._publish_resource_signal_locked(
            resource_kind="task_pool",
            resource_id=pool.pool_id,
            signal_type="stop" if pool.stop_reason != "owner heartbeat timeout" else "failure",
            state="stopped",
            reason=pool.stop_reason,
        )
        if stop_executor is not None and async_stop:
            executor_host, pool_id = stop_executor
            self._submit_stop_task_pool(executor_host, pool_id=pool_id, reason=pool.stop_reason)
            return None
        if stop_executor is None:
            return None
        executor_host, pool_id = stop_executor
        return executor_host, pool_id, pool.stop_reason

    def _stop_task_pool_for_shutdown_locked(self, pool: TaskPoolState, *, reason: str) -> Optional[Tuple[ExecutorBackend, str, str]]:
        return self._stop_task_pool_resource_locked(pool, reason=reason, async_stop=False)

    def _stop_resource_locked(
        self,
        *,
        kind: str,
        resource_id: str,
        reason: str,
    ) -> Optional[Tuple[ExecutorBackend, str, str]]:
        normalized_kind = str(kind or "").strip()
        normalized_id = str(resource_id or "").strip()
        if normalized_kind == "service":
            session = self._services.get(normalized_id)
            if session is None:
                raise KeyError("service not found")
            self._stop_service_resource_locked(session, reason=reason)
            return None
        if normalized_kind == "task_pool":
            pool = self._task_pools.get(normalized_id)
            if pool is None:
                raise KeyError("task pool not found")
            return self._stop_task_pool_resource_locked(pool, reason=reason)
        raise ValueError(f"unsupported resource kind: {kind!r}")

    def _fail_task_pool_tasks_locked(self, pool: TaskPoolState, *, reason: str, now: datetime) -> int:
        pool_id = str(pool.pool_id or "").strip()
        if not pool_id:
            return 0
        failed_count = 0
        result_hook = self._pool_result_hook
        for task in list(self._pool_tasks.values()):
            if str(task.client_id or "").strip() != pool_id:
                continue
            if self._pool_task_is_terminal_status(int(task.status or 0)):
                continue
            task.status = pb2.TASK_STATUS_FAILED_INFRA
            task.finished_at = now
            task.last_heartbeat_at = now
            task.result = None
            task.error_type = "TaskPoolStopped"
            task.error_message = str(reason or "task pool stopped")
            self._active_pool_task_ids.discard(str(task.task_id or "").strip())
            pool.returned_count += 1
            failed_count += 1
            result_hook.push(pool_id, task.as_result())
        if failed_count:
            self._cv.notify_all()
        return failed_count

    def _mark_service_dependency_failure_locked(self, session: ServiceSession, *, reason: str, method: str = "") -> None:
        normalized_method = str(method or "").strip() or "<unknown>"
        reason_text = dependency_failure_reason(reason, method=normalized_method)
        now = utc_now()
        failures = dict(getattr(session, "method_failures", {}) or {})
        previous = dict(failures.get(normalized_method) or {})
        failures[normalized_method] = {
            "method": normalized_method,
            "reason": reason_text,
            "error": str(reason or ""),
            "missing_module": dependency_missing_module(reason),
            "failure_at": now.isoformat(),
            "count": int(previous.get("count", 0) or 0) + 1,
        }
        session.method_failures = failures
        session.degraded = True
        session.readiness = "ready"
        session.readiness_reason = f"method dependency failure: {normalized_method}"
        session.failure_at = now
        self._publish_resource_signal_locked(
            resource_kind="service",
            resource_id=session.service_id,
            signal_type="failure",
            state="method_dependency_failed",
            reason=reason_text,
            payload={
                "stage": f"method_dependency_failure:{normalized_method}",
                "error_category": "dependency",
                "method": normalized_method,
                "missing_module": dependency_missing_module(reason),
                "method_failures": failures,
            },
        )
        self.request_infocenter_sync()

    def _mark_task_pool_dependency_failure_locked(self, pool: TaskPoolState, *, reason: str) -> None:
        method_name = str(getattr(pool, "task_method", "") or "").strip() or "run"
        reason_text = dependency_failure_reason(reason, method=method_name)
        if str(pool.status or "").upper() == "STOPPED" and str(pool.stop_reason or "").strip() == reason_text:
            return
        failures = dict(getattr(pool, "method_failures", {}) or {})
        previous = dict(failures.get(method_name) or {})
        failures[method_name] = {
            "method": method_name,
            "reason": reason_text,
            "error": str(reason or ""),
            "missing_module": dependency_missing_module(reason),
            "failure_at": utc_now().isoformat(),
            "count": int(previous.get("count", 0) or 0) + 1,
        }
        pool.method_failures = failures
        stop_executor = None
        if self._executor_host is not None and bool(getattr(pool, "executor_ready", False)):
            stop_executor = (self._executor_host, str(pool.pool_id or ""), reason_text)
        pool.executor_ready = False
        pool.alive_workers = 0
        if hasattr(pool, "degraded"):
            pool.degraded = False
        pool.status = "STOPPED"
        pool.readiness = "failed"
        pool.readiness_reason = reason_text
        pool.stop_reason = reason_text
        pool.failure_at = utc_now()
        pool.lease_expire_at = pool.failure_at
        self._fail_task_pool_tasks_locked(pool, reason=reason_text, now=pool.failure_at)
        self._drop_create_requests_for_resource_locked(kind="task_pool", resource_id=pool.pool_id)
        self._publish_resource_failure_locked(
            resource_kind="task_pool",
            resource_id=pool.pool_id,
            reason=reason_text,
            stage="runtime_dependency_failure",
            payload={
                "error_category": "dependency",
                "method": method_name,
                "missing_module": dependency_missing_module(reason),
                "method_failures": failures,
            },
        )
        if stop_executor is not None:
            executor_host, pool_id, stop_reason = stop_executor
            self._submit_stop_task_pool(executor_host, pool_id=pool_id, reason=stop_reason)
        self.request_infocenter_sync()

    @staticmethod
    def _service_stopped_error_payload(session: ServiceSession, *, fallback: str = "service not running") -> Dict[str, object]:
        readiness = str(getattr(session, "readiness", "") or "").strip().lower()
        if readiness and readiness != "ready" and session.status != pb2.SERVICE_STATUS_STOPPED:
            reason = str(getattr(session, "readiness_reason", "") or "").strip()
            stage = str(getattr(session, "create_stage", "") or "").strip()
            return {
                "ok": False,
                "error": f"service {readiness}",
                "stop_reason": str(getattr(session, "stop_reason", "") or "").strip(),
                "status": int(session.status),
                "readiness": readiness,
                "readiness_reason": reason,
                "create_stage": stage,
            }
        stop_reason = str(getattr(session, "stop_reason", "") or "").strip()
        error = stop_reason or str(fallback or "service not running")
        return {
            "ok": False,
            "error": error,
            "stop_reason": stop_reason,
            "status": int(session.status),
            "readiness": str(getattr(session, "readiness", "") or "").strip(),
            "readiness_reason": str(getattr(session, "readiness_reason", "") or "").strip(),
            "create_stage": str(getattr(session, "create_stage", "") or "").strip(),
        }

    @property
    def data_store(self) -> DataStore:
        return self._data_store

    def node_capability(self) -> NodeCapability:
        return detect_local_node_capability(
            supports_http_control=bool(str(self.control_base_url or "").strip()),
            control_base_url=str(self.control_base_url or "").strip(),
        )

    @property
    def artifact_dir(self) -> Path:
        return self._artifact_dir

    @property
    def object_dir(self) -> Path:
        return self._object_dir

    @property
    def codes_dir(self) -> Path:
        return self._codes_dir

    def _new_managed_globals_state(
        self,
        *,
        code_version: str,
        scope_kind: str,
        scope_key: str,
        allowed_names: Sequence[str],
    ) -> ManagedGlobalsState:
        scopes_dir = _code_globals_dir(self._artifact_dir, code_version=code_version)
        state = ManagedGlobalsState(
            scope_kind=str(scope_kind or "").strip(),
            scope_key=str(scope_key or "").strip(),
            scope_dir=str(_managed_globals_scope_dir(scopes_dir, scope_kind=scope_kind, scope_key=scope_key)),
            allowed_names=_normalize_managed_global_names(allowed_names),
            globals_digest="",
        )
        state.globals_digest = _write_managed_globals_snapshot(state, values_serialized={})
        _write_managed_globals_current(_path(state.scope_dir), globals_digest=state.globals_digest)
        return state

    def _ensure_service_managed_globals_state_locked(self, session: ServiceSession) -> Optional[ManagedGlobalsState]:
        allowed_names = _normalize_managed_global_names(session.managed_global_names)
        if not allowed_names:
            session.managed_globals_scope_dir = ""
            session.managed_globals_digest = ""
            return None
        if not session.managed_globals_scope_dir:
            state = self._new_managed_globals_state(
                code_version=session.code_version,
                scope_kind="service",
                scope_key=session.service_id,
                allowed_names=allowed_names,
            )
            session.managed_globals_scope_dir = state.scope_dir
            session.managed_globals_digest = state.globals_digest
            return state
        return ManagedGlobalsState(
            scope_kind="service",
            scope_key=session.service_id,
            scope_dir=session.managed_globals_scope_dir,
            allowed_names=allowed_names,
            globals_digest=session.managed_globals_digest,
        )

    def _ensure_runtime_managed_globals_state_locked(
        self,
        *,
        client_id: str = "",
        code_version: str,
        runtime_key: str,
        allowed_names: Sequence[str],
    ) -> Optional[ManagedGlobalsState]:
        normalized_allowed_names = _normalize_managed_global_names(allowed_names)
        if not normalized_allowed_names:
            return None
        normalized_key = (
            str(client_id or "").strip(),
            str(code_version or "").strip(),
            str(runtime_key or "").strip(),
        )
        state = self._runtime_managed_globals.get(normalized_key)
        if state is None:
            state = self._new_managed_globals_state(
                code_version=code_version,
                scope_kind="runtime",
                scope_key=f"{self.node_id}|{normalized_key[0]}|{normalized_key[1]}|{normalized_key[2]}",
                allowed_names=normalized_allowed_names,
            )
            self._runtime_managed_globals[normalized_key] = state
        return state

    def _update_managed_globals_state(
        self,
        state: ManagedGlobalsState,
        *,
        values: Dict[str, Any],
        serialization_mode: str = "",
    ) -> Tuple[str, List[str]]:
        if not values:
            raise ValueError("managed globals values cannot be empty")
        unknown = [name for name in values if name not in set(state.allowed_names)]
        if unknown:
            raise ValueError(f"managed globals not declared in upload metadata: {unknown}")

        current_values = _load_managed_globals_snapshot_serialized(state)
        updated_names: List[str] = []
        for name, value in values.items():
            if inspect.ismodule(value) or inspect.isfunction(value) or inspect.isclass(value) or callable(value):
                raise ValueError(
                    f"managed globals must be data values, not callables/modules/classes: {[name]}"
                )
            prepared_value = self._prepare_managed_globals_value_for_subprocess_locked(value)
            if str(serialization_mode or "").strip().lower() in set(PICKLE_SERIALIZATION_MODES):
                current_values[name] = _managed_globals_binary_value(
                    codec=str(serialization_mode or "").strip().lower(),
                    payload=serialize_by_mode(prepared_value, mode=serialization_mode),
                )
            else:
                current_values[name] = serialize_arrow_compatible(prepared_value)
            updated_names.append(name)
        state.globals_digest = _write_managed_globals_snapshot(state, values_serialized=current_values)
        _write_managed_globals_current(_path(state.scope_dir), globals_digest=state.globals_digest)
        return state.globals_digest, sorted(updated_names)

    def _warmup_service_managed_globals(
        self,
        *,
        artifact: CodeArtifact,
        service_id: str,
        worker_count: int,
        method_name: str,
        state: ManagedGlobalsState,
        globals_digest: str,
    ) -> None:
        executor_host = self._executor_host
        if executor_host is None:
            return
        execute_spec = _build_execute_spec(
            artifact,
            object_dir=self._object_dir,
            work_dir=_code_data_dir(self._artifact_dir, code_version=artifact.code_version),
            method_name=method_name,
            payload={},
            payload_mode="http_call",
            managed_globals_scope_dir=state.scope_dir,
            managed_globals_digest=globals_digest,
            warmup_only=True,
        )
        self._execute_warmup(
            executor_host=executor_host,
            scope="service",
            key=service_id,
            worker_count=worker_count,
            execute_spec=execute_spec,
        )

    def _warmup_pool_managed_globals(
        self,
        *,
        artifact: CodeArtifact,
        pool_id: str,
        worker_count: int,
        method_name: str,
        state: ManagedGlobalsState,
        globals_digest: str,
    ) -> None:
        executor_host = self._executor_host
        if executor_host is None:
            return
        execute_spec = _build_execute_spec(
            artifact,
            object_dir=self._object_dir,
            work_dir=_code_data_dir(self._artifact_dir, code_version=artifact.code_version),
            method_name=method_name,
            payload={},
            payload_mode="task_submit",
            managed_globals_scope_dir=state.scope_dir,
            managed_globals_digest=globals_digest,
            warmup_only=True,
        )
        self._execute_warmup(
            executor_host=executor_host,
            scope="pool",
            key=pool_id,
            worker_count=worker_count,
            execute_spec=execute_spec,
        )

    def _register_client_code_token_locked(
        self,
        *,
        client_id: str,
        code_version: str,
        code_token: str,
    ) -> str:
        normalized_client_id = str(client_id or "").strip()
        normalized_code_version = str(code_version or "").strip()
        normalized_code_token = str(code_token or "").strip()
        if not normalized_client_id:
            raise ValueError("client_id is required for code token registration")
        if not normalized_code_version:
            raise ValueError("code_version is required for code token registration")
        if not normalized_code_token:
            normalized_code_token = secrets.token_urlsafe(24)
        self._client_code_tokens[(normalized_client_id, normalized_code_version)] = normalized_code_token
        return normalized_code_token

    def _register_client_code_managed_globals_locked(
        self,
        *,
        client_id: str,
        code_version: str,
        runtime_key: str = "",
        managed_global_names: Sequence[str],
    ) -> Tuple[str, ...]:
        normalized_client_id = str(client_id or "").strip()
        normalized_code_version = str(code_version or "").strip()
        normalized_runtime_key = str(runtime_key or "").strip()
        normalized_names = _normalize_managed_global_names(managed_global_names)
        if normalized_client_id and normalized_code_version:
            self._client_code_managed_globals[(normalized_client_id, normalized_code_version, normalized_runtime_key)] = normalized_names
        return normalized_names

    def _log_warmup_result(self, *, scope: str, key: str, worker_count: int, submitted_count: int, worker_pids: Sequence[int]) -> None:
        _log_session_warmup_result(
            logger=logging.getLogger(__name__),
            scope=scope,
            key=key,
            worker_count=worker_count,
            submitted_count=submitted_count,
            worker_pids=worker_pids,
        )

    def _execute_warmup(
        self,
        *,
        executor_host: ExecutorBackend,
        scope: str,
        key: str,
        worker_count: int,
        execute_spec: Dict[str, object],
    ) -> Tuple[int, List[int]]:
        submitted, worker_pids = _execute_session_warmup(
            executor_host,
            scope=scope,
            key=key,
            worker_count=worker_count,
            execute_spec=execute_spec,
        )
        self._log_warmup_result(
            scope=scope,
            key=key,
            worker_count=worker_count,
            submitted_count=submitted,
            worker_pids=worker_pids,
        )
        return submitted, worker_pids

    @staticmethod
    def _preload_after_create_required() -> bool:
        requested = str(os.getenv("PYCLOUD_WORKER_START_METHOD", "") or "").strip().lower()
        if requested in {"spawn", "forkserver"}:
            return True
        return False

    def get_client_code_token(self, *, client_id: str, code_version: str) -> str:
        normalized_client_id = str(client_id or "").strip()
        normalized_code_version = str(code_version or "").strip()
        with self._lock:
            return str(self._client_code_tokens.get((normalized_client_id, normalized_code_version), "") or "")

    def get_client_code_managed_globals(
        self,
        *,
        client_id: str,
        code_version: str,
        runtime_key: str = "",
    ) -> Tuple[str, ...]:
        normalized_client_id = str(client_id or "").strip()
        normalized_code_version = str(code_version or "").strip()
        normalized_runtime_key = str(runtime_key or "").strip()
        with self._lock:
            return self._get_client_code_managed_globals_locked(
                client_id=normalized_client_id,
                code_version=normalized_code_version,
                runtime_key=normalized_runtime_key,
            )

    def _get_client_code_managed_globals_locked(
        self,
        *,
        client_id: str,
        code_version: str,
        runtime_key: str = "",
    ) -> Tuple[str, ...]:
        normalized_client_id = str(client_id or "").strip()
        normalized_code_version = str(code_version or "").strip()
        normalized_runtime_key = str(runtime_key or "").strip()
        exact = self._client_code_managed_globals.get(
            (normalized_client_id, normalized_code_version, normalized_runtime_key),
            (),
        )
        if exact:
            return tuple(exact)
        return tuple(
            self._client_code_managed_globals.get(
                (normalized_client_id, normalized_code_version, ""),
                (),
            )
        )

    def _publish_resource_signal_locked(
        self,
        *,
        resource_kind: str,
        resource_id: str,
        signal_type: str,
        state: str = "",
        reason: str = "",
        payload: Optional[Dict[str, Any]] = None,
        epoch: int = 0,
        op_id: str = "",
        op_type: str = "",
        op_status: str = "",
    ) -> int:
        kind = str(resource_kind or "").strip()
        rid = str(resource_id or "").strip()
        normalized_payload = dict(payload or {})
        seq = self._resource_signals.publish(
            ResourceSignal(
                node_instance_id=str(self.node_instance_id or ""),
                resource_kind=kind,
                resource_id=rid,
                epoch=int(epoch or 0),
                signal_type=str(signal_type or "").strip(),
                state=str(state or "").strip(),
                reason=str(reason or "").strip(),
                payload=normalized_payload,
            )
        )
        resource = self._services.get(rid) if kind == "service" else self._task_pools.get(rid) if kind == "task_pool" else None
        if resource is not None:
            resource.signal_cursor = seq
            if op_id:
                resource.operation_id = str(op_id or "")
                resource.operation_updated_at = utc_now()
        if op_id:
            self._resource_signals.upsert_operation(
                ResourceOperation(
                    op_id=str(op_id or ""),
                    op_type=str(op_type or ""),
                    resource_kind=kind,
                    resource_id=rid,
                    status=str(op_status or state or ""),
                    stage=str(normalized_payload.get("stage") or ""),
                    last_signal_seq=seq,
                    error=str(reason or "") if str(op_status or state or "") == "failed" else "",
                )
            )
        return seq

    def _publish_resource_progress_locked(
        self,
        *,
        resource_kind: str,
        resource_id: str,
        stage: str,
        state: str = "running",
        reason: str = "",
        payload: Optional[Dict[str, Any]] = None,
        op_id: str = "",
        op_type: str = "",
        op_status: str = "running",
    ) -> int:
        kind = str(resource_kind or "").strip()
        rid = str(resource_id or "").strip()
        normalized_stage = str(stage or "").strip()
        resource = self._services.get(rid) if kind == "service" else self._task_pools.get(rid) if kind == "task_pool" else None
        if resource is not None:
            resource.create_stage = normalized_stage
            if op_id:
                resource.operation_id = str(op_id or "")
                resource.operation_updated_at = utc_now()
        seq = self._publish_resource_signal_locked(
            resource_kind=kind,
            resource_id=rid,
            signal_type="progress",
            state=state,
            reason=reason,
            payload={"stage": normalized_stage, **dict(payload or {})},
        )
        if op_id:
            self._resource_signals.upsert_operation(
                ResourceOperation(
                    op_id=str(op_id or ""),
                    op_type=str(op_type or ""),
                    resource_kind=kind,
                    resource_id=rid,
                    status=str(op_status or ""),
                    stage=normalized_stage,
                    last_signal_seq=seq,
                )
            )
        return seq

    def _publish_resource_readiness_locked(
        self,
        *,
        resource_kind: str,
        resource_id: str,
        readiness: str,
        reason: str = "",
        payload: Optional[Dict[str, Any]] = None,
    ) -> int:
        kind = str(resource_kind or "").strip()
        rid = str(resource_id or "").strip()
        normalized_readiness = str(readiness or "").strip() or "initializing"
        resource = self._services.get(rid) if kind == "service" else self._task_pools.get(rid) if kind == "task_pool" else None
        if resource is not None:
            resource.readiness = normalized_readiness
            resource.readiness_reason = str(reason or "").strip()
        return self._publish_resource_signal_locked(
            resource_kind=kind,
            resource_id=rid,
            signal_type="readiness",
            state=normalized_readiness,
            reason=reason,
            payload=payload,
        )

    def _publish_resource_failure_locked(
        self,
        *,
        resource_kind: str,
        resource_id: str,
        reason: str,
        stage: str = "",
        payload: Optional[Dict[str, Any]] = None,
        op_id: str = "",
        op_type: str = "create",
    ) -> int:
        kind = str(resource_kind or "").strip()
        rid = str(resource_id or "").strip()
        normalized_stage = str(stage or "").strip()
        resource = self._services.get(rid) if kind == "service" else self._task_pools.get(rid) if kind == "task_pool" else None
        if resource is not None:
            resource.readiness = "failed"
            resource.readiness_reason = str(reason or "").strip()
            if normalized_stage:
                resource.create_stage = normalized_stage
        return self._publish_resource_signal_locked(
            resource_kind=kind,
            resource_id=rid,
            signal_type="failure",
            state="failed",
            reason=reason,
            payload={"stage": normalized_stage, **dict(payload or {})},
            op_id=op_id,
            op_type=op_type,
            op_status="failed",
        )

    def _mark_resource_ready_locked(self, resource: object, *, worker_count: int, now: datetime) -> None:
        resource.executor_ready = True
        resource.alive_workers = max(0, int(worker_count or 0))
        resource.readiness = "ready"
        resource.readiness_reason = ""
        resource.create_stage = "ready"
        resource.stop_reason = ""
        resource.failure_at = None
        _refresh_resource_lease(resource, now=now)

    def _mark_resource_create_failed_locked(self, resource: object, *, reason: str, now: datetime) -> None:
        resource.executor_ready = False
        resource.alive_workers = 0
        resource.readiness = "failed"
        resource.readiness_reason = str(reason or "").strip()
        resource.stop_reason = str(reason or "").strip()
        resource.failure_at = now
        resource.create_stage = "create_failed"

    def _resource_progress_snapshot_locked(self, *, resource_kind: str, resource_id: str) -> Dict[str, Any]:
        kind = str(resource_kind or "").strip()
        rid = str(resource_id or "").strip()
        resource = self._services.get(rid) if kind == "service" else self._task_pools.get(rid) if kind == "task_pool" else None
        if resource is None:
            raise KeyError("resource not found")
        latest = self._resource_signals.latest(kind, rid)
        operations = self._resource_signals.operations_snapshot(resource_kind=kind, resource_id=rid)
        latest_operation = operations[-1] if operations else None
        failure_at = getattr(resource, "failure_at", None)
        return {
            "resource_kind": kind,
            "resource_id": rid,
            "readiness": str(getattr(resource, "readiness", "") or ""),
            "readiness_reason": str(getattr(resource, "readiness_reason", "") or ""),
            "create_stage": str(getattr(resource, "create_stage", "") or ""),
            "stage": str(getattr(resource, "create_stage", "") or ""),
            "operation_id": str(getattr(resource, "operation_id", "") or (latest_operation.op_id if latest_operation is not None else "") or ""),
            "operation_updated_at": (
                getattr(resource, "operation_updated_at", None).isoformat()
                if getattr(resource, "operation_updated_at", None) is not None
                else latest_operation.updated_at.isoformat() if latest_operation is not None else ""
            ),
            "operation_status": str(latest_operation.status if latest_operation is not None else ""),
            "operation_error": str(latest_operation.error if latest_operation is not None else ""),
            "status": int(getattr(resource, "status", 0) or 0) if kind == "service" else str(getattr(resource, "status", "") or ""),
            "stop_reason": str(getattr(resource, "stop_reason", "") or ""),
            "failure_at": failure_at.isoformat() if failure_at is not None else "",
            "latest_signal_seq": int(getattr(resource, "signal_cursor", 0) or 0),
            "updated_at": latest.updated_at.isoformat() if latest is not None else "",
            "reason": str(latest.reason or "") if latest is not None else "",
            "latest_signal": latest.as_dict() if latest is not None else None,
            "operations": [operation.as_dict() for operation in operations],
        }

    def list_resource_signals(self, *, since: int = 0, limit: int = 100) -> Dict[str, Any]:
        signals = self._resource_signals.since(int(since or 0), limit=max(1, int(limit or 100)))
        return {
            "ok": True,
            "cursor": self._resource_signals.cursor,
            "signals": signals_to_dicts(signals),
        }

    def get_resource_progress(self, *, resource_kind: str, resource_id: str) -> Dict[str, Any]:
        with self._lock:
            return self._resource_progress_snapshot_locked(resource_kind=resource_kind, resource_id=resource_id)

    def _executor_host_required(self) -> bool:
        return bool(self.enable_internal_executor or self.enable_service_session)

    @property
    def can_accept_service_deploy(self) -> bool:
        return (
            bool(getattr(self, "accept_service_deploy", True))
            and getattr(self, "_deploy_health_block", None) is None
        )

    @property
    def deploy_health_reason(self) -> str:
        block = getattr(self, "_deploy_health_block", None)
        if block is None:
            return ""
        return block.message()

    def _set_deploy_health_block_locked(
        self,
        reason: str,
        *,
        source: str = "",
        resource_kind: str = "",
        resource_id: str = "",
    ) -> None:
        normalized_reason = str(reason or "").strip()
        normalized_source = str(source or "").strip()
        if not normalized_reason and not normalized_source:
            return
        if not normalized_source:
            if ":" in normalized_reason:
                normalized_source, normalized_reason = normalized_reason.split(":", 1)
                normalized_source = normalized_source.strip()
                normalized_reason = normalized_reason.strip()
            else:
                normalized_source = normalized_reason
                normalized_reason = ""
        self._deploy_health_block = DeployHealthBlock(
            source=normalized_source,
            reason=normalized_reason,
            resource_kind=str(resource_kind or "").strip(),
            resource_id=str(resource_id or "").strip(),
        )

    def _clear_deploy_health_block_locked(
        self,
        *,
        reason_prefix: str = "",
        source: str = "",
        resource_kind: str = "",
        resource_id: str = "",
    ) -> None:
        block = getattr(self, "_deploy_health_block", None)
        if block is None:
            return
        if source and block.source != str(source or "").strip():
            return
        if resource_kind and block.resource_kind != str(resource_kind or "").strip():
            return
        if resource_id and block.resource_id != str(resource_id or "").strip():
            return
        normalized_prefix = str(reason_prefix or "").strip()
        if normalized_prefix and not block.message().startswith(normalized_prefix):
            return
        self._deploy_health_block = None

    def _executor_host_alive_locked(self) -> bool:
        return self._executor_host is not None and self._executor_host.is_alive()

    def _log_nodecontrol_slow_path(
        self,
        *,
        operation: str,
        started_at: float,
        lock_wait_sec: float = 0.0,
        lock_held_sec: float = 0.0,
        executor_rpc_sec: float = 0.0,
        artifact_prepare_sec: float = 0.0,
        extra: str = "",
    ) -> None:
        total_sec = time.perf_counter() - started_at
        if (
            total_sec < HEARTBEAT_TOTAL_LOG_SEC
            and lock_wait_sec < HEARTBEAT_LOCK_WAIT_LOG_SEC
            and lock_held_sec < HEARTBEAT_LOCK_WAIT_LOG_SEC
            and executor_rpc_sec < HEARTBEAT_TOTAL_LOG_SEC
            and artifact_prepare_sec < HEARTBEAT_TOTAL_LOG_SEC
        ):
            return
        logger.warning(
            "nodecontrol slow path operation=%s node_id=%s node_instance_id=%s total_sec=%.3f "
            "lock_wait_sec=%.3f lock_held_sec=%.3f executor_rpc_sec=%.3f artifact_prepare_sec=%.3f %s",
            str(operation or ""),
            self.node_id,
            self.node_instance_id,
            total_sec,
            max(0.0, float(lock_wait_sec or 0.0)),
            max(0.0, float(lock_held_sec or 0.0)),
            max(0.0, float(executor_rpc_sec or 0.0)),
            max(0.0, float(artifact_prepare_sec or 0.0)),
            str(extra or ""),
        )

    def _executor_restore_targets_locked(self) -> Tuple[List[Dict[str, object]], List[Dict[str, object]]]:
        services: List[Dict[str, object]] = []
        for session in self._services.values():
            if session.status != pb2.SERVICE_STATUS_RUNNING or not session.executor_ready:
                continue
            services.append(
                {
                    "session": session,
                    "service_id": session.service_id,
                    "worker_count": int(session.worker_count),
                    "code_version": session.code_version,
                    "managed_global_names": tuple(session.managed_global_names or ()),
                    "artifact": self._get_live_code_artifact_locked(session.code_version),
                }
            )
        pools: List[Dict[str, object]] = []
        for pool in self._task_pools.values():
            if not pool.is_running() or not pool.executor_ready:
                continue
            pools.append(
                {
                    "pool": pool,
                    "pool_id": pool.pool_id,
                    "worker_count": int(pool.worker_count),
                    "code_version": pool.code_version,
                    "managed_global_names": tuple(pool.managed_global_names or ()),
                    "artifact": self._get_live_code_artifact_locked(pool.code_version),
                }
            )
        return services, pools

    def _delete_object_artifact_locked(self, object_id: str) -> None:
        artifact = self._objects.pop(object_id, None)
        if artifact is None:
            return
        segment_relpath = ""
        if artifact.storage_backend == "segment" and artifact.segment_path:
            with contextlib.suppress(Exception):
                segment_relpath = _segment_relpath(self._object_dir, _path(artifact.segment_path))
        if artifact.storage_backend != "segment" and artifact.path:
            with contextlib.suppress(FileNotFoundError):
                _path(artifact.path).unlink()
        with contextlib.suppress(FileNotFoundError):
            _object_meta_path(self._object_dir, object_id=object_id).unlink()
        if segment_relpath:
            _cleanup_orphan_segment_file(self._object_dir, segment_relpath=segment_relpath)

    def pin_object(self, object_id: str, *, ref_id: str) -> bool:
        normalized = normalize_object_id(object_id)
        normalized_ref_id = str(ref_id or "").strip()
        if not normalized_ref_id:
            raise ValueError("ref_id is required")
        with self._lock:
            artifact = self._objects.get(normalized)
            fallback_path = None
            if artifact is None:
                meta = _load_object_meta(self._object_dir, object_id=normalized)
                if meta:
                    artifact = _object_artifact_from_meta(self._object_dir, object_id=normalized, meta=meta)
                    self._objects[normalized] = artifact
            if artifact is not None:
                fallback_path = _path(artifact.path) if artifact.path else _path(artifact.segment_path or "")
            return _pin_object_meta(self._object_dir, object_id=normalized, ref_id=normalized_ref_id, fallback_path=fallback_path)

    def release_object(self, object_id: str, *, ref_id: str = "") -> bool:
        normalized = normalize_object_id(object_id)
        normalized_ref_id = str(ref_id or "").strip()
        with self._lock:
            existing = self._objects.get(normalized)
            if existing is None:
                meta = _load_object_meta(self._object_dir, object_id=normalized)
                if not meta:
                    return False
                existing = _object_artifact_from_meta(self._object_dir, object_id=normalized, meta=meta)
                self._objects[normalized] = existing
            if normalized_ref_id:
                found, still_pinned = _release_object_meta_pin(self._object_dir, object_id=normalized, ref_id=normalized_ref_id)
                if not found:
                    return False
                if still_pinned:
                    return True
            self._delete_object_artifact_locked(normalized)
        return True

    def _ensure_executor_host_alive(self, *, now: Optional[datetime] = None) -> bool:
        if not self._executor_host_required():
            return False
        current_time = now or utc_now()
        with self._lock:
            if not self._executor_host_required() or self._executor_host_alive_locked():
                return False
            if self._executor_rebuild_in_progress:
                return False
            old_host = self._executor_host
            service_targets, pool_targets = self._executor_restore_targets_locked()
            self._executor_host = None
            self._executor_rebuild_in_progress = True

        create_started_at = time.perf_counter()
        try:
            new_host = self._create_executor_backend()
        except Exception as exc:
            with self._lock:
                self._executor_rebuild_in_progress = False
                if self._executor_host is None:
                    self._executor_host = old_host
                self._set_deploy_health_block_locked(repr(exc), source="executor host create failed")
                self._cv.notify_all()
            raise
        executor_create_sec = time.perf_counter() - create_started_at

        service_results: List[Tuple[Dict[str, object], Optional[Exception]]] = []
        pool_results: List[Tuple[Dict[str, object], Optional[Exception]]] = []
        artifact_prepare_sec = 0.0
        rebuild_failures = 0
        for target in service_targets:
            try:
                artifact = target.get("artifact")
                if artifact is None:
                    raise KeyError("code artifact not found")
                prepare_started_at = time.perf_counter()
                self._ensure_artifact_ready(
                    artifact,
                    dependency_policy_mode=artifact.dependency_policy_mode,
                    dependency_allowlist=artifact.dependency_allowlist,
                    managed_global_names=target.get("managed_global_names", ()),
                    prepare_scope="service",
                    prepare_key=str(target.get("service_id", "") or ""),
                )
                artifact_prepare_sec += time.perf_counter() - prepare_started_at
                new_host.create_service(
                    service_id=str(target.get("service_id", "") or ""),
                    worker_count=int(target.get("worker_count", 0) or 0),
                )
            except Exception as exc:
                rebuild_failures += 1
                service_results.append((target, exc))
            else:
                service_results.append((target, None))
        for target in pool_targets:
            try:
                artifact = target.get("artifact")
                if artifact is None:
                    raise KeyError("code artifact not found")
                prepare_started_at = time.perf_counter()
                self._ensure_artifact_ready(
                    artifact,
                    dependency_policy_mode=artifact.dependency_policy_mode,
                    dependency_allowlist=artifact.dependency_allowlist,
                    managed_global_names=target.get("managed_global_names", ()),
                    prepare_scope="pool",
                    prepare_key=str(target.get("pool_id", "") or ""),
                )
                artifact_prepare_sec += time.perf_counter() - prepare_started_at
                new_host.create_task_pool(
                    pool_id=str(target.get("pool_id", "") or ""),
                    worker_count=int(target.get("worker_count", 0) or 0),
                )
            except Exception as exc:
                rebuild_failures += 1
                pool_results.append((target, exc))
            else:
                pool_results.append((target, None))

        if old_host is not None:
            try:
                old_host.close()
            except Exception:
                pass

        with self._lock:
            self._executor_host = new_host
            for target, exc in service_results:
                session = target.get("session")
                service_id = str(target.get("service_id", "") or "")
                if self._services.get(service_id) is not session:
                    continue
                assert isinstance(session, ServiceSession)
                if exc is None:
                    session.alive_workers = session.worker_count
                    session.degraded = False
                    continue
                session.executor_ready = False
                session.alive_workers = 0
                session.degraded = False
                session.status = pb2.SERVICE_STATUS_STOPPED
                session.stop_reason = f"executor host restart failed: {exc!r}"
                session.failure_at = current_time
                session.lease_expire_at = current_time
            for target, exc in pool_results:
                pool = target.get("pool")
                pool_id = str(target.get("pool_id", "") or "")
                if self._task_pools.get(pool_id) is not pool:
                    continue
                assert isinstance(pool, TaskPoolState)
                if exc is None:
                    pool.alive_workers = pool.worker_count
                    continue
                pool.executor_ready = False
                pool.alive_workers = 0
                pool.status = "STOPPED"
                pool.stop_reason = f"executor host restart failed: {exc!r}"
                pool.failure_at = current_time
                pool.lease_expire_at = current_time
            if rebuild_failures:
                self._set_deploy_health_block_locked(
                    f"resource restore failures: {rebuild_failures}",
                    source="executor host rebuilt",
                )
            else:
                self._clear_deploy_health_block_locked(source="executor host create failed")
                self._clear_deploy_health_block_locked(source="executor host crashed")
                self._clear_deploy_health_block_locked(source="executor host rebuilt")
            self._executor_rebuild_in_progress = False
            self._cv.notify_all()
        total_sec = time.perf_counter() - create_started_at
        if total_sec >= HEARTBEAT_TOTAL_LOG_SEC:
            logger.warning(
                "executor host rebuild slow node_id=%s node_instance_id=%s total_sec=%.3f "
                "executor_rpc_sec=%.3f artifact_prepare_sec=%.3f restored_services=%s restored_task_pools=%s failures=%s",
                self.node_id,
                self.node_instance_id,
                total_sec,
                executor_create_sec,
                artifact_prepare_sec,
                len(service_targets),
                len(pool_targets),
                rebuild_failures,
            )
        return True

    def get_object_artifact(self, object_id: str) -> ObjectArtifact:
        normalized = normalize_object_id(object_id)
        with self._lock:
            artifact = self._objects.get(normalized)
            if artifact is not None and _artifact_exists(artifact):
                return artifact
        meta = _load_object_meta(self._object_dir, object_id=normalized)
        if meta:
            artifact = _object_artifact_from_meta(self._object_dir, object_id=normalized, meta=meta)
            if _artifact_exists(artifact):
                with self._lock:
                    self._objects[normalized] = artifact
                return artifact
        candidate = object_storage_path(self._object_dir, object_id=normalized, fmt="bin")
        if candidate.exists():
            artifact = ObjectArtifact(
                object_id=normalized,
                path=str(candidate),
                format=normalize_object_format(candidate.suffix, source_name=candidate.name, default="bin"),
                size_bytes=candidate.stat().st_size,
                created_at=utc_now(),
                storage_backend="file",
            )
            with self._lock:
                self._objects[normalized] = artifact
            return artifact
        raise KeyError("object not found")

    def _resolve_memory_object_refs_in_payload_locked(self, payload: Any) -> Any:
        return payload

    def _prepare_managed_globals_value_for_subprocess_locked(self, value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: self._prepare_managed_globals_value_for_subprocess_locked(item)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [self._prepare_managed_globals_value_for_subprocess_locked(item) for item in value]
        if isinstance(value, tuple):
            return tuple(self._prepare_managed_globals_value_for_subprocess_locked(item) for item in value)
        return value

    def _register_stored_result_artifact_locked(self, result: StoredResultArtifact) -> StoredResultArtifact:
        if result.storage_backend == "segment":
            artifact = ObjectArtifact(
                object_id=result.object_id,
                path="",
                format=result.format,
                size_bytes=result.size_bytes,
                created_at=utc_now(),
                storage_backend="segment",
                segment_path=str(_segment_path_from_relpath(self._object_dir, result.segment_relpath)),
                segment_offset=result.segment_offset,
                segment_length=result.segment_length,
            )
        else:
            artifact = ObjectArtifact(
                object_id=result.object_id,
                path=str(object_storage_path(self._object_dir, object_id=result.object_id, fmt=result.format)),
                format=result.format,
                size_bytes=result.size_bytes,
                created_at=utc_now(),
                storage_backend="file",
            )
        self._objects[result.object_id] = artifact
        return result

    def _stream_result_value(self, result: Any) -> Any:
        if isinstance(result, StoredResultArtifact):
            raise ValueError("service stream item exceeds inline result limit; stream does not support DataRef or large result items")
        return result

    @staticmethod
    def _stream_event_data_value(
        result: Any,
        *,
        serialization_mode: str = "",
        inline_result_limit_bytes: int = 0,
    ) -> Any:
        if result is None:
            return {}
        mode = str(serialization_mode or "").strip().lower()
        if not mode or mode == "legacy_v1" or is_inline_transport_carrier(result):
            return result
        limit = max(1, int(inline_result_limit_bytes or get_payload_policy("result").inline_result_hard_limit_bytes))
        transport = encode_transport_payload_bytes(
            result,
            mode=mode,
            context="service stream item",
            limit_bytes=limit,
        )
        raw = bytes(transport.payload or b"")
        return make_validated_inline_transport_carrier(
            codec=str(transport.codec or ""),
            payload=raw,
            content_size=len(raw),
            payload_mode="result",
            context="service_result",
        )

    @staticmethod
    def _encode_stream_line(event: Dict[str, object]) -> bytes:
        def _json_safe(value: Any) -> Any:
            if is_inline_transport_carrier(value):
                meta = dict(value.get(INLINE_TRANSPORT_CARRIER_SENTINEL) or {})
                meta["content_bytes"] = _adapt_blob_for_json_transport(meta.get("content_bytes", b""))
                return {INLINE_TRANSPORT_CARRIER_SENTINEL: meta}
            if isinstance(value, dict):
                return {key: _json_safe(item) for key, item in value.items()}
            if isinstance(value, list):
                return [_json_safe(item) for item in value]
            if isinstance(value, tuple):
                return [_json_safe(item) for item in value]
            return value

        return json.dumps(serialize_arrow_compatible(_json_safe(event)), ensure_ascii=False).encode("utf-8") + b"\n"

    def _encode_checked_stream_item_line(self, event: Dict[str, object], *, inline_result_limit_bytes: int = 0) -> bytes:
        line = self._encode_stream_line(event)
        limit = max(
            1,
            int(inline_result_limit_bytes or get_payload_policy("result").inline_result_hard_limit_bytes),
        )
        size = len(line)
        if size > limit:
            raise ValueError(
                f"service stream item exceeds inline result limit: size_bytes={size} limit_bytes={limit}; "
                "stream does not support large result items"
            )
        return line

    def _dependency_dir_for_code_version(self, code_version: str) -> Path:
        return _code_dependency_dir(self._artifact_dir, code_version=code_version)

    def _get_live_code_artifact_locked(self, code_version: str) -> Optional[CodeArtifact]:
        normalized_code_version = str(code_version or "").strip()
        if not normalized_code_version:
            return None
        artifact = self._codes.get(normalized_code_version)
        if artifact is None:
            return None
        if _code_artifact_exists(artifact):
            return artifact
        self._codes.pop(normalized_code_version, None)
        self._client_code_tokens = {
            key: value for key, value in self._client_code_tokens.items() if key[1] != normalized_code_version
        }
        self._client_code_managed_globals = {
            key: value for key, value in self._client_code_managed_globals.items() if key[1] != normalized_code_version
        }
        return None

    def _validate_managed_global_names(self, managed_global_names: Sequence[str], *, module: Any) -> None:
        normalized_names = _normalize_managed_global_names(managed_global_names)
        if not normalized_names:
            return
        if _resolve_apply_managed_globals_hook(module) is not None:
            return
        missing = [name for name in normalized_names if not hasattr(module, name)]
        if missing:
            raise ValueError(f"managed globals not found in entry module: {missing}")

    def _validate_artifact_methods(
        self,
        artifact: CodeArtifact,
        *,
        dependency_path: str,
        managed_global_names: Sequence[str] = (),
        prepare_scope: str = "",
        prepare_key: str = "",
    ) -> Dict[str, Tuple[str, str]]:
        executor_host = self._executor_host
        if executor_host is not None and executor_host.is_alive() and hasattr(executor_host, "prepare_artifact"):
            artifact_spec = {
                    "artifact_path": artifact.path,
                    "entry_module": artifact.entry_module,
                    "package_format": artifact.package_format,
                    "dependency_path": dependency_path,
                    "dependency_policy_mode": artifact.dependency_policy_mode,
                    "export_mode": artifact.export_mode,
                    "export_methods": list(artifact.export_methods),
                    "export_decorator": artifact.export_decorator,
                    "entry_callable": artifact.entry_callable,
                    "source_kind": artifact.source_kind,
                    "managed_global_names": list(managed_global_names or ()),
                    "prepare_scope": str(prepare_scope or ""),
                    "prepare_key": str(prepare_key or ""),
            }
            prepare_started_at = time.perf_counter()
            try:
                resp = executor_host.prepare_artifact(
                    artifact_spec=artifact_spec,
                    timeout_sec=600.0,
                    scope=prepare_scope,
                    key=prepare_key,
                )
            except Exception as exc:
                elapsed_sec = time.perf_counter() - prepare_started_at
                logger.warning(
                    "node artifact prepare request failed scope=%s key=%s code_version=%s artifact_path=%s "
                    "entry_module=%s entry_callable=%s package_format=%s dependency_policy_mode=%s "
                    "dependency_path=%s managed_global_count=%s elapsed_sec=%.3f err=%r",
                    str(prepare_scope or ""),
                    str(prepare_key or ""),
                    str(artifact.code_version or ""),
                    str(artifact.path or ""),
                    str(artifact.entry_module or ""),
                    str(artifact.entry_callable or ""),
                    str(artifact.package_format or ""),
                    str(artifact.dependency_policy_mode or ""),
                    str(dependency_path or ""),
                    len(tuple(managed_global_names or ())),
                    elapsed_sec,
                    exc,
                )
                raise
            elapsed_sec = time.perf_counter() - prepare_started_at
            if elapsed_sec >= 2.0:
                logger.warning(
                    "node artifact prepare request slow scope=%s key=%s code_version=%s artifact_path=%s "
                    "entry_module=%s entry_callable=%s package_format=%s dependency_policy_mode=%s "
                    "dependency_path=%s managed_global_count=%s elapsed_sec=%.3f ok=%s",
                    str(prepare_scope or ""),
                    str(prepare_key or ""),
                    str(artifact.code_version or ""),
                    str(artifact.path or ""),
                    str(artifact.entry_module or ""),
                    str(artifact.entry_callable or ""),
                    str(artifact.package_format or ""),
                    str(artifact.dependency_policy_mode or ""),
                    str(dependency_path or ""),
                    len(tuple(managed_global_names or ())),
                    elapsed_sec,
                    bool(resp.get("ok", False)),
                )
            if not resp.get("ok", False):
                error = str(resp.get("error", "artifact prepare failed") or "artifact prepare failed")
                if bool(resp.get("user_error", False)):
                    raise ValueError(error)
                context = "artifact prepare failed"
                normalized_scope = str(prepare_scope or "").strip()
                normalized_key = str(prepare_key or "").strip()
                if normalized_scope or normalized_key:
                    context += f" scope={normalized_scope or '-'} key={normalized_key or '-'}"
                raise RuntimeError(f"{context}: {error}")
            raw_methods = dict(resp.get("methods") or {})
            return {
                str(name): (
                    str((info or ("", ""))[0] if isinstance(info, (list, tuple)) and info else ""),
                    str((info or ("", ""))[1] if isinstance(info, (list, tuple)) and len(info) > 1 else ""),
                )
                for name, info in raw_methods.items()
            }

        module = None
        try:
            module, methods = _discover_callable_methods(
                artifact.path,
                entry_module=artifact.entry_module,
                package_format=artifact.package_format,
                dependency_path=dependency_path,
                export_mode=artifact.export_mode,
                export_methods=artifact.export_methods,
                export_decorator=artifact.export_decorator,
                entry_callable=artifact.entry_callable,
                source_kind=artifact.source_kind,
            )
            self._validate_managed_global_names(managed_global_names, module=module)
            return methods
        finally:
            extracted_dir = str(getattr(module, "__pycloud_temp_extract_dir__", "") or "").strip() if module is not None else ""
            _purge_loaded_artifact_modules(
                artifact.path,
                entry_module=artifact.entry_module,
                package_format=artifact.package_format,
                dependency_path=dependency_path,
                extra_prefixes=([extracted_dir] if extracted_dir else []),
            )

    def _discard_new_code_artifact(self, artifact: CodeArtifact, *, cached: bool) -> None:
        if cached:
            return
        with self._lock:
            if self._codes.get(artifact.code_version) is artifact:
                self._codes.pop(artifact.code_version, None)
        shutil.rmtree(_code_variant_dir(self._artifact_dir, code_version=artifact.code_version), ignore_errors=True)
        if artifact.dependency_path:
            shutil.rmtree(artifact.dependency_path, ignore_errors=True)

    def _ensure_artifact_ready(
        self,
        artifact: CodeArtifact,
        *,
        dependency_policy_mode: str = "",
        dependency_allowlist: Sequence[str],
        managed_global_names: Sequence[str] = (),
        prepare_scope: str = "",
        prepare_key: str = "",
    ) -> Dict[str, Tuple[str, str]]:
        normalized_managed_global_names = _normalize_managed_global_names(managed_global_names)
        normalized_allowlist = _normalize_dependency_allowlist(dependency_allowlist)
        normalized_policy_mode = _normalize_dependency_policy_mode(
            dependency_policy_mode or artifact.dependency_policy_mode,
            dependency_allowlist=normalized_allowlist or artifact.dependency_allowlist,
        )
        installed_dependency_path = str(artifact.dependency_path or "").strip()
        effective_allowlist = (
            _normalize_dependency_allowlist([*artifact.dependency_allowlist, *normalized_allowlist])
            if _dependency_policy_allows_install(normalized_policy_mode)
            else ()
        )

        created_dir = False
        candidate_dependency_path = installed_dependency_path
        if effective_allowlist and (not candidate_dependency_path or effective_allowlist != artifact.dependency_allowlist):
            target_dir = self._dependency_dir_for_code_version(artifact.code_version)
            try:
                _install_dependency_allowlist(effective_allowlist, target_dir=target_dir)
            except Exception as install_exc:
                if _is_user_artifact_error(install_exc):
                    raise ValueError(
                        _describe_artifact_error(
                            install_exc,
                            entry_module=artifact.entry_module,
                            entry_callable=artifact.entry_callable,
                            package_format=artifact.package_format,
                            dependency_policy_mode=normalized_policy_mode,
                            install_failed=True,
                        )
                    ) from install_exc
                raise
            created_dir = True
            candidate_dependency_path = str(target_dir)

        def _cache_key(path: str) -> Tuple[str, str, str, Tuple[str, ...], Tuple[str, ...], str, str]:
            return (
                str(artifact.code_version or ""),
                str(path or ""),
                str(normalized_policy_mode or ""),
                tuple(effective_allowlist or ()),
                tuple(normalized_managed_global_names or ()),
                str(prepare_scope or "").strip().lower(),
                str(prepare_key or "").strip(),
            )

        cache_key = _cache_key(candidate_dependency_path)
        cached_method_info = self._artifact_method_cache.get(cache_key)
        if cached_method_info is not None:
            return dict(cached_method_info)

        try:
            method_info = self._validate_artifact_methods(
                artifact,
                dependency_path=candidate_dependency_path,
                managed_global_names=normalized_managed_global_names,
                prepare_scope=prepare_scope,
                prepare_key=prepare_key,
            )
        except Exception as exc:
            if not effective_allowlist or not _missing_import_name(exc):
                if created_dir:
                    shutil.rmtree(candidate_dependency_path, ignore_errors=True)
                if _is_user_artifact_error(exc):
                    raise ValueError(
                        _describe_artifact_error(
                            exc,
                            entry_module=artifact.entry_module,
                            entry_callable=artifact.entry_callable,
                            package_format=artifact.package_format,
                            dependency_policy_mode=normalized_policy_mode,
                        )
                    ) from exc
                raise

            if not effective_allowlist:
                if created_dir:
                    shutil.rmtree(candidate_dependency_path, ignore_errors=True)
                if _is_user_artifact_error(exc):
                    raise ValueError(
                        _describe_artifact_error(
                            exc,
                            entry_module=artifact.entry_module,
                            entry_callable=artifact.entry_callable,
                            package_format=artifact.package_format,
                            dependency_policy_mode=normalized_policy_mode,
                        )
                    ) from exc
                raise

            target_dir = self._dependency_dir_for_code_version(artifact.code_version)
            try:
                _install_dependency_allowlist(effective_allowlist, target_dir=target_dir)
                method_info = self._validate_artifact_methods(
                    artifact,
                    dependency_path=str(target_dir),
                    managed_global_names=normalized_managed_global_names,
                    prepare_scope=prepare_scope,
                    prepare_key=prepare_key,
                )
            except Exception as repair_exc:
                if created_dir or target_dir.exists():
                    shutil.rmtree(target_dir, ignore_errors=True)
                if _is_user_artifact_error(repair_exc):
                    raise ValueError(
                        _describe_artifact_error(
                            repair_exc,
                            entry_module=artifact.entry_module,
                            entry_callable=artifact.entry_callable,
                            package_format=artifact.package_format,
                            dependency_policy_mode=normalized_policy_mode,
                            install_failed=True,
                        )
                    ) from repair_exc
                raise

            artifact.dependency_policy_mode = normalized_policy_mode
            artifact.dependency_allowlist = effective_allowlist
            artifact.dependency_path = str(target_dir)
            _write_code_meta(self._artifact_dir, artifact)
            self._artifact_method_cache[_cache_key(artifact.dependency_path)] = dict(method_info)
            return method_info

        artifact.dependency_policy_mode = normalized_policy_mode
        if effective_allowlist and candidate_dependency_path:
            artifact.dependency_allowlist = effective_allowlist
            artifact.dependency_path = candidate_dependency_path
            _write_code_meta(self._artifact_dir, artifact)
        elif artifact.dependency_path and not effective_allowlist:
            artifact.dependency_path = ""
            artifact.dependency_allowlist = ()
            _write_code_meta(self._artifact_dir, artifact)
        self._artifact_method_cache[_cache_key(artifact.dependency_path or candidate_dependency_path)] = dict(method_info)
        return method_info

    def service_worker_used(self) -> int:
        with self._lock:
            active = sum(
                max(0, int(session.worker_count or 0))
                for session in self._services.values()
                if session.is_running()
            )
            return active + max(0, int(self._service_worker_reserved))

    def service_worker_available(self) -> int:
        return max(0, int(self.service_worker_capacity) - int(self.service_worker_used()))

    @staticmethod
    def _service_inflight_locked(session: ServiceSession) -> int:
        received = max(0, int(session.request_count or 0))
        returned = max(0, int(session.returned_count or 0))
        return max(0, received - returned)

    @staticmethod
    def _task_pool_inflight_locked(pool: TaskPoolState) -> int:
        received = max(0, int(pool.task_count or 0))
        returned = max(0, int(pool.returned_count or 0))
        return max(0, received - returned)

    @staticmethod
    def _pool_task_is_terminal_status(status: int) -> bool:
        return int(status) in {
            int(pb2.TASK_STATUS_SUCCEEDED),
            int(pb2.TASK_STATUS_FAILED_USER),
            int(pb2.TASK_STATUS_FAILED_INFRA),
            int(pb2.TASK_STATUS_CANCELLED),
        }

    @staticmethod
    def _pool_task_is_active_status(status: int) -> bool:
        return int(status) in {
            int(pb2.TASK_STATUS_QUEUED),
            int(pb2.TASK_STATUS_RUNNING),
        }

    def _node_queue_occupancy_locked(self) -> int:
        service_inflight = sum(self._service_inflight_locked(session) for session in self._services.values())
        pool_active = len(self._active_pool_task_ids)
        return service_inflight + pool_active + len(self._pool_task_reserved_ids)

    def task_pool_worker_used(self) -> int:
        with self._lock:
            active = sum(
                max(0, int(pool.worker_count or 0))
                for pool in self._task_pools.values()
                if pool.is_running()
            )
            return active + max(0, int(self._task_pool_worker_reserved))

    def task_pool_worker_available(self) -> int:
        return max(0, int(self.task_pool_worker_capacity) - int(self.task_pool_worker_used()))

    def task_pool_reports(self) -> Dict[str, NodeTaskPoolInfo]:
        with self._lock:
            task_stats = self._collect_registrar_task_stats_locked()
            inflight_by_pool = dict(task_stats["inflight_by_pool"])
            rows = [
                (pool, inflight_by_pool.get(pool.pool_id, self._task_pool_inflight_locked(pool)))
                for pool in self._task_pools.values()
                if pool.is_running() or bool(pool.timing_metrics) or str(pool.stop_reason or "").strip()
            ]
        return {
            pool.pool_id: _build_task_pool_info(pool, in_flight=in_flight)
            for pool, in_flight in rows
        }

    def _get_code_write_lock(self, code_version: str) -> threading.Lock:
        key = str(code_version or "").strip()
        with self._lock:
            lock = self._code_write_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._code_write_locks[key] = lock
            return lock

    def _get_code_content_write_lock(self, code_version: str) -> threading.Lock:
        key = f"content:{_code_content_storage_key(code_version)}"
        with self._lock:
            lock = self._code_write_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._code_write_locks[key] = lock
            return lock

    def _get_object_write_lock(self, object_id: str) -> threading.Lock:
        key = str(object_id or "").strip()
        with self._lock:
            lock = self._object_write_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._object_write_locks[key] = lock
            return lock

    def task_pool(self, pool_id: str) -> TaskPoolState:
        normalized = str(pool_id or "").strip()
        with self._lock:
            pool = self._task_pools.get(normalized)
            if pool is None:
                raise KeyError("task pool not found")
            return pool

    def get_task_pool_status(self, pool_id: str) -> TaskPoolState:
        """Compatibility accessor returning the live task-pool state object."""
        return self.task_pool(pool_id)

    def task_pool_status_info(self, pool_id: str) -> Dict[str, object]:
        self._drain_executor_events()
        pool = self.task_pool(pool_id)
        inflight = 0
        with self._lock:
            for task in self._pool_tasks.values():
                if str(task.client_id or "").strip() != pool.pool_id:
                    continue
                if int(task.status) == int(pb2.TASK_STATUS_RUNNING):
                    inflight += 1
        return _build_task_pool_status_info(pool, in_flight=inflight)

    def _extract_archive(self, *, archive_path: Path, package_format: str, out_dir: Path) -> None:
        if out_dir.exists():
            shutil.rmtree(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        root = out_dir.resolve()

        def _safe_join(name: str) -> Path:
            candidate = (root / name).resolve()
            if candidate != root and root not in candidate.parents:
                raise ValueError(f"archive path escapes destination: {name}")
            return candidate

        def _apply_mode(path: Path, mode: int) -> None:
            normalized_mode = int(mode or 0) & 0o777
            if not normalized_mode:
                return
            with contextlib.suppress(OSError):
                path.chmod(normalized_mode)

        def _reject_unsupported_tar_member(member: tarfile.TarInfo) -> None:
            if member.issym() or member.islnk():
                raise ValueError(f"tar archive contains unsupported link entry: {member.name}")
            if member.isdev() or member.ischr() or member.isblk() or member.isfifo():
                raise ValueError(f"tar archive contains unsupported special entry: {member.name}")

        def _zip_info_mode(info: zipfile.ZipInfo) -> int:
            return (int(info.external_attr or 0) >> 16) & 0o777

        def _zip_info_is_symlink(info: zipfile.ZipInfo) -> bool:
            file_type = ((int(info.external_attr or 0) >> 16) & 0o170000)
            return file_type == stat.S_IFLNK

        if package_format in ("zip", "whl"):
            with zipfile.ZipFile(archive_path, "r") as zf:
                for info in zf.infolist():
                    target = _safe_join(info.filename)
                    if _zip_info_is_symlink(info):
                        raise ValueError(f"zip archive contains unsupported link entry: {info.filename}")
                    if info.is_dir():
                        target.mkdir(parents=True, exist_ok=True)
                        _apply_mode(target, _zip_info_mode(info))
                        continue
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with zf.open(info, "r") as src, target.open("wb") as dst:
                        shutil.copyfileobj(src, dst)
                    _apply_mode(target, _zip_info_mode(info))
            return

        if package_format == "tar.gz":
            with tarfile.open(archive_path, "r:gz") as tf:
                for member in tf.getmembers():
                    target = _safe_join(member.name)
                    _reject_unsupported_tar_member(member)
                    if member.isdir():
                        target.mkdir(parents=True, exist_ok=True)
                        _apply_mode(target, member.mode)
                        continue
                    if not member.isfile():
                        raise ValueError(f"tar archive contains unsupported member type: {member.name}")
                    target.parent.mkdir(parents=True, exist_ok=True)
                    extracted = tf.extractfile(member)
                    if extracted is None:
                        raise ValueError(f"tar archive member could not be read: {member.name}")
                    with extracted, target.open("wb") as dst:
                        shutil.copyfileobj(extracted, dst)
                    _apply_mode(target, member.mode)
            return

        raise ValueError(f"unsupported package format for extraction: {package_format}")

    def put_code_from_uploaded_file(
        self,
        *,
        client_id: str,
        sha256: str,
        runtime: str,
        entry_module: str,
        entry_callable: str,
        package_format: str = "",
        export_mode: str = "",
        export_methods: Sequence[str] = (),
        export_decorator: str = "",
        dependency_policy_mode: str = "",
        dependency_allowlist: Sequence[str] = (),
        managed_global_names: Sequence[str] = (),
        code_token: str = "",
        uploaded_path: str,
        actual_sha256: str,
        size_bytes: int,
        validate_load: bool = False,
    ) -> Tuple[CodeArtifact, bool]:
        expected = str(sha256 or "").replace("sha256:", "").strip().lower()
        digest = str(actual_sha256 or "").strip().lower()
        if not digest:
            raise ValueError("empty uploaded artifact")
        if expected and expected != digest:
            raise ValueError(f"sha256 mismatch: expected={expected}, actual={digest}")

        normalized_format = _normalize_package_format(package_format, uploaded_path)
        normalized_runtime = _validate_python_runtime_or_raise(
            node_python_version=self.python_version,
            runtime=runtime,
        )
        normalized_callable = str(entry_callable or "").strip() or "run"
        normalized_module = str(entry_module or "").strip()
        if not normalized_module and normalized_format == "py":
            normalized_module = "artifact"
        if normalized_format in ("tar.gz", "zip", "whl") and not normalized_module:
            raise ValueError(f"entry_module is required for {normalized_format} artifact")
        if normalized_format == "bin":
            raise ValueError("unsupported package_format; expected py/tar.gz/zip/whl")

        normalized_export_mode, normalized_export_methods, normalized_export_decorator = _normalize_export_spec(
            mode=export_mode,
            methods=export_methods,
            decorator=export_decorator,
            entry_callable=normalized_callable,
        )
        normalized_dependency_allowlist = _normalize_dependency_allowlist(dependency_allowlist)
        normalized_dependency_policy_mode = _normalize_dependency_policy_mode(
            dependency_policy_mode,
            dependency_allowlist=normalized_dependency_allowlist,
        )
        normalized_managed_global_names = _normalize_managed_global_names(managed_global_names)
        code_version = _code_version_from_digest(
            digest,
            runtime=normalized_runtime,
            entry_module=normalized_module,
            entry_callable=normalized_callable,
            package_format=normalized_format,
            export_mode=normalized_export_mode,
            export_methods=normalized_export_methods,
            export_decorator=normalized_export_decorator,
            dependency_policy_mode=normalized_dependency_policy_mode,
            dependency_allowlist=normalized_dependency_allowlist,
        )
        content_lock = self._get_code_content_write_lock(code_version)
        variant_lock = self._get_code_write_lock(code_version)
        with content_lock, variant_lock:
            with self._lock:
                existing = self._codes.get(code_version)
                if existing is not None:
                    if validate_load:
                        self._ensure_artifact_ready(
                            existing,
                            dependency_policy_mode=normalized_dependency_policy_mode,
                            dependency_allowlist=normalized_dependency_allowlist,
                            managed_global_names=normalized_managed_global_names,
                        )
                    if str(client_id or "").strip():
                        self._register_client_code_token_locked(
                            client_id=client_id,
                            code_version=code_version,
                            code_token=code_token,
                        )
                        self._register_client_code_managed_globals_locked(
                            client_id=client_id,
                            code_version=code_version,
                            runtime_key="",
                            managed_global_names=normalized_managed_global_names,
                        )
                    return existing, True

            tmp_path = _path(uploaded_path)
            if not tmp_path.exists():
                raise ValueError(f"uploaded file missing: {uploaded_path}")

            now = utc_now()
            code_dir = _code_content_dir(self._artifact_dir, code_version=code_version)
            variant_dir = _code_variant_dir(self._artifact_dir, code_version=code_version)
            cleanup_paths: List[Path] = [variant_dir]
            code_dir.mkdir(parents=True, exist_ok=True)
            variant_dir.mkdir(parents=True, exist_ok=True)
            _code_data_dir(self._artifact_dir, code_version=code_version).mkdir(parents=True, exist_ok=True)
            if normalized_format == "py":
                final_path = _code_exec_path(self._artifact_dir, code_version=code_version, package_format=normalized_format)
                final_path.parent.mkdir(parents=True, exist_ok=True)
                if final_path.exists():
                    tmp_path.unlink(missing_ok=True)
                else:
                    os.replace(str(tmp_path), str(final_path))
                artifact_exec_path = str(final_path)
            else:
                archive_path = _code_archive_path(self._artifact_dir, code_version=code_version, package_format=normalized_format)
                if archive_path.exists():
                    tmp_path.unlink(missing_ok=True)
                else:
                    os.replace(str(tmp_path), str(archive_path))
                extract_dir = _code_exec_path(self._artifact_dir, code_version=code_version, package_format=normalized_format)
                if not extract_dir.exists():
                    self._extract_archive(archive_path=archive_path, package_format=normalized_format, out_dir=extract_dir)
                artifact_exec_path = str(extract_dir)

            artifact = CodeArtifact(
                code_version=code_version,
                path=artifact_exec_path,
                runtime=normalized_runtime,
                entry_module=normalized_module,
                entry_callable=normalized_callable,
                package_format=normalized_format,
                export_mode=normalized_export_mode,
                export_methods=normalized_export_methods,
                export_decorator=normalized_export_decorator,
                dependency_policy_mode=normalized_dependency_policy_mode,
                dependency_allowlist=normalized_dependency_allowlist,
                dependency_path="",
                size_bytes=max(0, int(size_bytes)),
                created_at=now,
            )
            if validate_load:
                try:
                    self._ensure_artifact_ready(
                        artifact,
                        dependency_policy_mode=normalized_dependency_policy_mode,
                        dependency_allowlist=normalized_dependency_allowlist,
                        managed_global_names=normalized_managed_global_names,
                    )
                except Exception:
                    for target in cleanup_paths:
                        if target.is_dir():
                            shutil.rmtree(target, ignore_errors=True)
                        else:
                            target.unlink(missing_ok=True)
                    if artifact.dependency_path:
                        shutil.rmtree(artifact.dependency_path, ignore_errors=True)
                    raise
            with self._lock:
                self._codes[code_version] = artifact
                if str(client_id or "").strip():
                    self._register_client_code_token_locked(
                        client_id=client_id,
                        code_version=code_version,
                        code_token=code_token,
                    )
                    self._register_client_code_managed_globals_locked(
                        client_id=client_id,
                        code_version=code_version,
                        runtime_key="",
                        managed_global_names=normalized_managed_global_names,
                    )
            _write_code_meta(self._artifact_dir, artifact)
            return artifact, False

    def put_object_from_uploaded_file(
        self,
        *,
        object_id: str,
        format: str = "",
        uploaded_path: str,
        actual_sha256: str,
        size_bytes: int,
    ) -> Tuple[ObjectArtifact, bool]:
        expected = normalize_object_id(object_id)
        digest = str(actual_sha256 or "").strip().lower()
        if not digest:
            raise ValueError("empty uploaded object")
        validate_object_size_bytes(size_bytes, context="object upload")
        actual_object_id = object_id_from_sha256_hex(digest)
        if expected and expected != actual_object_id:
            raise ValueError(f"sha256 mismatch: expected={expected}, actual={actual_object_id}")

        tmp_path = _path(uploaded_path)
        if not tmp_path.exists():
            raise ValueError(f"uploaded object missing: {uploaded_path}")

        normalized_format = normalize_object_format(format, source_name=uploaded_path, default="bin")
        object_lock = self._get_object_write_lock(actual_object_id)
        with object_lock:
            with self._lock:
                existing = self._objects.get(actual_object_id)
                if existing is not None and _artifact_exists(existing):
                    return existing, True
            meta = _load_object_meta(self._object_dir, object_id=actual_object_id)
            if meta:
                artifact = _object_artifact_from_meta(self._object_dir, object_id=actual_object_id, meta=meta)
                if _artifact_exists(artifact):
                    with self._lock:
                        self._objects[actual_object_id] = artifact
                    return artifact, True

            now = utc_now()
            if max(0, int(size_bytes or 0)) <= max(0, int(self._object_segment_max_bytes)):
                result = _append_file_to_segment(
                    self._object_dir,
                    object_id=actual_object_id,
                    fmt=normalized_format,
                    source_path=tmp_path,
                    size_bytes=max(0, int(size_bytes or 0)),
                    materialize_as="path",
                    created_at=now,
                )
                tmp_path.unlink(missing_ok=True)
                artifact = ObjectArtifact(
                    object_id=actual_object_id,
                    path="",
                    format=normalized_format,
                    size_bytes=result.size_bytes,
                    created_at=now,
                    storage_backend="segment",
                    segment_path=str(_segment_path_from_relpath(self._object_dir, result.segment_relpath)),
                    segment_offset=result.segment_offset,
                    segment_length=result.segment_length,
                )
                with self._lock:
                    self._objects[actual_object_id] = artifact
                return artifact, False

            final_path = object_storage_path(self._object_dir, object_id=actual_object_id, fmt=normalized_format)
            final_path.parent.mkdir(parents=True, exist_ok=True)
            if final_path.exists():
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass
                _write_object_meta(
                    self._object_dir,
                    object_id=actual_object_id,
                    fmt=normalized_format,
                    size_bytes=max(0, int(size_bytes)),
                    created_at=now,
                    last_at=now,
                )
                artifact = ObjectArtifact(
                    object_id=actual_object_id,
                    path=str(final_path),
                    format=normalized_format,
                    size_bytes=max(0, int(size_bytes)),
                    created_at=now,
                    storage_backend="file",
                )
                with self._lock:
                    self._objects[actual_object_id] = artifact
                return artifact, True

            os.replace(str(tmp_path), str(final_path))
            _write_object_meta(
                self._object_dir,
                object_id=actual_object_id,
                fmt=normalized_format,
                size_bytes=max(0, int(size_bytes)),
                created_at=now,
                last_at=now,
            )
            artifact = ObjectArtifact(
                object_id=actual_object_id,
                path=str(final_path),
                format=normalized_format,
                size_bytes=max(0, int(size_bytes)),
                created_at=now,
                storage_backend="file",
            )
            with self._lock:
                self._objects[actual_object_id] = artifact
            return artifact, False

    def put_code(
        self,
        *,
        client_id: str = "",
        sha256: str,
        runtime: str,
        entry_module: str,
        entry_callable: str,
        package_format: str = "",
        export_mode: str = "",
        export_methods: Optional[Sequence[str]] = None,
        export_decorator: str = "",
        dependency_policy_mode: str = "",
        dependency_allowlist: Sequence[str] = (),
        managed_global_names: Sequence[str] = (),
        code_token: str = "",
        chunks: Iterable[bytes],
        validate_load: bool = False,
    ) -> Tuple[CodeArtifact, bool]:
        h = hashlib.sha256()
        size = 0
        suffix = _package_suffix(package_format)
        fd, tmp_name = tempfile.mkstemp(prefix="pycloud-upload-", suffix=suffix, dir=str(self._artifact_dir))
        os.close(fd)
        tmp_path = _path(tmp_name)
        try:
            with tmp_path.open("wb") as fp:
                for part in chunks:
                    if not part:
                        continue
                    h.update(part)
                    fp.write(part)
                    size += len(part)
            return self.put_code_from_uploaded_file(
                client_id=client_id,
                sha256=sha256,
                runtime=runtime,
                entry_module=entry_module,
                entry_callable=entry_callable,
                package_format=package_format,
                export_mode=export_mode,
                export_methods=list(export_methods or ()),
                export_decorator=export_decorator,
                dependency_policy_mode=dependency_policy_mode,
                dependency_allowlist=dependency_allowlist,
                managed_global_names=managed_global_names,
                code_token=code_token,
                uploaded_path=str(tmp_path),
                actual_sha256=h.hexdigest(),
                size_bytes=size,
                validate_load=validate_load,
            )
        finally:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)

    def _remember_failed_service_create(
        self,
        *,
        service_id: str,
        owner_client_id: str,
        service_name: str,
        code_version: str,
        worker_count: int,
        heartbeat_timeout_sec: int,
        idle_ttl_sec: int,
        expose_http: bool,
        service_token: str,
        policy_id: str,
        managed_global_names: Sequence[str],
        reason: str,
    ) -> None:
        now = utc_now()
        session = ServiceSession(
            service_id=service_id,
            owner_client_id=owner_client_id,
            service_name=service_name or f"service-{service_id[:8]}",
            code_version=code_version,
            worker_count=max(1, int(worker_count or self.service_default_worker_count or 1)),
            heartbeat_timeout_sec=max(5, int(heartbeat_timeout_sec or self.service_default_heartbeat_timeout_sec or 30)),
            idle_ttl_sec=max(0, int(idle_ttl_sec or 0)),
            expose_http=bool(expose_http),
            service_token=service_token,
            http_base_url=f"{self.service_http_base_url}/svc/{service_id}" if (expose_http and self.service_http_base_url) else "",
            status=pb2.SERVICE_STATUS_STOPPED,
            created_at=now,
            last_heartbeat_at=now,
            lease_expire_at=now,
            token_node_instance_id=str(self.node_instance_id or ""),
            policy_id=str(policy_id or "").strip().lower() or "default_safe",
            executor_ready=False,
            alive_workers=0,
            managed_global_names=tuple(str(name) for name in managed_global_names or ()),
            stop_reason=str(reason or "create service failed"),
            failure_at=now,
        )
        with self._lock:
            self._services[service_id] = session
        self.request_infocenter_sync()

    def _remember_failed_task_pool_create(
        self,
        *,
        pool_id: str,
        owner_client_id: str,
        pool_name: str,
        code_version: str,
        task_method: str,
        worker_count: int,
        heartbeat_timeout_sec: int,
        idle_ttl_sec: int,
        pool_token: str,
        managed_global_names: Sequence[str],
        reason: str,
    ) -> None:
        now = utc_now()
        pool = TaskPoolState(
            pool_id=pool_id,
            owner_client_id=owner_client_id,
            pool_name=str(pool_name or f"task-pool-{pool_id[:8]}"),
            code_version=code_version,
            task_method=str(task_method or "run").strip() or "run",
            worker_count=max(1, int(worker_count or self.worker_capacity or 1)),
            heartbeat_timeout_sec=max(5, int(heartbeat_timeout_sec or 30)),
            idle_ttl_sec=max(0, int(idle_ttl_sec or 0)),
            pool_token=pool_token,
            status="STOPPED",
            created_at=now,
            last_heartbeat_at=now,
            lease_expire_at=now,
            token_node_instance_id=str(self.node_instance_id or ""),
            managed_global_names=tuple(str(name) for name in managed_global_names or ()),
            executor_ready=False,
            alive_workers=0,
            task_count=0,
            stop_reason=str(reason or "create task pool failed"),
            failure_at=now,
        )
        with self._lock:
            self._task_pools[pool_id] = pool
        self.request_infocenter_sync()

    def _reserve_worker_slots_for_create(
        self,
        *,
        capacity: int,
        reserved_attr: str,
        active_worker_count: int,
        requested_workers: int,
        exhausted_message: str,
        now: datetime,
    ) -> Tuple[int, Any]:
        self._ensure_executor_host_alive(now=now)
        with self._lock:
            reserved_workers = max(0, int(getattr(self, reserved_attr, 0) or 0))
            available_workers = max(0, int(capacity) - int(active_worker_count + reserved_workers))
            if available_workers <= 0:
                raise RuntimeError(exhausted_message)
            actual_workers = min(max(1, int(requested_workers or 1)), available_workers)
            setattr(self, reserved_attr, reserved_workers + actual_workers)
            executor_host = self._executor_host
        if executor_host is None:
            self._release_reserved_worker_slots(reserved_attr=reserved_attr, reserved=actual_workers)
            raise RuntimeError("executor host unavailable")
        return actual_workers, executor_host

    def _release_reserved_worker_slots(self, *, reserved_attr: str, reserved: int) -> None:
        if reserved <= 0:
            return
        with self._lock:
            setattr(self, reserved_attr, max(0, int(getattr(self, reserved_attr, 0) or 0) - int(reserved)))

    def _create_executor_session_skeleton(
        self,
        *,
        create_executor: Callable[[], None],
        preload_executor: Optional[Callable[[], None]],
        stop_executor: Callable[[], None],
        reserved_attr: str,
        reserved: int,
    ) -> float:
        # Low-frequency create skeleton only: reserve, create, optional preload,
        # rollback on failure. Submit/call/result hot paths intentionally stay
        # outside this helper to avoid node runtime coupling and perf risk.
        executor_create_started = time.monotonic()
        try:
            create_executor()
            if preload_executor is not None:
                preload_executor()
        except Exception:
            self._release_reserved_worker_slots(reserved_attr=reserved_attr, reserved=reserved)
            with contextlib.suppress(Exception):
                stop_executor()
            raise
        return (time.monotonic() - executor_create_started) * 1000.0

    def has_code_version(self, code_version: str) -> bool:
        with self._lock:
            return code_version in self._codes

    def _ensure_service_name_available_locked(self, *, service_name: str, service_id: str) -> None:
        normalized_name = str(service_name or "").strip()
        if not normalized_name:
            return
        normalized_service_id = str(service_id or "").strip()
        for existing in self._services.values():
            if str(existing.service_id or "").strip() == normalized_service_id:
                continue
            if str(existing.service_name or "").strip() != normalized_name:
                continue
            if not existing.is_running():
                continue
            raise RuntimeError(
                "service_name already exists on this node: "
                f"service_name={normalized_name!r} existing_service_id={existing.service_id!r}"
            )

    def _create_request_table_locked(self, kind: str) -> Dict[str, _CreateRequestRecord]:
        normalized = str(kind or "").strip()
        if normalized == "service":
            return self._service_create_requests
        if normalized == "task_pool":
            return self._task_pool_create_requests
        raise ValueError(f"unknown create request kind: {kind!r}")

    def _create_request_resource_exists_locked(self, *, kind: str, resource_id: str) -> bool:
        normalized_kind = str(kind or "").strip()
        normalized_id = str(resource_id or "").strip()
        if not normalized_id:
            return False
        if normalized_kind == "service":
            session = self._services.get(normalized_id)
            return bool(session is not None and session.status != pb2.SERVICE_STATUS_STOPPED)
        if normalized_kind == "task_pool":
            pool = self._task_pools.get(normalized_id)
            return bool(pool is not None and str(pool.status or "").upper() != "STOPPED")
        return False

    def _prune_create_requests_locked(self, kind: str = "") -> None:
        kinds = [str(kind or "").strip()] if str(kind or "").strip() else ["service", "task_pool"]
        for current_kind in kinds:
            table = self._create_request_table_locked(current_kind)
            if not table:
                continue
            for request_id, record in list(table.items()):
                if record.status == "SUCCEEDED":
                    if not self._create_request_resource_exists_locked(kind=current_kind, resource_id=record.resource_id):
                        table.pop(request_id, None)
                        continue
            overflow = len(table) - CREATE_REQUEST_MAX_RECORDS_PER_KIND
            if overflow <= 0:
                continue
            removable = sorted(
                (
                    (rid, rec)
                    for rid, rec in table.items()
                    if rec.status != "CREATING"
                ),
                key=lambda item: float(item[1].updated_at_monotonic or item[1].created_at_monotonic or 0.0),
            )
            for request_id, _record in removable[:overflow]:
                table.pop(request_id, None)
            overflow = len(table) - CREATE_REQUEST_MAX_RECORDS_PER_KIND
            if overflow <= 0:
                continue
            stale_creating = sorted(
                table.items(),
                key=lambda item: float(item[1].updated_at_monotonic or item[1].created_at_monotonic or 0.0),
            )
            for request_id, _record in stale_creating[:overflow]:
                table.pop(request_id, None)

    def _drop_create_requests_for_resource_locked(self, *, kind: str, resource_id: str) -> None:
        normalized_id = str(resource_id or "").strip()
        if not normalized_id:
            return
        table = self._create_request_table_locked(kind)
        for request_id, record in list(table.items()):
            if record.status == "SUCCEEDED" and str(record.resource_id or "").strip() == normalized_id:
                table.pop(request_id, None)

    def _begin_create_request_locked(
        self,
        *,
        kind: str,
        create_request_id: str,
        fingerprint: str,
    ) -> Tuple[Optional[_CreateRequestRecord], bool]:
        normalized_id = str(create_request_id or "").strip()
        if not normalized_id:
            return None, True
        self._prune_create_requests_locked(kind)
        table = self._create_request_table_locked(kind)
        record = table.get(normalized_id)
        if record is None:
            record = _CreateRequestRecord(kind=str(kind or "").strip(), fingerprint=str(fingerprint or ""))
            table[normalized_id] = record
            return record, True
        if record.fingerprint != str(fingerprint or ""):
            raise RuntimeError(f"{kind} create_request_id collision")
        return record, False

    def _finish_create_request(
        self,
        *,
        kind: str,
        create_request_id: str,
        fingerprint: str,
        resource_id: str,
    ) -> None:
        normalized_id = str(create_request_id or "").strip()
        if not normalized_id:
            return
        with self._cv:
            table = self._create_request_table_locked(kind)
            record = table.get(normalized_id)
            if record is None:
                record = _CreateRequestRecord(kind=str(kind or "").strip(), fingerprint=str(fingerprint or ""))
                table[normalized_id] = record
            record.status = "SUCCEEDED"
            record.resource_id = str(resource_id or "")
            record.error = ""
            record.updated_at_monotonic = time.monotonic()
            self._prune_create_requests_locked(kind)
            self._cv.notify_all()

    def _accept_create_request(
        self,
        *,
        kind: str,
        create_request_id: str,
        fingerprint: str,
        resource_id: str,
    ) -> None:
        normalized_id = str(create_request_id or "").strip()
        if not normalized_id:
            return
        with self._cv:
            table = self._create_request_table_locked(kind)
            record = table.get(normalized_id)
            if record is None:
                record = _CreateRequestRecord(kind=str(kind or "").strip(), fingerprint=str(fingerprint or ""))
                table[normalized_id] = record
            record.status = "CREATING"
            record.resource_id = str(resource_id or "")
            record.error = ""
            record.updated_at_monotonic = time.monotonic()
            self._prune_create_requests_locked(kind)
            self._cv.notify_all()

    def _fail_create_request(
        self,
        *,
        kind: str,
        create_request_id: str,
        error: BaseException,
    ) -> None:
        normalized_id = str(create_request_id or "").strip()
        if not normalized_id:
            return
        with self._cv:
            table = self._create_request_table_locked(kind)
            record = table.get(normalized_id)
            if record is not None:
                if record.status == "SUCCEEDED":
                    return
                record.status = "FAILED"
                record.error = repr(error)
                record.updated_at_monotonic = time.monotonic()
                self._prune_create_requests_locked(kind)
                self._cv.notify_all()

    def _wait_for_create_request_result(
        self,
        *,
        kind: str,
        create_request_id: str,
        fingerprint: str,
        lookup: Callable[[str], Optional[Any]],
        return_creating: bool = False,
    ) -> Any:
        normalized_id = str(create_request_id or "").strip()
        deadline = time.monotonic() + CREATE_REQUEST_WAIT_TIMEOUT_SEC
        with self._cv:
            while True:
                table = self._create_request_table_locked(kind)
                record = table.get(normalized_id)
                if record is None:
                    raise RuntimeError(f"{kind} create_request_id record missing")
                if record.fingerprint != str(fingerprint or ""):
                    raise RuntimeError(f"{kind} create_request_id collision")
                if record.status == "SUCCEEDED":
                    resource = lookup(record.resource_id)
                    if resource is not None:
                        return resource
                    table.pop(normalized_id, None)
                    raise RuntimeError(f"{kind} create_request_id result missing")
                if record.status == "FAILED":
                    raise RuntimeError(f"{kind} create_request_id failed: {record.error or 'unknown error'}")
                if return_creating and str(record.resource_id or "").strip():
                    resource = lookup(record.resource_id)
                    if resource is not None:
                        return resource
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise CreateRequestStillCreating(f"{kind} create_request_id still creating")
                self._cv.wait(timeout=min(1.0, remaining))

    def create_service(
        self,
        *,
        owner_client_id: str,
        service_name: str,
        sha256: str,
        runtime: str,
        entry_module: str,
        entry_callable: str,
        package_format: str = "",
        export_mode: str = "",
        export_methods: Sequence[str] = (),
        export_decorator: str = "",
        dependency_policy_mode: str = "",
        dependency_allowlist: Sequence[str] = (),
        managed_global_names: Sequence[str] = (),
        initial_globals: Optional[Dict[str, Any]] = None,
        policy_id: str = "",
        worker_count: int,
        heartbeat_timeout_sec: int,
        idle_ttl_sec: int,
        expose_http: bool,
        chunks: Iterable[bytes],
        service_id: str = "",
        create_request_id: str = "",
        wait_ready: bool = True,
        local_artifact: Optional[CodeArtifact] = None,
    ) -> ServiceSession:
        if not self.can_accept_service_deploy:
            reason = self.deploy_health_reason or "service deploy is disabled"
            raise RuntimeError(f"service deploy is disabled: {reason}")
        if not owner_client_id:
            raise ValueError("owner_client_id is required")
        normalized_managed_global_names = _normalize_managed_global_names(
            [*(managed_global_names or ()), *((initial_globals or {}).keys())]
        )
        requested_service_id = str(service_id or "").strip()
        create_request_fingerprint = _create_request_fingerprint(
            "service",
            {
                "owner_client_id": str(owner_client_id or ""),
                "service_name": str(service_name or ""),
                "sha256": str(sha256 or ""),
                "runtime": str(runtime or ""),
                "entry_module": str(entry_module or ""),
                "entry_callable": str(entry_callable or ""),
                "package_format": str(package_format or ""),
                "export_mode": str(export_mode or ""),
                "export_methods": [str(item) for item in (export_methods or ())],
                "export_decorator": str(export_decorator or ""),
                "dependency_policy_mode": str(dependency_policy_mode or ""),
                "dependency_allowlist": [str(item) for item in (dependency_allowlist or ())],
                "managed_global_names": list(normalized_managed_global_names),
                "initial_globals": initial_globals or {},
                "policy_id": str(policy_id or "").strip().lower() or "default_safe",
                "worker_count": int(worker_count or self.service_default_worker_count or 1),
                "heartbeat_timeout_sec": int(heartbeat_timeout_sec or self.service_default_heartbeat_timeout_sec or 30),
                "idle_ttl_sec": int(idle_ttl_sec or 0),
                "expose_http": bool(expose_http),
                "service_id": requested_service_id,
            },
        )
        normalized_create_request_id = str(create_request_id or "").strip()
        if local_artifact is not None and not wait_ready:
            raise ValueError("local module service creation requires wait_ready=True")
        should_create = True
        if normalized_create_request_id:
            with self._cv:
                _record, should_create = self._begin_create_request_locked(
                    kind="service",
                    create_request_id=normalized_create_request_id,
                    fingerprint=create_request_fingerprint,
                )
            if not should_create:
                return self._wait_for_create_request_result(
                    kind="service",
                    create_request_id=normalized_create_request_id,
                    fingerprint=create_request_fingerprint,
                    lookup=lambda resource_id: self._services.get(resource_id),
                    return_creating=not bool(wait_ready),
                )
        service_id = requested_service_id or uuid.uuid4().hex
        token = secrets.token_urlsafe(24)
        effective_service_name = str(service_name or f"service-{service_id[:8]}").strip() or f"service-{service_id[:8]}"
        try:
            with self._lock:
                self._ensure_service_name_available_locked(service_name=effective_service_name, service_id=service_id)
        except Exception as exc:
            self._fail_create_request(kind="service", create_request_id=normalized_create_request_id, error=exc)
            raise

        requested_workers = max(1, worker_count or self.service_default_worker_count)
        actual_hb_timeout = max(5, heartbeat_timeout_sec or self.service_default_heartbeat_timeout_sec)
        actual_idle_ttl = max(0, idle_ttl_sec)
        now = utc_now()
        http_base = f"{self.service_http_base_url}/svc/{service_id}" if (expose_http and self.service_http_base_url) else ""
        initial_status = pb2.SERVICE_STATUS_RUNNING

        if not bool(wait_ready):
            session = ServiceSession(
                service_id=service_id,
                owner_client_id=owner_client_id,
                service_name=effective_service_name,
                code_version=str(sha256 or ""),
                worker_count=requested_workers,
                requested_workers=requested_workers,
                heartbeat_timeout_sec=actual_hb_timeout,
                idle_ttl_sec=actual_idle_ttl,
                expose_http=bool(expose_http),
                service_token=token,
                http_base_url=http_base,
                status=pb2.SERVICE_STATUS_STARTING,
                created_at=now,
                last_heartbeat_at=now,
                lease_expire_at=now + timedelta(seconds=actual_hb_timeout),
                token_node_instance_id=str(self.node_instance_id or ""),
                policy_id=str(policy_id or "").strip().lower() or "default_safe",
                executor_ready=False,
                alive_workers=0,
                degraded=False,
                readiness="initializing",
                readiness_reason="create accepted",
                create_stage="accepted",
                managed_global_names=normalized_managed_global_names,
            )
            with self._lock:
                self._services[service_id] = session
                self._publish_resource_progress_locked(
                    resource_kind="service",
                    resource_id=service_id,
                    stage="accepted",
                    state="accepted",
                    op_id=normalized_create_request_id,
                    op_type="create",
                    op_status="accepted",
                )
                self._publish_resource_readiness_locked(
                    resource_kind="service",
                    resource_id=service_id,
                    readiness="initializing",
                    reason="create accepted",
                )
            self._accept_create_request(
                kind="service",
                create_request_id=normalized_create_request_id,
                fingerprint=create_request_fingerprint,
                resource_id=service_id,
            )
            self._submit_async_service_create(
                service=session,
                owner_client_id=owner_client_id,
                service_name=effective_service_name,
                sha256=sha256,
                runtime=runtime,
                entry_module=entry_module,
                entry_callable=entry_callable,
                package_format=package_format,
                export_mode=export_mode,
                export_methods=export_methods,
                export_decorator=export_decorator,
                dependency_policy_mode=dependency_policy_mode,
                dependency_allowlist=dependency_allowlist,
                managed_global_names=normalized_managed_global_names,
                initial_globals=initial_globals,
                chunks=list(chunks),
                requested_workers=requested_workers,
                create_request_id=normalized_create_request_id,
                create_request_fingerprint=create_request_fingerprint,
            )
            self.request_infocenter_sync()
            return session

        try:
            if local_artifact is not None:
                artifact = local_artifact
                cached_artifact = True
                with self._lock:
                    self._codes[artifact.code_version] = artifact
            else:
                artifact, cached_artifact = self.put_code(
                    client_id=owner_client_id,
                    sha256=sha256,
                    runtime=runtime,
                    entry_module=entry_module,
                    entry_callable=entry_callable,
                    package_format=package_format,
                    export_mode=export_mode,
                    export_methods=export_methods,
                    export_decorator=export_decorator,
                    dependency_policy_mode=dependency_policy_mode,
                    dependency_allowlist=dependency_allowlist,
                    chunks=chunks,
                    validate_load=False,
                )
            method_info = self._ensure_artifact_ready(
                artifact,
                dependency_policy_mode=dependency_policy_mode,
                dependency_allowlist=dependency_allowlist,
                managed_global_names=normalized_managed_global_names,
                prepare_scope="service",
                prepare_key=service_id,
            )
        except Exception as exc:
            if "artifact" in locals():
                self._discard_new_code_artifact(artifact, cached=bool(locals().get("cached_artifact", True)))
            self._remember_failed_service_create(
                service_id=service_id,
                owner_client_id=owner_client_id,
                service_name=service_name,
                code_version=str(getattr(locals().get("artifact", None), "code_version", "") or sha256 or ""),
                worker_count=worker_count,
                heartbeat_timeout_sec=heartbeat_timeout_sec,
                idle_ttl_sec=idle_ttl_sec,
                expose_http=expose_http,
                service_token=token,
                policy_id=policy_id,
                managed_global_names=normalized_managed_global_names,
                reason=repr(exc),
            )
            self._fail_create_request(kind="service", create_request_id=normalized_create_request_id, error=exc)
            with self._lock:
                self._publish_resource_failure_locked(
                    resource_kind="service",
                    resource_id=service_id,
                    reason=repr(exc),
                    stage="artifact_prepare",
                )
            raise

        try:
            with self._lock:
                self._ensure_service_name_available_locked(service_name=effective_service_name, service_id=service_id)
                active = sum(
                    max(0, int(session.worker_count))
                    for session in self._services.values()
                    if session.status in (
                        pb2.SERVICE_STATUS_STARTING,
                        pb2.SERVICE_STATUS_RUNNING,
                        pb2.SERVICE_STATUS_DRAINING,
                    )
                )
        except Exception as exc:
            self._fail_create_request(kind="service", create_request_id=normalized_create_request_id, error=exc)
            raise
        try:
            actual_workers, executor_host = self._reserve_worker_slots_for_create(
                capacity=int(self.service_worker_capacity),
                reserved_attr="_service_worker_reserved",
                active_worker_count=active,
                requested_workers=requested_workers,
                exhausted_message="service worker capacity exhausted",
                now=now,
            )
        except Exception as exc:
            self._fail_create_request(kind="service", create_request_id=normalized_create_request_id, error=exc)
            raise
        reserved = actual_workers
        try:
            self._create_executor_session_skeleton(
                create_executor=lambda: executor_host.create_service(service_id=service_id, worker_count=actual_workers),
                preload_executor=(
                    None
                    if not self._preload_after_create_required()
                    else lambda: executor_host.preload_service(
                        service_id=service_id,
                        fanout=actual_workers,
                        execute_spec=_build_execute_spec(
                            artifact,
                            object_dir=self._object_dir,
                            work_dir=_code_data_dir(self._artifact_dir, code_version=artifact.code_version),
                            method_name=next(iter(method_info.keys()), artifact.entry_callable),
                            payload={},
                            payload_mode="http_call",
                            warmup_only=True,
                        ),
                    )
                ),
                stop_executor=lambda: executor_host.stop_service(service_id=service_id),
                reserved_attr="_service_worker_reserved",
                reserved=reserved,
            )
        except Exception as exc:
            self._remember_failed_service_create(
                service_id=service_id,
                owner_client_id=owner_client_id,
                service_name=effective_service_name,
                code_version=artifact.code_version,
                worker_count=actual_workers,
                heartbeat_timeout_sec=actual_hb_timeout,
                idle_ttl_sec=actual_idle_ttl,
                expose_http=expose_http,
                service_token=token,
                policy_id=policy_id,
                managed_global_names=normalized_managed_global_names,
                reason=(
                    f"service executor create/preload failed service_name={effective_service_name!r} "
                    f"service_id={service_id!r} workers={actual_workers}: {exc!r}"
                ),
            )
            self._fail_create_request(kind="service", create_request_id=normalized_create_request_id, error=exc)
            raise RuntimeError(
                f"service executor create/preload failed service_name={effective_service_name!r} "
                f"service_id={service_id!r} workers={actual_workers}: {exc}"
            ) from exc
        try:
            session = ServiceSession(
                service_id=service_id,
                owner_client_id=owner_client_id,
                service_name=effective_service_name,
                code_version=artifact.code_version,
                worker_count=actual_workers,
                requested_workers=requested_workers,
                heartbeat_timeout_sec=actual_hb_timeout,
                idle_ttl_sec=actual_idle_ttl,
                expose_http=bool(expose_http),
                service_token=token,
                http_base_url=http_base,
                status=initial_status,
                created_at=now,
                last_heartbeat_at=now,
                lease_expire_at=now + timedelta(seconds=actual_hb_timeout),
                token_node_instance_id=str(self.node_instance_id or ""),
                policy_id=str(policy_id or "").strip().lower() or "default_safe",
                executor_ready=True,
                alive_workers=actual_workers,
                degraded=False,
                readiness="ready",
                readiness_reason="",
                create_stage="ready",
                methods=method_info,
                managed_global_names=normalized_managed_global_names,
            )
            managed_state = self._ensure_service_managed_globals_state_locked(session)
            if managed_state is not None:
                if initial_globals:
                    globals_digest, _updated_names = self._update_managed_globals_state(
                        managed_state,
                        values=dict(initial_globals),
                    )
                    managed_state.globals_digest = globals_digest
                    self._warmup_service_managed_globals(
                        artifact=artifact,
                        service_id=service_id,
                        worker_count=actual_workers,
                        method_name=next(iter(method_info.keys()), artifact.entry_callable),
                        state=managed_state,
                        globals_digest=globals_digest,
                    )
                session.managed_globals_scope_dir = managed_state.scope_dir
                session.managed_globals_digest = managed_state.globals_digest
            ready_at = utc_now()
            _refresh_resource_lease(session, now=ready_at)
            with self._lock:
                self._services[service_id] = session
                self._publish_resource_progress_locked(
                    resource_kind="service",
                    resource_id=service_id,
                    stage="create_succeeded",
                    state="succeeded",
                    op_id=normalized_create_request_id,
                    op_type="create",
                    op_status="succeeded",
                )
                self._publish_resource_readiness_locked(
                    resource_kind="service",
                    resource_id=service_id,
                    readiness="ready",
                )
            self._finish_create_request(
                kind="service",
                create_request_id=normalized_create_request_id,
                fingerprint=create_request_fingerprint,
                resource_id=service_id,
            )
            self._release_reserved_worker_slots(reserved_attr="_service_worker_reserved", reserved=reserved)
            self.request_infocenter_sync()
            return session
        except Exception as exc:
            self._release_reserved_worker_slots(reserved_attr="_service_worker_reserved", reserved=reserved)
            with contextlib.suppress(Exception):
                executor_host.stop_service(service_id=service_id)
            self._remember_failed_service_create(
                service_id=service_id,
                owner_client_id=owner_client_id,
                service_name=service_name,
                code_version=artifact.code_version,
                worker_count=actual_workers,
                heartbeat_timeout_sec=actual_hb_timeout,
                idle_ttl_sec=actual_idle_ttl,
                expose_http=expose_http,
                service_token=token,
                policy_id=policy_id,
                managed_global_names=normalized_managed_global_names,
                reason=repr(exc),
            )
            self._fail_create_request(kind="service", create_request_id=normalized_create_request_id, error=exc)
            with self._lock:
                self._publish_resource_failure_locked(
                    resource_kind="service",
                    resource_id=service_id,
                    reason=repr(exc),
                    stage="create_failed",
                )
            raise

    def update_globals(
        self,
        values: Dict[str, Any],
        *,
        service_id: str = "",
        service_name: str = "",
    ) -> str:
        """Update startup-created service globals through the normal service path."""
        if not isinstance(values, dict):
            raise RuntimeError("update_globals values must be a dict")
        normalized_service_id = str(service_id or "").strip()
        normalized_service_name = str(service_name or "").strip()
        with self._lock:
            sessions = [
                session
                for session in self._services.values()
                if (not normalized_service_id or session.service_id == normalized_service_id)
                and (not normalized_service_name or session.service_name == normalized_service_name)
            ]
        if not sessions:
            raise KeyError("service not found")
        digests: Dict[str, str] = {}
        for session in sessions:
            digest, _updated = self.update_service_globals(
                owner_client_id=session.owner_client_id,
                service_id=session.service_id,
                service_token=session.service_token,
                values=values,
            )
            digests[session.service_id] = digest
        self.globals_digests = dict(digests)
        unique = {digest for digest in digests.values() if str(digest).strip()}
        return next(iter(unique), "") if len(unique) == 1 else next(iter(digests.values()), "")

    def _submit_async_service_create(
        self,
        *,
        service: ServiceSession,
        owner_client_id: str,
        service_name: str,
        sha256: str,
        runtime: str,
        entry_module: str,
        entry_callable: str,
        package_format: str,
        export_mode: str,
        export_methods: Sequence[str],
        export_decorator: str,
        dependency_policy_mode: str,
        dependency_allowlist: Sequence[str],
        managed_global_names: Sequence[str],
        initial_globals: Optional[Dict[str, Any]],
        chunks: Sequence[bytes],
        requested_workers: int,
        create_request_id: str,
        create_request_fingerprint: str,
    ) -> None:
        def _run() -> None:
            artifact: Optional[CodeArtifact] = None
            cached_artifact = True
            actual_workers = max(1, int(requested_workers or 1))
            reserved = 0
            executor_host: Optional[ExecutorBackend] = None
            try:
                with self._lock:
                    current = self._services.get(service.service_id)
                    if current is None or current.status == pb2.SERVICE_STATUS_STOPPED:
                        raise RuntimeError("service create cancelled")
                    self._publish_resource_progress_locked(
                        resource_kind="service",
                        resource_id=service.service_id,
                        stage="artifact_prepare",
                        state="running",
                        op_id=create_request_id,
                        op_type="create",
                        op_status="running",
                    )
                artifact, cached_artifact = self.put_code(
                    client_id=owner_client_id,
                    sha256=sha256,
                    runtime=runtime,
                    entry_module=entry_module,
                    entry_callable=entry_callable,
                    package_format=package_format,
                    export_mode=export_mode,
                    export_methods=export_methods,
                    export_decorator=export_decorator,
                    dependency_policy_mode=dependency_policy_mode,
                    dependency_allowlist=dependency_allowlist,
                    chunks=chunks,
                    validate_load=False,
                )
                method_info = self._ensure_artifact_ready(
                    artifact,
                    dependency_policy_mode=dependency_policy_mode,
                    dependency_allowlist=dependency_allowlist,
                    managed_global_names=managed_global_names,
                    prepare_scope="service",
                    prepare_key=service.service_id,
                )
                with self._lock:
                    current = self._services.get(service.service_id)
                    if current is None or current.status == pb2.SERVICE_STATUS_STOPPED:
                        raise RuntimeError("service create cancelled")
                    current.code_version = artifact.code_version
                    current.methods = method_info
                    current.create_stage = "executor_create"
                    active = sum(
                        max(0, int(session.worker_count))
                        for session in self._services.values()
                        if session.service_id != service.service_id
                        and session.status in (
                            pb2.SERVICE_STATUS_STARTING,
                            pb2.SERVICE_STATUS_RUNNING,
                            pb2.SERVICE_STATUS_DRAINING,
                        )
                        and bool(getattr(session, "executor_ready", False))
                    )
                    self._publish_resource_progress_locked(
                        resource_kind="service",
                        resource_id=service.service_id,
                        stage="executor_create",
                        state="running",
                        op_id=create_request_id,
                        op_type="create",
                        op_status="running",
                    )
                actual_workers, executor_host = self._reserve_worker_slots_for_create(
                    capacity=int(self.service_worker_capacity),
                    reserved_attr="_service_worker_reserved",
                    active_worker_count=active,
                    requested_workers=requested_workers,
                    exhausted_message="service worker capacity exhausted",
                    now=utc_now(),
                )
                reserved = actual_workers
                executor_create_ms = self._create_executor_session_skeleton(
                    create_executor=lambda: executor_host.create_service(service_id=service.service_id, worker_count=actual_workers),
                    preload_executor=(
                        None
                        if not self._preload_after_create_required()
                        else lambda: executor_host.preload_service(
                            service_id=service.service_id,
                            fanout=actual_workers,
                            execute_spec=_build_execute_spec(
                                artifact,
                                object_dir=self._object_dir,
                                work_dir=_code_data_dir(self._artifact_dir, code_version=artifact.code_version),
                                method_name=next(iter(method_info.keys()), artifact.entry_callable),
                                payload={},
                                payload_mode="http_call",
                                warmup_only=True,
                            ),
                        )
                    ),
                    stop_executor=lambda: executor_host.stop_service(service_id=service.service_id),
                    reserved_attr="_service_worker_reserved",
                    reserved=reserved,
                )
                with self._lock:
                    current = self._services.get(service.service_id)
                    if current is None or current.status == pb2.SERVICE_STATUS_STOPPED:
                        raise RuntimeError("service create cancelled")
                    current.worker_count = actual_workers
                    current.executor_ready = True
                    current.alive_workers = actual_workers
                    current.status = pb2.SERVICE_STATUS_RUNNING
                    current.create_stage = "globals_warmup" if initial_globals else "ready"
                    current.stop_reason = ""
                    current.failure_at = None
                    current.methods = method_info
                    managed_state = self._ensure_service_managed_globals_state_locked(current)
                self._release_reserved_worker_slots(reserved_attr="_service_worker_reserved", reserved=reserved)
                reserved = 0
                if managed_state is not None and initial_globals:
                    with self._lock:
                        self._publish_resource_progress_locked(
                            resource_kind="service",
                            resource_id=service.service_id,
                            stage="globals_warmup",
                            state="running",
                            op_id=create_request_id,
                            op_type="create",
                            op_status="running",
                        )
                    globals_digest, _updated_names = self._update_managed_globals_state(
                        managed_state,
                        values=dict(initial_globals),
                    )
                    managed_state.globals_digest = globals_digest
                    self._warmup_service_managed_globals(
                        artifact=artifact,
                        service_id=service.service_id,
                        worker_count=actual_workers,
                        method_name=next(iter(method_info.keys()), artifact.entry_callable),
                        state=managed_state,
                        globals_digest=globals_digest,
                    )
                    with self._lock:
                        current = self._services.get(service.service_id)
                        if current is not None:
                            current.managed_globals_scope_dir = managed_state.scope_dir
                            current.managed_globals_digest = managed_state.globals_digest
                with self._lock:
                    current = self._services.get(service.service_id)
                    if current is None:
                        raise RuntimeError("service create cancelled")
                    ready_at = utc_now()
                    current.status = pb2.SERVICE_STATUS_RUNNING
                    self._mark_resource_ready_locked(current, worker_count=actual_workers, now=ready_at)
                    self._publish_resource_progress_locked(
                        resource_kind="service",
                        resource_id=service.service_id,
                        stage="create_succeeded",
                        state="succeeded",
                        op_id=create_request_id,
                        op_type="create",
                        op_status="succeeded",
                    )
                    self._publish_resource_readiness_locked(
                        resource_kind="service",
                        resource_id=service.service_id,
                        readiness="ready",
                    )
                self._finish_create_request(
                    kind="service",
                    create_request_id=create_request_id,
                    fingerprint=create_request_fingerprint,
                    resource_id=service.service_id,
                )
                self.request_infocenter_sync()
            except Exception as exc:
                if reserved:
                    self._release_reserved_worker_slots(reserved_attr="_service_worker_reserved", reserved=reserved)
                if executor_host is not None:
                    with contextlib.suppress(Exception):
                        executor_host.stop_service(service_id=service.service_id)
                if artifact is not None:
                    with contextlib.suppress(Exception):
                        self._discard_new_code_artifact(artifact, cached=bool(cached_artifact))
                with self._lock:
                    current = self._services.get(service.service_id)
                    if current is not None:
                        current.status = pb2.SERVICE_STATUS_STOPPED
                        self._mark_resource_create_failed_locked(current, reason=repr(exc), now=utc_now())
                    self._publish_resource_failure_locked(
                        resource_kind="service",
                        resource_id=service.service_id,
                        reason=repr(exc),
                        stage="create_failed",
                        op_id=create_request_id,
                        op_type="create",
                    )
                self._fail_create_request(kind="service", create_request_id=create_request_id, error=exc)
                self.request_infocenter_sync()

        self._resource_operation_executor.submit(_run)

    def _submit_async_task_pool_create(
        self,
        *,
        pool: TaskPoolState,
        owner_client_id: str,
        pool_name: str,
        sha256: str,
        runtime: str,
        entry_module: str,
        entry_callable: str,
        package_format: str,
        dependency_policy_mode: str,
        dependency_allowlist: Sequence[str],
        managed_global_names: Sequence[str],
        initial_globals: Optional[Dict[str, Any]],
        chunks: Sequence[bytes],
        requested_workers: int,
        create_request_id: str,
        create_request_fingerprint: str,
    ) -> None:
        def _run() -> None:
            artifact: Optional[CodeArtifact] = None
            cached_artifact = True
            actual_workers = max(1, int(requested_workers or 1))
            reserved = 0
            executor_host: Optional[ExecutorBackend] = None
            try:
                with self._lock:
                    current = self._task_pools.get(pool.pool_id)
                    if current is None or str(current.status or "").upper() == "STOPPED":
                        raise RuntimeError("task pool create cancelled")
                    self._publish_resource_progress_locked(
                        resource_kind="task_pool",
                        resource_id=pool.pool_id,
                        stage="artifact_prepare",
                        state="running",
                        op_id=create_request_id,
                        op_type="create",
                        op_status="running",
                    )
                artifact, cached_artifact = self.put_code(
                    client_id=owner_client_id,
                    sha256=sha256,
                    runtime=runtime,
                    entry_module=entry_module,
                    entry_callable=entry_callable,
                    package_format=package_format,
                    export_mode="single",
                    export_methods=[entry_callable],
                    dependency_policy_mode=dependency_policy_mode,
                    dependency_allowlist=dependency_allowlist,
                    chunks=chunks,
                    validate_load=False,
                )
                self._ensure_artifact_ready(
                    artifact,
                    dependency_policy_mode=dependency_policy_mode,
                    dependency_allowlist=dependency_allowlist,
                    managed_global_names=managed_global_names,
                    prepare_scope="pool",
                    prepare_key=pool.pool_id,
                )
                with self._lock:
                    current = self._task_pools.get(pool.pool_id)
                    if current is None or str(current.status or "").upper() == "STOPPED":
                        raise RuntimeError("task pool create cancelled")
                    current.code_version = artifact.code_version
                    current.create_stage = "executor_create"
                    active = sum(
                        max(0, int(existing.worker_count))
                        for existing in self._task_pools.values()
                        if existing.pool_id != pool.pool_id
                        and str(existing.status or "").strip().upper() == "RUNNING"
                        and bool(getattr(existing, "executor_ready", False))
                    )
                    self._publish_resource_progress_locked(
                        resource_kind="task_pool",
                        resource_id=pool.pool_id,
                        stage="executor_create",
                        state="running",
                        op_id=create_request_id,
                        op_type="create",
                        op_status="running",
                    )
                actual_workers, executor_host = self._reserve_worker_slots_for_create(
                    capacity=int(self.task_pool_worker_capacity),
                    reserved_attr="_task_pool_worker_reserved",
                    active_worker_count=active,
                    requested_workers=requested_workers,
                    exhausted_message="task pool worker capacity exhausted",
                    now=utc_now(),
                )
                reserved = actual_workers
                executor_create_ms = self._create_executor_session_skeleton(
                    create_executor=lambda: executor_host.create_task_pool(pool_id=pool.pool_id, worker_count=actual_workers),
                    preload_executor=(
                        None
                        if not self._preload_after_create_required()
                        else lambda: executor_host.preload_pool(
                            pool_id=pool.pool_id,
                            fanout=actual_workers,
                            execute_spec=_build_execute_spec(
                                artifact,
                                object_dir=self._object_dir,
                                work_dir=_code_data_dir(self._artifact_dir, code_version=artifact.code_version),
                                method_name=str(entry_callable or "run").strip() or "run",
                                payload={},
                                payload_mode="task_submit",
                                warmup_only=True,
                            ),
                        )
                    ),
                    stop_executor=lambda: executor_host.stop_task_pool(pool_id=pool.pool_id, reason="task pool warmup failed"),
                    reserved_attr="_task_pool_worker_reserved",
                    reserved=reserved,
                )
                with self._lock:
                    current = self._task_pools.get(pool.pool_id)
                    if current is None or str(current.status or "").upper() == "STOPPED":
                        raise RuntimeError("task pool create cancelled")
                    current.worker_count = actual_workers
                    current.executor_ready = True
                    current.alive_workers = actual_workers
                    current.status = "RUNNING"
                    current.code_version = artifact.code_version
                    current.task_method = str(entry_callable or "run").strip() or "run"
                    current.create_stage = "globals_warmup" if initial_globals else "ready"
                    current.stop_reason = ""
                    current.failure_at = None
                    managed_state = self._ensure_runtime_managed_globals_state_locked(
                        client_id=current.pool_id,
                        code_version=current.code_version,
                        runtime_key=current.pool_id,
                        allowed_names=current.managed_global_names,
                    )
                self._release_reserved_worker_slots(reserved_attr="_task_pool_worker_reserved", reserved=reserved)
                reserved = 0
                if managed_state is not None and initial_globals:
                    with self._lock:
                        self._publish_resource_progress_locked(
                            resource_kind="task_pool",
                            resource_id=pool.pool_id,
                            stage="globals_warmup",
                            state="running",
                            op_id=create_request_id,
                            op_type="create",
                            op_status="running",
                        )
                    globals_digest, _updated_names = self._update_managed_globals_state(
                        managed_state,
                        values=dict(initial_globals),
                    )
                    managed_state.globals_digest = globals_digest
                    self._warmup_pool_managed_globals(
                        artifact=artifact,
                        pool_id=pool.pool_id,
                        worker_count=actual_workers,
                        method_name=str(entry_callable or "run").strip() or "run",
                        state=managed_state,
                        globals_digest=globals_digest,
                    )
                    with self._lock:
                        current = self._task_pools.get(pool.pool_id)
                        if current is not None:
                            current.managed_globals_scope_dir = managed_state.scope_dir
                            current.managed_globals_digest = managed_state.globals_digest
                with self._lock:
                    current = self._task_pools.get(pool.pool_id)
                    if current is None:
                        raise RuntimeError("task pool create cancelled")
                    ready_at = utc_now()
                    current.status = "RUNNING"
                    self._mark_resource_ready_locked(current, worker_count=actual_workers, now=ready_at)
                    self._record_task_pool_lifecycle_timing_locked(
                        current,
                        metric="executor_create",
                        elapsed_ms=executor_create_ms,
                    )
                    self._register_client_code_token_locked(
                        client_id=current.pool_id,
                        code_version=current.code_version,
                        code_token=current.pool_token,
                    )
                    self._register_client_code_managed_globals_locked(
                        client_id=current.pool_id,
                        code_version=current.code_version,
                        runtime_key=current.pool_id,
                        managed_global_names=current.managed_global_names,
                    )
                    self._publish_resource_progress_locked(
                        resource_kind="task_pool",
                        resource_id=pool.pool_id,
                        stage="create_succeeded",
                        state="succeeded",
                        op_id=create_request_id,
                        op_type="create",
                        op_status="succeeded",
                    )
                    self._publish_resource_readiness_locked(
                        resource_kind="task_pool",
                        resource_id=pool.pool_id,
                        readiness="ready",
                    )
                self._finish_create_request(
                    kind="task_pool",
                    create_request_id=create_request_id,
                    fingerprint=create_request_fingerprint,
                    resource_id=pool.pool_id,
                )
                self.request_infocenter_sync()
            except Exception as exc:
                if reserved:
                    self._release_reserved_worker_slots(reserved_attr="_task_pool_worker_reserved", reserved=reserved)
                if executor_host is not None:
                    with contextlib.suppress(Exception):
                        executor_host.stop_task_pool(pool_id=pool.pool_id, reason=repr(exc))
                if artifact is not None:
                    with contextlib.suppress(Exception):
                        self._discard_new_code_artifact(artifact, cached=bool(cached_artifact))
                with self._cv:
                    current = self._task_pools.get(pool.pool_id)
                    if current is not None:
                        current.status = "STOPPED"
                        self._mark_resource_create_failed_locked(current, reason=repr(exc), now=utc_now())
                        self._fail_task_pool_tasks_locked(current, reason=repr(exc), now=current.failure_at)
                    self._publish_resource_failure_locked(
                        resource_kind="task_pool",
                        resource_id=pool.pool_id,
                        reason=repr(exc),
                        stage="create_failed",
                        op_id=create_request_id,
                        op_type="create",
                    )
                self._fail_create_request(kind="task_pool", create_request_id=create_request_id, error=exc)
                self.request_infocenter_sync()

        self._resource_operation_executor.submit(_run)

    def create_task_pool(
        self,
        *,
        owner_client_id: str,
        pool_name: str,
        policy_id: str = "",
        sha256: str,
        runtime: str,
        entry_module: str,
        entry_callable: str,
        package_format: str = "",
        dependency_policy_mode: str = "",
        dependency_allowlist: Sequence[str] = (),
        managed_global_names: Sequence[str] = (),
        initial_globals: Optional[Dict[str, Any]] = None,
        worker_count: int,
        heartbeat_timeout_sec: int,
        idle_ttl_sec: int,
        chunks: Iterable[bytes],
        create_request_id: str = "",
        wait_ready: bool = True,
    ) -> TaskPoolState:
        profile = get_policy_profile(policy_id or get_default_policy_id_for_binding("taskpool_default"))
        if not owner_client_id:
            raise ValueError("owner_client_id is required")
        normalized_managed_global_names = _normalize_managed_global_names(
            [*(managed_global_names or ()), *((initial_globals or {}).keys())]
        )
        create_request_fingerprint = _create_request_fingerprint(
            "task_pool",
            {
                "owner_client_id": str(owner_client_id or ""),
                "policy_id": profile.policy_id,
                "pool_name": str(pool_name or ""),
                "sha256": str(sha256 or ""),
                "runtime": str(runtime or ""),
                "entry_module": str(entry_module or ""),
                "entry_callable": str(entry_callable or ""),
                "package_format": str(package_format or ""),
                "dependency_policy_mode": str(dependency_policy_mode or ""),
                "dependency_allowlist": [str(item) for item in (dependency_allowlist or ())],
                "managed_global_names": list(normalized_managed_global_names),
                "initial_globals": initial_globals or {},
                "worker_count": int(worker_count or self.worker_capacity or 1),
                "heartbeat_timeout_sec": int(heartbeat_timeout_sec or 30),
                "idle_ttl_sec": int(idle_ttl_sec or 0),
            },
        )
        normalized_create_request_id = str(create_request_id or "").strip()
        should_create = True
        if normalized_create_request_id:
            with self._cv:
                _record, should_create = self._begin_create_request_locked(
                    kind="task_pool",
                    create_request_id=normalized_create_request_id,
                    fingerprint=create_request_fingerprint,
                )
            if not should_create:
                return self._wait_for_create_request_result(
                    kind="task_pool",
                    create_request_id=normalized_create_request_id,
                    fingerprint=create_request_fingerprint,
                    lookup=lambda resource_id: self._task_pools.get(resource_id),
                    return_creating=not bool(wait_ready),
                )
        pool_id = uuid.uuid4().hex
        token = secrets.token_urlsafe(24)
        requested_workers = max(1, int(worker_count or self.worker_capacity or 1))
        now = utc_now()

        if not bool(wait_ready):
            pool = TaskPoolState(
                policy_id=profile.policy_id,
                pool_id=pool_id,
                owner_client_id=owner_client_id,
                pool_name=str(pool_name or f"task-pool-{pool_id[:8]}"),
                code_version=str(sha256 or ""),
                task_method=str(entry_callable or "run").strip() or "run",
                worker_count=requested_workers,
                requested_workers=requested_workers,
                heartbeat_timeout_sec=max(5, int(heartbeat_timeout_sec or 30)),
                idle_ttl_sec=max(0, int(idle_ttl_sec or 0)),
                pool_token=token,
                status="RUNNING",
                created_at=now,
                last_heartbeat_at=now,
                lease_expire_at=now + timedelta(seconds=max(5, int(heartbeat_timeout_sec or 30))),
                token_node_instance_id=str(self.node_instance_id or ""),
                managed_global_names=normalized_managed_global_names,
                executor_ready=False,
                alive_workers=0,
                readiness="initializing",
                readiness_reason="create accepted",
                create_stage="accepted",
                task_count=0,
            )
            with self._lock:
                self._task_pools[pool_id] = pool
                self._publish_resource_progress_locked(
                    resource_kind="task_pool",
                    resource_id=pool_id,
                    stage="accepted",
                    state="accepted",
                    op_id=normalized_create_request_id,
                    op_type="create",
                    op_status="accepted",
                )
                self._publish_resource_readiness_locked(
                    resource_kind="task_pool",
                    resource_id=pool_id,
                    readiness="initializing",
                    reason="create accepted",
                )
            self._accept_create_request(
                kind="task_pool",
                create_request_id=normalized_create_request_id,
                fingerprint=create_request_fingerprint,
                resource_id=pool_id,
            )
            self._submit_async_task_pool_create(
                pool=pool,
                owner_client_id=owner_client_id,
                pool_name=str(pool_name or f"task-pool-{pool_id[:8]}"),
                sha256=sha256,
                runtime=runtime,
                entry_module=entry_module,
                entry_callable=entry_callable,
                package_format=package_format,
                dependency_policy_mode=dependency_policy_mode,
                dependency_allowlist=dependency_allowlist,
                managed_global_names=normalized_managed_global_names,
                initial_globals=initial_globals,
                chunks=list(chunks),
                requested_workers=requested_workers,
                create_request_id=normalized_create_request_id,
                create_request_fingerprint=create_request_fingerprint,
            )
            self.request_infocenter_sync()
            return pool
        try:
            artifact, cached_artifact = self.put_code(
                client_id=owner_client_id,
                sha256=sha256,
                runtime=runtime,
                entry_module=entry_module,
                entry_callable=entry_callable,
                package_format=package_format,
                export_mode="single",
                export_methods=[entry_callable],
                dependency_policy_mode=dependency_policy_mode,
                dependency_allowlist=dependency_allowlist,
                chunks=chunks,
                validate_load=False,
            )
            self._ensure_artifact_ready(
                artifact,
                dependency_policy_mode=dependency_policy_mode,
                dependency_allowlist=dependency_allowlist,
                managed_global_names=normalized_managed_global_names,
                prepare_scope="pool",
                prepare_key=pool_id,
            )
        except Exception as exc:
            if "artifact" in locals():
                self._discard_new_code_artifact(artifact, cached=bool(locals().get("cached_artifact", True)))
            self._remember_failed_task_pool_create(
                pool_id=pool_id,
                owner_client_id=owner_client_id,
                pool_name=pool_name,
                code_version=str(getattr(locals().get("artifact", None), "code_version", "") or sha256 or ""),
                task_method=entry_callable,
                worker_count=worker_count,
                heartbeat_timeout_sec=heartbeat_timeout_sec,
                idle_ttl_sec=idle_ttl_sec,
                pool_token=token,
                managed_global_names=normalized_managed_global_names,
                reason=repr(exc),
            )
            self._fail_create_request(kind="task_pool", create_request_id=normalized_create_request_id, error=exc)
            with self._lock:
                self._publish_resource_failure_locked(
                    resource_kind="task_pool",
                    resource_id=pool_id,
                    reason=repr(exc),
                    stage="artifact_prepare",
                )
            raise

        try:
            with self._lock:
                active = sum(
                    max(0, int(pool.worker_count))
                    for pool in self._task_pools.values()
                    if str(pool.status or "").strip().upper() == "RUNNING"
                )
        except Exception as exc:
            self._fail_create_request(kind="task_pool", create_request_id=normalized_create_request_id, error=exc)
            raise
        try:
            actual_workers, executor_host = self._reserve_worker_slots_for_create(
                capacity=int(self.task_pool_worker_capacity),
                reserved_attr="_task_pool_worker_reserved",
                active_worker_count=active,
                requested_workers=requested_workers,
                exhausted_message="task pool worker capacity exhausted",
                now=now,
            )
        except Exception as exc:
            self._fail_create_request(kind="task_pool", create_request_id=normalized_create_request_id, error=exc)
            raise
        reserved = actual_workers
        try:
            executor_create_ms = self._create_executor_session_skeleton(
                create_executor=lambda: executor_host.create_task_pool(pool_id=pool_id, worker_count=actual_workers),
                preload_executor=(
                    None
                    if not self._preload_after_create_required()
                    else lambda: executor_host.preload_pool(
                        pool_id=pool_id,
                        fanout=actual_workers,
                        execute_spec=_build_execute_spec(
                            artifact,
                            object_dir=self._object_dir,
                            work_dir=_code_data_dir(self._artifact_dir, code_version=artifact.code_version),
                            method_name=str(entry_callable or "run").strip() or "run",
                            payload={},
                            payload_mode="task_submit",
                            warmup_only=True,
                        ),
                    )
                ),
                stop_executor=lambda: executor_host.stop_task_pool(pool_id=pool_id, reason="task pool warmup failed"),
                reserved_attr="_task_pool_worker_reserved",
                reserved=reserved,
            )
        except Exception as exc:
            self._release_reserved_worker_slots(reserved_attr="_task_pool_worker_reserved", reserved=reserved)
            with contextlib.suppress(Exception):
                executor_host.stop_task_pool(pool_id=pool_id, reason=repr(exc))
            self._remember_failed_task_pool_create(
                pool_id=pool_id,
                owner_client_id=owner_client_id,
                pool_name=pool_name,
                code_version=artifact.code_version,
                task_method=entry_callable,
                worker_count=actual_workers,
                heartbeat_timeout_sec=heartbeat_timeout_sec,
                idle_ttl_sec=idle_ttl_sec,
                pool_token=token,
                managed_global_names=normalized_managed_global_names,
                reason=repr(exc),
            )
            self._fail_create_request(kind="task_pool", create_request_id=normalized_create_request_id, error=exc)
            with self._lock:
                self._publish_resource_failure_locked(
                    resource_kind="task_pool",
                    resource_id=pool_id,
                    reason=repr(exc),
                    stage="executor_create",
                )
            raise
        try:
            pool = TaskPoolState(
                policy_id=profile.policy_id,
                pool_id=pool_id,
                owner_client_id=owner_client_id,
                pool_name=str(pool_name or f"task-pool-{pool_id[:8]}"),
                code_version=artifact.code_version,
                task_method=str(entry_callable or "run").strip() or "run",
                worker_count=actual_workers,
                requested_workers=requested_workers,
                heartbeat_timeout_sec=max(5, int(heartbeat_timeout_sec or 30)),
                idle_ttl_sec=max(0, int(idle_ttl_sec or 0)),
                pool_token=token,
                status="RUNNING",
                created_at=now,
                last_heartbeat_at=now,
                lease_expire_at=now + timedelta(seconds=max(5, int(heartbeat_timeout_sec or 30))),
                token_node_instance_id=str(self.node_instance_id or ""),
                managed_global_names=normalized_managed_global_names,
                executor_ready=True,
                alive_workers=actual_workers,
                readiness="ready",
                readiness_reason="",
                create_stage="ready",
                task_count=0,
            )
            managed_state = self._ensure_runtime_managed_globals_state_locked(
                client_id=pool.pool_id,
                code_version=pool.code_version,
                runtime_key=pool.pool_id,
                allowed_names=pool.managed_global_names,
            )
            if managed_state is not None:
                if initial_globals:
                    globals_digest, _updated_names = self._update_managed_globals_state(
                        managed_state,
                        values=dict(initial_globals),
                    )
                    managed_state.globals_digest = globals_digest
                    self._warmup_pool_managed_globals(
                        artifact=artifact,
                        pool_id=pool_id,
                        worker_count=actual_workers,
                        method_name=str(entry_callable or "run").strip() or "run",
                        state=managed_state,
                        globals_digest=globals_digest,
                    )
                pool.managed_globals_scope_dir = managed_state.scope_dir
                pool.managed_globals_digest = managed_state.globals_digest
            ready_at = utc_now()
            _refresh_resource_lease(pool, now=ready_at)
            with self._lock:
                self._task_pools[pool_id] = pool
                self._record_task_pool_lifecycle_timing_locked(
                    pool,
                    metric="executor_create",
                    elapsed_ms=executor_create_ms,
                )
                self._register_client_code_token_locked(
                    client_id=pool.pool_id,
                    code_version=pool.code_version,
                    code_token=pool.pool_token,
                )
                self._register_client_code_managed_globals_locked(
                    client_id=pool.pool_id,
                    code_version=pool.code_version,
                    runtime_key=pool.pool_id,
                    managed_global_names=pool.managed_global_names,
                )
                self._publish_resource_progress_locked(
                    resource_kind="task_pool",
                    resource_id=pool_id,
                    stage="create_succeeded",
                    state="succeeded",
                    op_id=normalized_create_request_id,
                    op_type="create",
                    op_status="succeeded",
                )
                self._publish_resource_readiness_locked(
                    resource_kind="task_pool",
                    resource_id=pool_id,
                    readiness="ready",
                )
            self._finish_create_request(
                kind="task_pool",
                create_request_id=normalized_create_request_id,
                fingerprint=create_request_fingerprint,
                resource_id=pool_id,
            )
            self._release_reserved_worker_slots(reserved_attr="_task_pool_worker_reserved", reserved=reserved)
            self.request_infocenter_sync()
            return pool
        except Exception as exc:
            self._release_reserved_worker_slots(reserved_attr="_task_pool_worker_reserved", reserved=reserved)
            with contextlib.suppress(Exception):
                executor_host.stop_task_pool(pool_id=pool_id, reason="create task pool failed")
            self._fail_create_request(kind="task_pool", create_request_id=normalized_create_request_id, error=exc)
            with self._lock:
                self._publish_resource_failure_locked(
                    resource_kind="task_pool",
                    resource_id=pool_id,
                    reason=repr(exc),
                    stage="create_failed",
                )
            raise

    @staticmethod
    def _worker_result_limits(policy_id: str) -> tuple:
        limits = merge_payload_limits_with_effective_policy(get_payload_policy("result").limits, get_policy_profile(policy_id))
        return limits.inline_result_threshold_bytes, limits.inline_result_hard_limit_bytes

    def submit_pool_tasks(
        self,
        *,
        pool_id: str,
        pool_token: str,
        tasks: Sequence[pb2.TaskSubmitItem],
        job_id: str = "",
    ) -> Tuple[List[pb2.TaskAccepted], List[pb2.TaskRejected]]:
        accepted: List[pb2.TaskAccepted] = []
        rejected: List[pb2.TaskRejected] = []
        log_payload_flow(
            "taskpool_submit_state",
            pool_id=str(pool_id or "").strip(),
            task_count=len(tasks),
            job_id=str(job_id or "").strip(),
        )
        normalized_pool_id = str(pool_id or "").strip()
        normalized_job_id = str(job_id or "").strip()
        reserved_items: List[pb2.TaskSubmitItem] = []
        with self._cv:
            pool = self._task_pools.get(normalized_pool_id)
            if pool is None:
                raise KeyError("task pool not found")
            self._require_pool_token(pool, pool_token)
            if pool.status != "RUNNING":
                raise RuntimeError("task pool not running")
            readiness = str(getattr(pool, "readiness", "") or "").strip().lower()
            if readiness and readiness != "ready":
                raise RuntimeError(f"task pool {readiness}")
            artifact = self._codes.get(pool.code_version)
            if artifact is None:
                raise RuntimeError("code artifact missing")
            if self._executor_host is None:
                raise RuntimeError("executor host unavailable")
            node_queue_occupancy = self._node_queue_occupancy_locked()
            for item in tasks:
                task_id = str(item.task_id or "").strip()
                if task_id in self._pool_tasks or task_id in self._pool_task_reserved_ids:
                    rejected.append(
                        pb2.TaskRejected(
                            task_id=task_id,
                            code=pb2.ERROR_CODE_DUPLICATE_TASK,
                            message="duplicate task_id",
                        )
                    )
                    continue
                if node_queue_occupancy >= int(self.queue_capacity):
                    rejected.append(
                        pb2.TaskRejected(
                            task_id=task_id,
                            code=pb2.ERROR_CODE_QUEUE_FULL,
                            message=(
                                f"node queue capacity exceeded "
                                f"(queue_capacity={int(self.queue_capacity)}, pool_id={normalized_pool_id})"
                            ),
                        )
                    )
                    continue
                self._pool_task_reserved_ids.add(task_id)
                reserved_items.append(item)
                node_queue_occupancy += 1

        work_dir = _code_data_dir(self._artifact_dir, code_version=artifact.code_version)
        transport_request_size = 0
        # Local reuse keeps config.py as authority while avoiding repeated helper calls in this hot loop.
        task_submit_policy = get_payload_policy("task_submit")
        for item in reserved_items:
            task_id = str(item.task_id or "").strip()
            record: Optional[TaskState] = None
            try:
                if item.HasField("transport_payload") and str(item.transport_payload.codec or "").strip():
                    item_serialization_mode, _raw_payload, item_payload_size = validate_transport_payload_bytes(
                        item.transport_payload.codec,
                        item.transport_payload.version,
                        item.transport_payload.payload,
                        context="taskpool_session",
                        limit_bytes=task_submit_policy.inline_payload_hard_limit_bytes,
                    )
                    proposed_request_size = transport_request_size + item_payload_size
                    validate_inline_request_size(
                        proposed_request_size,
                        limit_bytes=task_submit_policy.inline_payload_hard_limit_bytes,
                        context="taskpool submit request",
                    )
                    transport_request_size = proposed_request_size
                    item_uses_transport_payload = True
                    decoded_payload = make_validated_inline_transport_carrier(
                        codec=item_serialization_mode,
                        payload=_raw_payload,
                        content_size=item_payload_size,
                        payload_mode="task_submit",
                        context="taskpool_session",
                    )
                else:
                    item_uses_transport_payload = False
                    raw_payload = struct_to_python(item.payload)
                    item_serialization_mode = detect_transport_mode(raw_payload, default="legacy_v1")
                    decoded_payload = decode_payload_from_transport(
                        raw_payload,
                        policy=task_submit_policy,
                        mode=item_serialization_mode,
                        context="taskpool_session",
                    )
                now = utc_now()
                record = TaskState(
                    task_id=task_id,
                    client_id=pool.pool_id,
                    job_id=normalized_job_id,
                    code_version=pool.code_version,
                    runtime_key=str(item.runtime_key or "").strip(),
                    execution_mode=pb2.EXECUTION_MODE_PERSISTENT,
                    payload=decoded_payload,
                    timeout_hint_sec=max(0, item.timeout_hint_sec),
                    priority=max(1, item.priority or 1),
                    status=pb2.TASK_STATUS_RUNNING,
                    attempt=1,
                    worker_id=f"task-pool:{pool.pool_id}",
                    lease_id=str(uuid.uuid4()),
                    started_at=now,
                    last_heartbeat_at=now,
                    serialization_mode=item_serialization_mode,
                    use_transport_result=item_uses_transport_payload,
                )
                with self._cv:
                    current_pool = self._task_pools.get(normalized_pool_id)
                    if current_pool is None:
                        self._pool_task_reserved_ids.discard(task_id)
                        rejected.append(
                            pb2.TaskRejected(
                                task_id=task_id,
                                code=pb2.ERROR_CODE_INTERNAL_ERROR,
                                message="task pool not found",
                            )
                        )
                        continue
                    if current_pool.status != "RUNNING":
                        self._pool_task_reserved_ids.discard(task_id)
                        rejected.append(
                            pb2.TaskRejected(
                                task_id=task_id,
                                code=pb2.ERROR_CODE_INTERNAL_ERROR,
                                message="task pool not running",
                            )
                        )
                        continue
                    self._pool_task_reserved_ids.discard(task_id)
                    self._pool_tasks[task_id] = record
                    self._active_pool_task_ids.add(task_id)
            except Exception as exc:
                with self._cv:
                    self._pool_task_reserved_ids.discard(task_id)
                    current = self._pool_tasks.get(task_id)
                    if record is not None and current is record:
                        self._pool_tasks.pop(task_id, None)
                        self._active_pool_task_ids.discard(task_id)
                rejected.append(
                    pb2.TaskRejected(
                        task_id=task_id,
                        code=pb2.ERROR_CODE_INTERNAL_ERROR,
                        message=f"prepare task failed: {exc}",
                    )
                )
                continue

            try:
                build_start = time.perf_counter()
                execute_spec = _build_execute_spec(
                    artifact,
                    object_dir=self._object_dir,
                    work_dir=work_dir,
                    method_name=artifact.entry_callable,
                    payload=self._resolve_memory_object_refs_in_payload_locked(record.payload),
                    payload_mode="task_submit",
                    serialization_mode=item_serialization_mode,
                    use_transport_result=item_uses_transport_payload,
                    managed_globals_scope_dir=pool.managed_globals_scope_dir,
                    managed_globals_digest=pool.managed_globals_digest,
                )
                execute_spec["result_limits"] = self._worker_result_limits(pool.policy_id)
                record.dispatch_build_execute_spec_ms = (time.perf_counter() - build_start) * 1000.0
                self._executor_host.submit_pool_task(
                    pool_id=pool.pool_id,
                    task_id=task_id,
                    attempt=record.attempt,
                    execute_spec=execute_spec,
                )
            except Exception as exc:
                with self._cv:
                    current = self._pool_tasks.get(task_id)
                    if current is record:
                        self._pool_tasks.pop(task_id, None)
                        self._active_pool_task_ids.discard(task_id)
                rejected.append(
                    pb2.TaskRejected(
                        task_id=task_id,
                        code=pb2.ERROR_CODE_INTERNAL_ERROR,
                        message=f"submit task to executor failed: {exc}",
                    )
                )
                continue

            with self._cv:
                current_pool = self._task_pools.get(normalized_pool_id)
                if current_pool is not None:
                    current_pool.task_count += 1
            accepted.append(pb2.TaskAccepted(task_id=task_id, status=pb2.TASK_STATUS_QUEUED))
        log_payload_flow(
            "taskpool_submit_state_result",
            pool_id=str(pool_id or "").strip(),
            accepted=len(accepted),
            rejected=len(rejected),
        )
        return accepted, rejected

    def pull_pool_results(
        self,
        *,
        pool_id: str,
        pool_token: str,
        limit: int = 100,
        wait_ms: int = 0,
        cursor: str = "",
    ) -> Tuple[List[pb2.TaskResult], str]:
        pool = self.task_pool(pool_id)
        self._require_pool_token(pool, pool_token)
        results, next_cursor = self._pool_result_hook.pull(
            pool.pool_id,
            limit=max(1, int(limit or 100)),
            wait_ms=max(0, int(wait_ms or 0)),
            cursor=cursor,
        )
        if results:
            with self._cv:
                for item in results:
                    task_id = str(item.task_id or "").strip()
                    if not task_id:
                        continue
                    task = self._pool_tasks.get(task_id)
                    if task is None:
                        continue
                    if self._pool_task_is_terminal_status(int(task.status or 0)):
                        self._pool_tasks.pop(task_id, None)
                        self._active_pool_task_ids.discard(task_id)
        log_payload_flow(
            "taskpool_pull_results_state",
            pool_id=str(pool_id or "").strip(),
            result_count=len(results),
            next_cursor=next_cursor,
        )
        return results, next_cursor

    def close_task_pool(
        self,
        *,
        owner_client_id: str,
        pool_id: str,
        pool_token: str,
        reason: str = "",
    ) -> TaskPoolState:
        normalized = str(pool_id or "").strip()
        stop_executor = None
        with self._lock:
            pool = self._task_pools.get(normalized)
            if pool is None:
                raise KeyError("task pool not found")
            if pool.owner_client_id != str(owner_client_id or "").strip():
                raise PermissionError("owner_client_id mismatch")
            self._require_pool_token(pool, pool_token)
            was_running = pool.is_running()
            previous_reason = str(pool.stop_reason or "").strip()
            stop_reason = str(reason or "owner requested").strip() or "owner requested"
            if not was_running and previous_reason:
                stop_reason = previous_reason
            stop_executor = self._stop_task_pool_resource_locked(pool, reason=stop_reason, async_stop=False)
            closed_pool = pool

        if stop_executor is not None:
            executor_host, closed_pool_id, closed_reason = stop_executor
            self._submit_stop_task_pool(executor_host, pool_id=closed_pool_id, reason=closed_reason)
        self.request_infocenter_sync()
        return closed_pool

    def cancel_pool_job(
        self,
        *,
        pool_id: str,
        pool_token: str,
        job_id: str,
        reason: str = "",
    ) -> Tuple[int, int, int, int]:
        normalized_pool_id = str(pool_id or "").strip()
        normalized_job_id = str(job_id or "").strip()
        if not normalized_job_id:
            raise ValueError("job_id is required")
        with self._cv:
            pool = self._task_pools.get(normalized_pool_id)
            if pool is None:
                raise KeyError("task pool not found")
            self._require_pool_token(pool, pool_token)
            queued_cancelled = 0
            running_marked = 0
            already_done = 0
            matched = 0
            for task in self._pool_tasks.values():
                if task.client_id != normalized_pool_id:
                    continue
                if task.job_id != normalized_job_id:
                    continue
                matched += 1
                if task.status in (
                    pb2.TASK_STATUS_SUCCEEDED,
                    pb2.TASK_STATUS_FAILED_USER,
                    pb2.TASK_STATUS_FAILED_INFRA,
                    pb2.TASK_STATUS_CANCELLED,
                ):
                    already_done += 1
                    continue
                task.cancel_requested = True
                if task.status == pb2.TASK_STATUS_QUEUED:
                    task.status = pb2.TASK_STATUS_CANCELLED
                    self._active_pool_task_ids.discard(str(task.task_id or "").strip())
                    task.finished_at = utc_now()
                    task.error_type = "Cancelled"
                    task.error_message = reason or f"cancelled by pool job_id={normalized_job_id}"
                    pool.returned_count += 1
                    self._pool_result_hook.push(normalized_pool_id, task.as_result())
                    queued_cancelled += 1
                elif task.status == pb2.TASK_STATUS_RUNNING:
                    running_marked += 1
            if queued_cancelled or running_marked:
                self._cv.notify_all()
            not_found = 0 if matched else 1
            return queued_cancelled, running_marked, already_done, not_found

    def heartbeat_task_pool(
        self,
        *,
        owner_client_id: str,
        pool_id: str,
        pool_token: str,
    ) -> TaskPoolState:
        normalized = str(pool_id or "").strip()
        started_at = time.perf_counter()
        lock_wait_started_at = started_at
        self._lock.acquire()
        lock_wait_sec = time.perf_counter() - lock_wait_started_at
        try:
            pool = self._task_pools.get(normalized)
            if pool is None:
                raise KeyError("task pool not found")
            if pool.owner_client_id != str(owner_client_id or "").strip():
                raise PermissionError("owner_client_id mismatch")
            self._require_pool_token(pool, pool_token)
            if pool.status != "RUNNING":
                raise RuntimeError("task pool not running")
            now = utc_now()
            pool.last_heartbeat_at = now
            pool.lease_expire_at = now + timedelta(seconds=pool.heartbeat_timeout_sec)
            pool.stop_reason = ""
            pool.failure_at = None
            if int(pool.alive_workers or 0) > 0 and hasattr(pool, "degraded"):
                pool.degraded = False
            return pool
        finally:
            total_sec = time.perf_counter() - started_at
            self._lock.release()
            if lock_wait_sec >= HEARTBEAT_LOCK_WAIT_LOG_SEC or total_sec >= HEARTBEAT_TOTAL_LOG_SEC:
                logger.warning(
                    "task pool heartbeat slow pool_id=%s owner_client_id=%s lock_wait_sec=%.3f total_sec=%.3f",
                    normalized,
                    str(owner_client_id or "").strip(),
                    lock_wait_sec,
                    total_sec,
                )

    def heartbeat_service(self, *, owner_client_id: str, service_id: str, service_token: str) -> ServiceSession:
        now = utc_now()
        normalized = str(service_id or "").strip()
        started_at = time.perf_counter()
        lock_wait_started_at = started_at
        self._lock.acquire()
        lock_wait_sec = time.perf_counter() - lock_wait_started_at
        try:
            session = self._services.get(service_id)
            if session is None:
                raise KeyError("service not found")
            if session.owner_client_id != owner_client_id:
                raise PermissionError("owner_client_id mismatch")
            self._require_service_token(session, service_token)
            if session.status == pb2.SERVICE_STATUS_STOPPED:
                raise RuntimeError("service is stopped")
            session.last_heartbeat_at = now
            session.lease_expire_at = now + timedelta(seconds=session.heartbeat_timeout_sec)
            session.stop_reason = ""
            session.failure_at = None
            if int(session.alive_workers or 0) > 0:
                session.degraded = False
            return session
        finally:
            total_sec = time.perf_counter() - started_at
            self._lock.release()
            if lock_wait_sec >= HEARTBEAT_LOCK_WAIT_LOG_SEC or total_sec >= HEARTBEAT_TOTAL_LOG_SEC:
                logger.warning(
                    "service heartbeat slow service_id=%s owner_client_id=%s lock_wait_sec=%.3f total_sec=%.3f",
                    normalized,
                    str(owner_client_id or "").strip(),
                    lock_wait_sec,
                    total_sec,
                )

    def end_service(self, *, owner_client_id: str, service_id: str, service_token: str, reason: str) -> ServiceSession:
        with self._lock:
            session = self._services.get(service_id)
            if session is None:
                raise KeyError("service not found")
            if session.owner_client_id != owner_client_id:
                raise PermissionError("owner_client_id mismatch")
            self._require_service_token(session, service_token)
            self._stop_service_locked(session, reason=reason or "owner requested")
            return session

    def get_service(self, service_id: str) -> ServiceSession:
        with self._lock:
            session = self._services.get(service_id)
            if session is None:
                raise KeyError("service not found")
            return session

    def _stop_service_locked(self, session: ServiceSession, *, reason: str) -> None:
        self._stop_service_resource_locked(session, reason=reason, async_stop=True)
        self.request_infocenter_sync()

    def _stop_service_resource_locked(
        self,
        session: ServiceSession,
        *,
        reason: str,
        async_stop: bool = True,
    ) -> Optional[Tuple[ExecutorBackend, str, str]]:
        if session.status == pb2.SERVICE_STATUS_STOPPED:
            return None
        stop_reason = str(reason or "owner requested").strip() or "owner requested"
        stop_executor = None
        if self._executor_host is not None and session.executor_ready:
            stop_executor = (self._executor_host, str(session.service_id or ""), stop_reason)
        session.status = pb2.SERVICE_STATUS_DRAINING
        session.executor_ready = False
        session.stop_reason = stop_reason
        session.alive_workers = 0
        session.degraded = False
        session.readiness = "stopped"
        session.readiness_reason = stop_reason
        session.status = pb2.SERVICE_STATUS_STOPPED
        stopped_at = utc_now()
        session.failure_at = stopped_at
        session.lease_expire_at = stopped_at
        self._drop_create_requests_for_resource_locked(kind="service", resource_id=session.service_id)
        self._publish_resource_signal_locked(
            resource_kind="service",
            resource_id=session.service_id,
            signal_type="stop" if stop_reason != "owner heartbeat timeout" else "failure",
            state="stopped",
            reason=stop_reason,
        )
        if stop_executor is None:
            return None
        executor_host, service_id, stop_reason = stop_executor
        if async_stop:
            self._submit_stop_service(executor_host, service_id=service_id, reason=stop_reason)
            return None
        return stop_executor

    def _shutdown_all_services(self) -> None:
        stop_executors: List[Tuple[ExecutorBackend, str, str]] = []
        with self._lock:
            sessions = list(self._services.values())
            for session in sessions:
                stop_executor = self._stop_service_resource_locked(
                    session,
                    reason=_resource_stop_reason("nodecontrol shutdown"),
                    async_stop=False,
                )
                if stop_executor is not None:
                    stop_executors.append(stop_executor)
        for executor_host, service_id, reason in stop_executors:
            try:
                executor_host.stop_service(service_id=service_id, reason=reason)
                with self._lock:
                    self._clear_deploy_health_block_locked(
                        source="service cleanup failed",
                        resource_kind="service",
                        resource_id=service_id,
                    )
            except Exception:
                pass

    def _shutdown_all_task_pools(self) -> None:
        stop_executors: List[Tuple[ExecutorBackend, str, str]] = []
        with self._lock:
            pools = list(self._task_pools.values())
            for pool in pools:
                stop_executor = self._stop_task_pool_for_shutdown_locked(
                    pool,
                    reason=_resource_stop_reason("nodecontrol shutdown"),
                )
                if stop_executor is not None:
                    stop_executors.append(stop_executor)
        for executor_host, pool_id, reason in stop_executors:
            try:
                executor_host.stop_task_pool(pool_id=pool_id, reason=reason)
            except Exception:
                pass

    def list_service_methods(self, service_id: str) -> List[Dict[str, str]]:
        with self._lock:
            session = self._services.get(service_id)
            if session is None:
                raise KeyError("service not found")
            out = []
            for method in sorted(session.methods.keys()):
                qualified, doc = session.methods.get(method, ("", ""))
                out.append({"method": method, "qualified_name": qualified, "doc": doc})
            return out

    def _invoke_service_call(
        self,
        *,
        service_id: str,
        method: str,
        payload: dict,
        service_token: str,
        timeout_sec: float,
        serialization_mode: str = "",
        use_transport_result: Optional[bool] = None,
    ) -> Tuple[int, Dict[str, object]]:
        total_start = time.perf_counter()
        requested_method = str(method or "").strip()
        if not requested_method:
            return 400, {"ok": False, "error": "method is required"}
        self._ensure_executor_host_alive()
        with self._lock:
            session = self._services.get(service_id)
            if session is None:
                return 404, {"ok": False, "error": "service not found"}
            if session.status != pb2.SERVICE_STATUS_RUNNING:
                return 409, self._service_stopped_error_payload(session)
            if not self._service_token_allowed(session, service_token):
                return 401, {"ok": False, "error": "invalid service token"}
            if requested_method not in session.methods:
                return 404, {"ok": False, "error": f"method not found: {requested_method}"}
            artifact = self._codes.get(session.code_version)
            if artifact is None:
                return 500, {"ok": False, "error": "artifact missing"}
            if not session.executor_ready or self._executor_host is None:
                return 409, self._service_stopped_error_payload(session, fallback="service executor stopped")
            session.request_count += 1
            session.in_flight = self._service_inflight_locked(session)
            prepared_payload = (
                payload
                if is_inline_transport_carrier(payload)
                else self._resolve_memory_object_refs_in_payload_locked(payload or {})
            )
        self._touch_code_last_at_throttled(code_version=artifact.code_version)
        setup_end = time.perf_counter()

        try:
            build_execute_spec_ms = 0.0
            executor_start = 0.0
            build_start = time.perf_counter()
            execute_spec = _build_execute_spec(
                artifact,
                object_dir=self._object_dir,
                work_dir=_code_data_dir(self._artifact_dir, code_version=artifact.code_version),
                method_name=requested_method,
                payload=prepared_payload,
                payload_mode="http_call",
                serialization_mode=str(serialization_mode or "").strip().lower(),
                use_transport_result=use_transport_result,
                managed_globals_scope_dir=session.managed_globals_scope_dir,
                managed_globals_digest=session.managed_globals_digest,
                invoke_context=(
                    {
                        "_service_id": service_id,
                        "_service_token": service_token,
                        "_timeout_sec": timeout_sec,
                        "_serialization_mode": str(serialization_mode or "").strip().lower(),
                        "_use_transport_result": use_transport_result,
                    }
                    if artifact.source_kind == SOURCE_KIND_MODULE_IMPORT
                    else None
                ),
            )
            execute_spec["result_limits"] = self._worker_result_limits(session.policy_id)
            build_end = time.perf_counter()
            build_execute_spec_ms = (build_end - build_start) * 1000.0
            executor_start = build_end
            resp = self._executor_host.call_service(
                service_id=service_id,
                timeout_sec=max(0.1, timeout_sec),
                execute_spec=execute_spec,
            )
            executor_end = time.perf_counter()
            if not resp.get("ok", False):
                if resp.get("timeout", False):
                    raise FutureTimeout()
                raise RuntimeError(str(resp.get("error", "service invoke failed")))
            status_text = str(resp.get("status_text", "FAILED_INFRA") or "FAILED_INFRA")
            result = resp.get("result")
            err_type = str(resp.get("err_type", "") or "")
            err_message = str(resp.get("err_message", "") or "")
            subprocess_timings = dict(resp.get("timings") or {})
        except FutureTimeout:
            with self._lock:
                session = self._services.get(service_id)
                if session is not None:
                    session.returned_count += 1
                    session.in_flight = self._service_inflight_locked(session)
                    self._record_service_timing_locked(
                        session,
                        method=requested_method,
                        ok=False,
                        http_status=504,
                        setup_ms=(setup_end - total_start) * 1000.0,
                        build_execute_spec_ms=build_execute_spec_ms,
                        executor_ms=(time.perf_counter() - executor_start) * 1000.0 if executor_start > 0 else 0.0,
                        finalize_ms=0.0,
                        total_ms=(time.perf_counter() - total_start) * 1000.0,
                        subprocess_timings=None,
                        error_type="Timeout",
                        error_message="invoke timeout",
                    )
            return 504, {
                "ok": False,
                "error_code": execution_error_code("FAILED_INFRA", error_type="Timeout").value,
                "error": "invoke timeout",
            }
        except Exception as exc:
            with self._lock:
                session = self._services.get(service_id)
                if session is not None:
                    session.returned_count += 1
                    session.in_flight = self._service_inflight_locked(session)
                    stopped_payload = (
                        self._service_stopped_error_payload(session, fallback=repr(exc))
                        if session.status != pb2.SERVICE_STATUS_RUNNING or str(session.stop_reason or "").strip()
                        else None
                    )
                    self._record_service_timing_locked(
                        session,
                        method=requested_method,
                        ok=False,
                        http_status=500,
                        setup_ms=(setup_end - total_start) * 1000.0,
                        build_execute_spec_ms=build_execute_spec_ms,
                        executor_ms=(time.perf_counter() - executor_start) * 1000.0 if executor_start > 0 else 0.0,
                        finalize_ms=0.0,
                        total_ms=(time.perf_counter() - total_start) * 1000.0,
                        subprocess_timings=None,
                        error_type=exc.__class__.__name__,
                        error_message=repr(exc),
                    )
                    if stopped_payload is not None:
                        return 409, stopped_payload
            return 500, {
                "ok": False,
                "error_code": execution_error_code(
                    "FAILED_INFRA",
                    error_type=exc.__class__.__name__,
                    error_message=str(exc),
                ).value,
                "error": repr(exc),
            }

        with self._lock:
            session = self._services.get(service_id)
            if session is not None:
                session.returned_count += 1
                session.in_flight = self._service_inflight_locked(session)
        finalize_start = time.perf_counter()

        if status_text == "SUCCEEDED":
            if isinstance(result, StoredResultArtifact):
                data_store = self.data_store
                with self._lock:
                    data_store.register_stored_result(result)
                result = data_store.result_ref_from_stored_artifact(result)
            finalize_end = time.perf_counter()
            with self._lock:
                session = self._services.get(service_id)
                if session is not None:
                    self._record_service_timing_locked(
                        session,
                        method=requested_method,
                        ok=True,
                        http_status=200,
                        setup_ms=(setup_end - total_start) * 1000.0,
                        build_execute_spec_ms=build_execute_spec_ms,
                        executor_ms=(executor_end - executor_start) * 1000.0,
                        finalize_ms=(finalize_end - finalize_start) * 1000.0,
                        total_ms=(finalize_end - total_start) * 1000.0,
                        subprocess_timings=subprocess_timings,
                    )
            return 200, {"ok": True, "method": requested_method, "data": {} if result is None else result}
        if status_text == "FAILED_USER":
            _ok, normalized_error_type, normalized_error_message = normalize_invoke_error(
                status_text,
                error_type=err_type,
                error_message=err_message,
                user_fallback="user error",
                infra_fallback="infra error",
            )
            finalize_end = time.perf_counter()
            with self._lock:
                session = self._services.get(service_id)
                if session is not None:
                    self._record_service_timing_locked(
                        session,
                        method=requested_method,
                        ok=False,
                        http_status=400,
                        setup_ms=(setup_end - total_start) * 1000.0,
                        build_execute_spec_ms=build_execute_spec_ms,
                        executor_ms=(executor_end - executor_start) * 1000.0,
                        finalize_ms=(finalize_end - finalize_start) * 1000.0,
                        total_ms=(finalize_end - total_start) * 1000.0,
                        subprocess_timings=subprocess_timings,
                        error_type=normalized_error_type,
                        error_message=normalized_error_message,
                    )
            return 400, {
                "ok": False,
                "method": requested_method,
                "error_code": execution_error_code(
                    status_text,
                    error_type=normalized_error_type,
                    error_message=normalized_error_message,
                ).value,
                "error_type": normalized_error_type,
                "error": normalized_error_message,
            }
        if status_text == DEPENDENCY_FAILURE_STATUS:
            _ok, normalized_error_type, normalized_error_message = normalize_invoke_error(
                status_text,
                error_type=err_type,
                error_message=err_message,
                user_fallback="user error",
                infra_fallback="dependency runtime error",
            )
            finalize_end = time.perf_counter()
            with self._lock:
                session = self._services.get(service_id)
                if session is not None:
                    self._record_service_timing_locked(
                        session,
                        method=requested_method,
                        ok=False,
                        http_status=503,
                        setup_ms=(setup_end - total_start) * 1000.0,
                        build_execute_spec_ms=build_execute_spec_ms,
                        executor_ms=(executor_end - executor_start) * 1000.0,
                        finalize_ms=(finalize_end - finalize_start) * 1000.0,
                        total_ms=(finalize_end - total_start) * 1000.0,
                        subprocess_timings=subprocess_timings,
                        error_type=normalized_error_type,
                        error_message=normalized_error_message,
                    )
                    self._mark_service_dependency_failure_locked(
                        session,
                        reason=normalized_error_message,
                        method=requested_method,
                    )
            return 503, {
                "ok": False,
                "method": requested_method,
                "error_code": execution_error_code(
                    status_text,
                    error_type=normalized_error_type,
                    error_message=normalized_error_message,
                ).value,
                "error_type": normalized_error_type,
                "error": normalized_error_message,
            }
        _ok, normalized_error_type, normalized_error_message = normalize_invoke_error(
            status_text,
            error_type=err_type,
            error_message=err_message,
            user_fallback="user error",
            infra_fallback="infra error",
        )
        finalize_end = time.perf_counter()
        with self._lock:
            session = self._services.get(service_id)
            if session is not None:
                self._record_service_timing_locked(
                    session,
                    method=requested_method,
                    ok=False,
                    http_status=503,
                    setup_ms=(setup_end - total_start) * 1000.0,
                    build_execute_spec_ms=build_execute_spec_ms,
                    executor_ms=(executor_end - executor_start) * 1000.0,
                    finalize_ms=(finalize_end - finalize_start) * 1000.0,
                    total_ms=(finalize_end - total_start) * 1000.0,
                    subprocess_timings=subprocess_timings,
                    error_type=normalized_error_type,
                    error_message=normalized_error_message,
                )
        return 503, {
            "ok": False,
            "method": requested_method,
            "error_code": execution_error_code(
                status_text,
                error_type=normalized_error_type,
                error_message=normalized_error_message,
            ).value,
            "error_type": normalized_error_type,
            "error": normalized_error_message,
        }

    def _invoke_service_http(
        self,
        service_id: str,
        method: str,
        payload: dict,
        service_token: str,
        timeout_sec: float,
        serialization_mode: str = "",
        use_transport_result: bool = False,
        stream_response: bool = False,
    ) -> Union[Tuple[int, Dict[str, object]], StreamingHttpResponse]:
        if stream_response:
            return self._invoke_service_stream_http(
                service_id=service_id,
                method=method,
                payload=payload,
                service_token=service_token,
                timeout_sec=timeout_sec,
                serialization_mode=serialization_mode,
                use_transport_result=use_transport_result,
            )
        return self._invoke_service_call(
            service_id=service_id,
            method=method,
            payload=payload,
            service_token=service_token,
            timeout_sec=timeout_sec,
            serialization_mode=serialization_mode,
            use_transport_result=use_transport_result,
        )

    def _invoke_service_stream_http(
        self,
        *,
        service_id: str,
        method: str,
        payload: dict,
        service_token: str,
        timeout_sec: float,
        serialization_mode: str = "",
        use_transport_result: Optional[bool] = None,
    ) -> Union[StreamingHttpResponse, Tuple[int, Dict[str, object]]]:
        total_start = time.perf_counter()
        requested_method = str(method or "").strip()
        if not requested_method:
            return 400, {"ok": False, "error": "method is required"}
        self._ensure_executor_host_alive()
        with self._lock:
            session = self._services.get(service_id)
            if session is None:
                return 404, {"ok": False, "error": "service not found"}
            if session.status != pb2.SERVICE_STATUS_RUNNING:
                return 409, self._service_stopped_error_payload(session)
            if not self._service_token_allowed(session, service_token):
                return 401, {"ok": False, "error": "invalid service token"}
            if requested_method not in session.methods:
                return 404, {"ok": False, "error": f"method not found: {requested_method}"}
            artifact = self._codes.get(session.code_version)
            if artifact is None:
                return 500, {"ok": False, "error": "artifact missing"}
            if not session.executor_ready or self._executor_host is None:
                return 409, self._service_stopped_error_payload(session, fallback="service executor stopped")
            session.request_count += 1
            session.in_flight = self._service_inflight_locked(session)
            prepared_payload = (
                payload
                if is_inline_transport_carrier(payload)
                else self._resolve_memory_object_refs_in_payload_locked(payload or {})
            )
        self._touch_code_last_at_throttled(code_version=artifact.code_version)
        setup_end = time.perf_counter()
        try:
            build_start = time.perf_counter()
            execute_spec = _build_execute_spec(
                artifact,
                object_dir=self._object_dir,
                work_dir=_code_data_dir(self._artifact_dir, code_version=artifact.code_version),
                method_name=requested_method,
                payload=prepared_payload,
                payload_mode="http_call",
                serialization_mode=str(serialization_mode or "").strip().lower(),
                use_transport_result=use_transport_result,
                managed_globals_scope_dir=session.managed_globals_scope_dir,
                managed_globals_digest=session.managed_globals_digest,
                invoke_context=(
                    {
                        "_service_id": service_id,
                        "_service_token": service_token,
                        "_timeout_sec": timeout_sec,
                        "_serialization_mode": str(serialization_mode or "").strip().lower(),
                        "_use_transport_result": use_transport_result,
                    }
                    if artifact.source_kind == SOURCE_KIND_MODULE_IMPORT
                    else None
                ),
            )
            execute_spec["result_limits"] = self._worker_result_limits(session.policy_id)
            build_end = time.perf_counter()
        except Exception as exc:
            with self._lock:
                session = self._services.get(service_id)
                if session is not None:
                    session.returned_count += 1
                    session.in_flight = self._service_inflight_locked(session)
            return 500, {"ok": False, "error": repr(exc)}
        build_execute_spec_ms = (build_end - build_start) * 1000.0
        executor_start = build_end
        # Resolve once per stream request; each item still enforces the current config-derived limit.
        inline_result_limit_bytes = get_payload_policy("result").inline_result_hard_limit_bytes

        def _iter_stream():
            status_text = "FAILED_INFRA"
            err_type = ""
            err_message = ""
            subprocess_timings: Dict[str, Any] = {}
            item_count = 0
            executor_end = executor_start
            try:
                stream = self._executor_host.call_service_stream(
                    service_id=service_id,
                    timeout_sec=max(0.1, timeout_sec),
                    execute_spec=execute_spec,
                )
                for event in stream:
                    kind = str(event.get("kind", "") or "")
                    if kind == "service_stream_item":
                        result = event.get("result")
                        result = self._stream_result_value(result)
                        item_count += 1
                        yield self._encode_checked_stream_item_line(
                            {
                                "event": "item",
                                "index": int(event.get("item_index", item_count - 1) or (item_count - 1)),
                                "data": self._stream_event_data_value(
                                    result,
                                    serialization_mode=serialization_mode,
                                    inline_result_limit_bytes=inline_result_limit_bytes,
                                ),
                            },
                            inline_result_limit_bytes=inline_result_limit_bytes,
                        )
                        continue
                    if kind == "service_stream_done":
                        status_text = str(event.get("status_text", "FAILED_INFRA") or "FAILED_INFRA")
                        err_type = str(event.get("err_type", "") or "")
                        err_message = str(event.get("err_message", "") or "")
                        subprocess_timings = dict(event.get("timings") or {})
                        result_meta = event.get("result")
                        if isinstance(result_meta, dict):
                            item_count = max(item_count, int(result_meta.get("item_count", item_count) or item_count))
                        executor_end = time.perf_counter()
                        break
                else:
                    executor_end = time.perf_counter()
                    err_type = "StreamClosed"
                    err_message = "service stream ended without final response"
            except TimeoutError:
                executor_end = time.perf_counter()
                err_type = "Timeout"
                err_message = "invoke timeout"
            except Exception as exc:
                executor_end = time.perf_counter()
                err_type = exc.__class__.__name__
                err_message = repr(exc)

            finalize_start = time.perf_counter()
            if status_text == "SUCCEEDED":
                done_event = {"event": "done", "ok": True, "item_count": item_count}
                http_status = 200
                ok = True
                normalized_error_type = ""
                normalized_error_message = ""
            else:
                ok, normalized_error_type, normalized_error_message = normalize_invoke_error(
                    status_text,
                    error_type=err_type,
                    error_message=err_message,
                    user_fallback="user error",
                    infra_fallback="infra error",
                )
                done_event = {
                    "event": "done",
                    "ok": ok,
                    "item_count": item_count,
                    "error_type": normalized_error_type,
                    "error": normalized_error_message,
                }
                http_status = 400 if status_text == "FAILED_USER" else 503 if status_text == DEPENDENCY_FAILURE_STATUS else 500
            finalize_end = time.perf_counter()
            with self._lock:
                session = self._services.get(service_id)
                if session is not None:
                    session.returned_count += 1
                    session.in_flight = self._service_inflight_locked(session)
                    self._record_service_timing_locked(
                        session,
                        method=requested_method,
                        ok=(status_text == "SUCCEEDED"),
                        http_status=http_status,
                        setup_ms=(setup_end - total_start) * 1000.0,
                        build_execute_spec_ms=build_execute_spec_ms,
                        executor_ms=(executor_end - executor_start) * 1000.0,
                        finalize_ms=(finalize_end - finalize_start) * 1000.0,
                        total_ms=(finalize_end - total_start) * 1000.0,
                        subprocess_timings=subprocess_timings or None,
                        error_type=(normalized_error_type if status_text != "SUCCEEDED" else ""),
                        error_message=(normalized_error_message if status_text != "SUCCEEDED" else ""),
                    )
                    if status_text == DEPENDENCY_FAILURE_STATUS:
                        self._mark_service_dependency_failure_locked(
                            session,
                            reason=normalized_error_message,
                            method=requested_method,
                        )
            yield self._encode_stream_line(done_event)

        return StreamingHttpResponse(status_code=200, body_iter=_iter_stream())

    def _service_extra_get_http(
        self,
        service_id: str,
        path_parts: List[str],
        query: Dict[str, List[str]],
    ) -> Optional[Union[Tuple[object, ...], StreamingHttpResponse]]:
        del service_id
        del query
        if len(path_parts) != 2 or path_parts[0] != "objects":
            return None
        object_id = unquote(str(path_parts[1] or ""))
        artifact = self.get_object_artifact(object_id)
        if getattr(artifact, "storage_backend", "file") == "segment":
            source_path = _path(artifact.segment_path)
            source_offset = max(0, int(getattr(artifact, "segment_offset", 0) or 0))
            source_length = max(0, int(getattr(artifact, "segment_length", artifact.size_bytes) or artifact.size_bytes))
        else:
            source_path = _path(artifact.path)
            source_offset = 0
            source_length = max(0, int(getattr(artifact, "size_bytes", 0) or source_path.stat().st_size))

        def _iter_file_chunks(chunk_size: int = 1024 * 1024):
            remaining = source_length
            with source_path.open("rb") as fp:
                fp.seek(source_offset)
                while remaining > 0:
                    chunk = fp.read(min(max(1, int(chunk_size or 1)), remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    yield chunk

        return StreamingHttpResponse(
            status_code=200,
            body_iter=_iter_file_chunks(),
            content_type="application/octet-stream",
            extra_headers={
                "X-Pycloud-Object-Id": str(artifact.object_id),
                "X-Pycloud-Object-Format": str(artifact.format or ""),
                "X-Pycloud-Object-Size-Bytes": str(int(source_length or 0)),
            },
            content_length=source_length,
        )

    def call_service(
        self,
        *,
        service_id: str,
        method: str,
        payload: dict,
        service_token: str,
        timeout_sec: float,
        serialization_mode: str = "",
        use_transport_result: Optional[bool] = None,
    ) -> Tuple[int, Dict[str, object]]:
        return self._invoke_service_call(
            service_id=service_id,
            method=method,
            payload=payload,
            service_token=service_token,
            timeout_sec=timeout_sec,
            serialization_mode=serialization_mode,
            use_transport_result=use_transport_result,
        )

    def update_service_globals(
        self,
        *,
        owner_client_id: str,
        service_id: str,
        service_token: str,
        values: Dict[str, Any],
        serialization_mode: str = "",
    ) -> Tuple[str, List[str]]:
        started_at = time.perf_counter()
        lock_wait_started_at = started_at
        with self._lock:
            lock_wait_sec = time.perf_counter() - lock_wait_started_at
            lock_held_started_at = time.perf_counter()
            session = self._services.get(service_id)
            if session is None:
                raise KeyError("service not found")
            if session.owner_client_id != owner_client_id:
                raise PermissionError("owner_client_id mismatch")
            self._require_service_token(session, service_token)
            artifact = self._get_live_code_artifact_locked(session.code_version)
            if artifact is None:
                raise KeyError("code artifact not found")
            state = self._ensure_service_managed_globals_state_locked(session)
            if state is None:
                raise ValueError("service artifact did not declare managed globals")
            executor_host = self._executor_host
            service_id = session.service_id
            worker_count = session.worker_count
            method_name = next(iter(session.methods.keys()), artifact.entry_callable)
            service_executor_ready = bool(session.is_running() and session.executor_ready)
            lock_held_sec = time.perf_counter() - lock_held_started_at
        serialize_started_at = time.perf_counter()
        globals_digest, updated_names = self._update_managed_globals_state(
            state,
            values=values,
            serialization_mode=serialization_mode,
        )
        serialize_sec = time.perf_counter() - serialize_started_at
        with self._lock:
            current_session = self._services.get(service_id)
            if current_session is session:
                current_session.managed_globals_scope_dir = state.scope_dir
                current_session.managed_globals_digest = globals_digest
        if artifact is None or executor_host is None or not service_executor_ready:
            self._log_nodecontrol_slow_path(
                operation="update_service_globals",
                started_at=started_at,
                lock_wait_sec=lock_wait_sec,
                lock_held_sec=lock_held_sec,
                artifact_prepare_sec=serialize_sec,
                extra=f"service_id={service_id}",
            )
            return globals_digest, updated_names
        warmup_started_at = time.perf_counter()
        try:
            self._warmup_service_managed_globals(
                artifact=artifact,
                service_id=service_id,
                worker_count=worker_count,
                method_name=method_name,
                state=state,
                globals_digest=globals_digest,
            )
            executor_rpc_sec = time.perf_counter() - warmup_started_at
        except RuntimeError as exc:
            message = str(exc)
            if "service executor" not in message:
                raise
            executor_host.create_service(service_id=service_id, worker_count=worker_count)
            self._warmup_service_managed_globals(
                artifact=artifact,
                service_id=service_id,
                worker_count=worker_count,
                method_name=method_name,
                state=state,
                globals_digest=globals_digest,
            )
            executor_rpc_sec = time.perf_counter() - warmup_started_at
        self._log_nodecontrol_slow_path(
            operation="update_service_globals",
            started_at=started_at,
            lock_wait_sec=lock_wait_sec,
            lock_held_sec=lock_held_sec,
            executor_rpc_sec=executor_rpc_sec,
            artifact_prepare_sec=serialize_sec,
            extra=f"service_id={service_id}",
        )
        return globals_digest, updated_names

    def update_runtime_globals(
        self,
        *,
        client_id: str,
        code_version: str,
        runtime_key: str,
        code_token: str,
        values: Dict[str, Any],
        serialization_mode: str = "",
    ) -> Tuple[str, List[str]]:
        started_at = time.perf_counter()
        normalized_client_id = str(client_id or "").strip()
        normalized_code_version = str(code_version or "").strip()
        normalized_runtime_key = str(runtime_key or normalized_code_version).strip() or normalized_code_version
        lock_wait_started_at = started_at
        with self._lock:
            lock_wait_sec = time.perf_counter() - lock_wait_started_at
            lock_held_started_at = time.perf_counter()
            artifact = self._get_live_code_artifact_locked(normalized_code_version)
            if artifact is None:
                raise KeyError("code artifact not found")
            expected_code_token = self._client_code_tokens.get((normalized_client_id, normalized_code_version), "")
            if not code_token or not expected_code_token or expected_code_token != code_token:
                raise PermissionError("code_token mismatch")
            allowed_names = self._get_client_code_managed_globals_locked(
                client_id=normalized_client_id,
                code_version=normalized_code_version,
                runtime_key=normalized_runtime_key,
            )
            state = self._ensure_runtime_managed_globals_state_locked(
                client_id=normalized_client_id,
                code_version=normalized_code_version,
                runtime_key=normalized_runtime_key,
                allowed_names=allowed_names,
            )
            if state is None:
                raise ValueError("task artifact did not declare managed globals")
            executor_host = self._executor_host
            pool = self._task_pools.get(normalized_client_id)
            pool_id = str(pool.pool_id or "") if pool is not None else ""
            if pool is not None:
                method_name = pool.task_method
            else:
                method_name = artifact.entry_callable
            worker_count = int(pool.worker_count if pool is not None else self.worker_capacity)
            lock_held_sec = time.perf_counter() - lock_held_started_at
        serialize_started_at = time.perf_counter()
        globals_digest, updated_names = self._update_managed_globals_state(
            state,
            values=values,
            serialization_mode=serialization_mode,
        )
        serialize_sec = time.perf_counter() - serialize_started_at
        with self._lock:
            self._runtime_managed_globals[(normalized_client_id, normalized_code_version, normalized_runtime_key)] = state
            current_pool = self._task_pools.get(normalized_client_id)
            if current_pool is pool and current_pool is not None:
                current_pool.managed_globals_scope_dir = state.scope_dir
                current_pool.managed_globals_digest = globals_digest
        if artifact is None or executor_host is None:
            self._log_nodecontrol_slow_path(
                operation="update_runtime_globals",
                started_at=started_at,
                lock_wait_sec=lock_wait_sec,
                lock_held_sec=lock_held_sec,
                artifact_prepare_sec=serialize_sec,
                extra=f"client_id={normalized_client_id}",
            )
            return globals_digest, updated_names
        warmup_started = time.monotonic()
        if pool is not None:
            self._warmup_pool_managed_globals(
                artifact=artifact,
                pool_id=pool_id,
                worker_count=worker_count,
                method_name=method_name,
                state=state,
                globals_digest=globals_digest,
            )
            with self._lock:
                current_pool = self._task_pools.get(pool_id)
                if current_pool is not None:
                    self._record_task_pool_lifecycle_timing_locked(
                        current_pool,
                        metric="warmup",
                        elapsed_ms=(time.monotonic() - warmup_started) * 1000.0,
                    )
        else:
            execute_spec = _build_execute_spec(
                artifact,
                object_dir=self._object_dir,
                work_dir=_code_data_dir(self._artifact_dir, code_version=artifact.code_version),
                method_name=method_name,
                payload={},
                payload_mode="task_submit",
                managed_globals_scope_dir=state.scope_dir,
                managed_globals_digest=globals_digest,
                warmup_only=True,
            )
            self._execute_warmup(
                executor_host=executor_host,
                scope="runtime",
                key=normalized_runtime_key,
                worker_count=worker_count,
                execute_spec=execute_spec,
            )
        self._log_nodecontrol_slow_path(
            operation="update_runtime_globals",
            started_at=started_at,
            lock_wait_sec=lock_wait_sec,
            lock_held_sec=lock_held_sec,
            executor_rpc_sec=time.monotonic() - warmup_started,
            artifact_prepare_sec=serialize_sec,
            extra=f"client_id={normalized_client_id}",
        )
        return globals_digest, updated_names

    def _service_status_http(self, service_id: str) -> Tuple[int, Dict[str, object]]:
        try:
            info = self.service_status_info(service_id)
        except KeyError:
            return 404, {"ok": False, "error": "service not found"}
        return 200, {"ok": True, "service": info}

    def _service_methods_http(self, service_id: str, include_docs: bool) -> Tuple[int, Dict[str, object]]:
        del include_docs
        try:
            methods = self.list_service_methods(service_id)
        except KeyError:
            return 404, {"ok": False, "error": "service not found"}
        return 200, {"ok": True, "service_id": str(service_id or ""), "methods": methods}

    def service_status_info(self, service_id: str) -> Dict[str, object]:
        self._drain_executor_events()
        with self._lock:
            session = self._services.get(service_id)
            if session is None:
                raise KeyError("service not found")
            return _build_service_status_info(
                session,
                in_flight=self._service_inflight_locked(session),
            )

    def metrics(self) -> Dict[str, int]:
        with self._lock:
            active_tasks = [
                self._pool_tasks[task_id]
                for task_id in tuple(self._active_pool_task_ids)
                if task_id in self._pool_tasks
            ]
            queued = sum(1 for task in active_tasks if task.status == pb2.TASK_STATUS_QUEUED)
            service_inflight = sum(self._service_inflight_locked(session) for session in self._services.values())
            pool_inflight = sum(1 for task in active_tasks if task.status == pb2.TASK_STATUS_RUNNING)
            inflight = service_inflight + pool_inflight
            credit = max(0, self.queue_capacity - (queued + inflight))
            return {
                "queued": queued,
                "inflight": inflight,
                "running": inflight,
                "credit": credit,
                "queue_capacity": self.queue_capacity,
                "worker_capacity": self.worker_capacity,
                "uptime_sec": int((utc_now() - self.started_at).total_seconds()),
            }

    def service_reports(self, *, include_stopped: bool = False) -> List[pb2.ServiceRouteReport]:
        with self._lock:
            rows = [
                (session, self._service_inflight_locked(session))
                for session in self._services.values()
                if include_stopped or session.status != pb2.SERVICE_STATUS_STOPPED
            ]
        return [
            _build_service_route_report(session, in_flight=in_flight)
            for session, in_flight in rows
        ]

    def service_report_payloads(self, *, include_stopped: bool = False) -> List[Dict[str, object]]:
        with self._lock:
            rows = [
                (session, self._service_inflight_locked(session))
                for session in self._services.values()
                if include_stopped or session.status != pb2.SERVICE_STATUS_STOPPED
            ]
        return [
            _build_service_report_payload(session, in_flight=in_flight)
            for session, in_flight in rows
        ]

    def active_runtime_keys(self, *, limit: int = 10) -> List[str]:
        with self._lock:
            task_stats = self._collect_registrar_task_stats_locked()
            stats = dict(task_stats["runtime_stats"])
            rows: List[Tuple[int, int, float, str]] = [
                (running, queued, last_used, runtime_key)
                for runtime_key, (running, queued, last_used) in stats.items()
            ]
            rows.sort(key=lambda item: (-item[0], -item[1], -item[2], item[3]))
            return [runtime_key for _hot, _queued, _last_used, runtime_key in rows[: max(1, int(limit))]]

    def _collect_registrar_task_stats_locked(self) -> Dict[str, object]:
        inflight_by_pool: Dict[str, int] = {}
        runtime_stats: Dict[str, Tuple[int, int, float]] = {}
        queued = 0
        pool_inflight = 0
        now_ts = utc_now().timestamp()
        for task_id in tuple(self._active_pool_task_ids):
            task = self._pool_tasks.get(task_id)
            if task is None:
                self._active_pool_task_ids.discard(task_id)
                continue
            status = int(task.status or 0)
            if status == int(pb2.TASK_STATUS_RUNNING):
                pool_inflight += 1
                pool_id = str(task.client_id or "").strip()
                if pool_id:
                    inflight_by_pool[pool_id] = inflight_by_pool.get(pool_id, 0) + 1
            elif status == int(pb2.TASK_STATUS_QUEUED):
                queued += 1
            if status not in (int(pb2.TASK_STATUS_QUEUED), int(pb2.TASK_STATUS_RUNNING)):
                continue
            runtime_key = str(task.runtime_key or task.client_id or task.code_version).strip() or str(task.code_version or "")
            running, queued_count, last_used = runtime_stats.get(runtime_key, (0, 0, 0.0))
            if status == int(pb2.TASK_STATUS_RUNNING):
                running += 1
                last_used = max(last_used, (task.last_heartbeat_at or task.started_at or utc_now()).timestamp())
            else:
                queued_count += 1
                last_used = max(last_used, now_ts)
            runtime_stats[runtime_key] = (running, queued_count, last_used)
        return {
            "inflight_by_pool": inflight_by_pool,
            "runtime_stats": runtime_stats,
            "queued": queued,
            "pool_inflight": pool_inflight,
        }

    def _prune_inactive_resource_history_locked(self) -> None:
        try:
            limit = max(
                0,
                int(
                    str(
                        os.getenv(
                            "PYCLOUD_NODE_INACTIVE_RESOURCE_HISTORY_LIMIT",
                            DEFAULT_INACTIVE_RESOURCE_HISTORY_LIMIT,
                        )
                    )
                ),
            )
        except (TypeError, ValueError):
            limit = DEFAULT_INACTIVE_RESOURCE_HISTORY_LIMIT

        stopped_services = [
            service_id
            for service_id, session in self._services.items()
            if session.status == pb2.SERVICE_STATUS_STOPPED
        ]
        stopped_pools = [
            pool_id
            for pool_id, pool in self._task_pools.items()
            if not pool.is_running()
        ]
        for service_id in stopped_services[: max(0, len(stopped_services) - limit)]:
            self._services.pop(service_id, None)
        for pool_id in stopped_pools[: max(0, len(stopped_pools) - limit)]:
            self._task_pools.pop(pool_id, None)
            self._pool_result_hook.clear_client(str(pool_id or ""))
            stale_task_ids = [
                task_id
                for task_id, task in self._pool_tasks.items()
                if str(task.client_id or "").strip() == str(pool_id or "").strip()
            ]
            for task_id in stale_task_ids:
                self._pool_tasks.pop(task_id, None)
                self._active_pool_task_ids.discard(task_id)

    def _collect_registrar_timing_metadata_locked(self) -> Dict[str, str]:
        service_timing_payload: Dict[str, object] = {}
        for session in self._services.values():
            if not session.timing_metrics:
                continue
            service_timing_payload[session.service_id] = {
                "service_name": session.service_name,
                **dict(session.timing_metrics),
            }
        pool_timing_payload: Dict[str, object] = {}
        for pool in self._task_pools.values():
            if not pool.timing_metrics:
                continue
            pool_timing_payload[pool.pool_id] = {
                "pool_name": pool.pool_name,
                "task_method": pool.task_method,
                **dict(pool.timing_metrics),
            }
        out: Dict[str, str] = {}
        if service_timing_payload:
            out["service_timing_metrics"] = json.dumps(
                service_timing_payload,
                ensure_ascii=False,
                separators=(",", ":"),
            )
        if pool_timing_payload:
            out["task_pool_timing_metrics"] = json.dumps(
                pool_timing_payload,
                ensure_ascii=False,
                separators=(",", ":"),
            )
        return out

    def registrar_snapshot(
        self,
        *,
        include_stopped: bool = True,
        runtime_limit: int = 10,
        include_inventory: bool = True,
    ) -> Dict[str, object]:
        with self._lock:
            self._prune_inactive_resource_history_locked()
            task_stats = self._collect_registrar_task_stats_locked()
            inflight_by_pool = dict(task_stats["inflight_by_pool"])
            runtime_stats = dict(task_stats["runtime_stats"])
            queued = int(task_stats["queued"] or 0)
            pool_inflight = int(task_stats["pool_inflight"] or 0)
            service_rows = []
            task_pool_rows = []
            if include_inventory:
                service_rows = [
                    (session, self._service_inflight_locked(session))
                    for session in self._services.values()
                    if include_stopped or session.status != pb2.SERVICE_STATUS_STOPPED
                ]
                task_pool_rows = [
                    (pool, inflight_by_pool.get(pool.pool_id, self._task_pool_inflight_locked(pool)))
                    for pool in self._task_pools.values()
                    if pool.is_running() or bool(pool.timing_metrics) or str(pool.stop_reason or "").strip()
                ]
            service_inflight = sum(
                self._service_inflight_locked(session)
                for session in self._services.values()
                if session.is_running()
            )
            active_service_workers = sum(
                session.resource_snapshot().worker_count
                for session in self._services.values()
                if session.is_running()
            )
            active_task_pool_workers = sum(
                pool.resource_snapshot().worker_count
                for pool in self._task_pools.values()
                if pool.is_running()
            )
            metrics = {
                "queued": queued,
                "inflight": service_inflight + pool_inflight,
                "running": service_inflight + pool_inflight,
                "credit": max(0, self.queue_capacity - (queued + service_inflight + pool_inflight)),
                "queue_capacity": self.queue_capacity,
                "worker_capacity": self.worker_capacity,
                "uptime_sec": int((utc_now() - self.started_at).total_seconds()),
            }
            runtime_rows = []
            if include_inventory:
                runtime_rows = [
                    (running, queued_count, last_used, runtime_key)
                    for runtime_key, (running, queued_count, last_used) in runtime_stats.items()
                ]
                runtime_rows.sort(key=lambda item: (-item[0], -item[1], -item[2], item[3]))
            service_timing_metadata = self._collect_registrar_timing_metadata_locked() if include_inventory else {}
            service_worker_used = active_service_workers + max(0, int(self._service_worker_reserved))
            task_pool_worker_used = active_task_pool_workers + max(0, int(self._task_pool_worker_reserved))
        return {
            "metrics": metrics,
            "service_reports": [
                _build_service_report_payload(session, in_flight=in_flight)
                for session, in_flight in service_rows
            ] if include_inventory else [],
            "task_pool_reports": [
                _build_task_pool_info(pool, in_flight=in_flight)
                for pool, in_flight in task_pool_rows
            ] if include_inventory else [],
            "active_runtimes": [
                runtime_key
                for _running, _queued, _last_used, runtime_key in runtime_rows[: max(1, int(runtime_limit))]
            ] if include_inventory else [],
            "service_worker_capacity": self.service_worker_capacity,
            "service_worker_used": service_worker_used,
            "task_pool_worker_capacity": self.task_pool_worker_capacity,
            "task_pool_worker_used": task_pool_worker_used,
            "service_timing_metadata": service_timing_metadata if include_inventory else {},
            "inventory_included": bool(include_inventory),
            "accept_service_deploy": self.can_accept_service_deploy,
            "deploy_health_reason": self.deploy_health_reason,
        }

    @property
    def python_version(self) -> str:
        """获取节点的 Python 版本。

        Returns:
            str: Python 版本，如 "py3.11", "py3.10"
        """
        return self._python_version

    def _drain_executor_events(self) -> None:
        drain_started_at = time.perf_counter()
        self._ensure_executor_host_alive()
        with self._cv:
            executor_host = self._executor_host
        if executor_host is None:
            return
        events = executor_host.drain_events()
        if len(events) > EXECUTOR_EVENT_DRAIN_BATCH_SIZE:
            logger.warning(
                "executor event drain batch large node_id=%s node_instance_id=%s event_count=%s batch_size=%s",
                self.node_id,
                self.node_instance_id,
                len(events),
                EXECUTOR_EVENT_DRAIN_BATCH_SIZE,
            )
        total_lock_sec = 0.0
        total_timing_log_sec = 0.0
        slow_event_count = 0
        for item in events:
            timing_event = None
            result_snapshot = None
            event_lock_started_at = time.perf_counter()
            with self._cv:
                kind = str(item.get("kind", "") or "")
                if kind == "executor_host_crash":
                    self._set_deploy_health_block_locked(
                        f"{str(item.get('error_type', '') or '')} {str(item.get('error', '') or '')}".strip(),
                        source="executor host crashed",
                    )
                    logger.error(
                        "[NodeControl] executor host crashed node_id=%s node_instance_id=%s error_type=%s error=%s traceback=%s",
                        self.node_id,
                        self.node_instance_id,
                        str(item.get("error_type", "") or ""),
                        str(item.get("error", "") or ""),
                        str(item.get("traceback", "") or ""),
                    )
                    continue
                if kind == "executor_worker_pids":
                    scope = str(item.get("scope", "") or "")
                    resource_id = str(item.get("key", "") or "")
                    worker_pids = tuple(sorted(int(pid) for pid in item.get("worker_pids", ()) if int(pid) > 0))
                    if scope == "service":
                        resource = self._services.get(resource_id)
                    elif scope == "pool":
                        resource = self._task_pools.get(resource_id)
                    else:
                        resource = None
                    if resource is not None:
                        resource.worker_pids = worker_pids
                        resource.alive_workers = len(worker_pids)
                    continue
                if kind == "pool_executor_rebuilt":
                    pool_id = str(item.get("pool_id", "") or "")
                    pool = self._task_pools.get(pool_id)
                    if pool is not None:
                        pool.executor_generation = max(1, int(pool.executor_generation or 0)) + 1
                        self._increment_task_pool_metric_locked(
                            pool,
                            key="executor_rebuild_count",
                            delta=max(1, int(item.get("recoveries", 1) or 1)),
                        )
                    continue
                if kind == "service_executor_rebuilt":
                    service_id = str(item.get("service_id", "") or "")
                    session = self._services.get(service_id)
                    if session is not None:
                        session.executor_generation = max(1, int(session.executor_generation or 0)) + 1
                    continue
                if str(item.get("kind", "") or "") == "pool_task_done":
                    pool_id = str(item.get("pool_id", "") or "")
                    task_id = str(item.get("task_id", "") or "")
                    attempt = int(item.get("attempt", 0) or 0)
                    status_text = str(item.get("status_text", "FAILED_INFRA") or "FAILED_INFRA")
                    result = item.get("result")
                    err_type = str(item.get("err_type", "") or "")
                    err_message = str(item.get("err_message", "") or "")
                    subprocess_timings = dict(item.get("timings") or {})
                    ok, normalized_error_type, normalized_error_message = normalize_invoke_error(
                        status_text,
                        error_type=err_type,
                        error_message=err_message,
                        user_fallback="user function failed",
                        infra_fallback="infra failure",
                    )
                    now = utc_now()
                    task = self._pool_tasks.get(task_id)
                    if task is None or task.attempt != attempt:
                        continue
                    if self._pool_task_is_terminal_status(int(task.status or 0)):
                        continue
                    pool = self._task_pools.get(pool_id)
                    if pool is None or str(task.client_id or "").strip() != pool_id:
                        continue
                    queued_result = None
                    task.finished_at = now
                    task.last_heartbeat_at = now
                    total_ms = max(
                        0.0,
                        (now - (task.started_at or now)).total_seconds() * 1000.0,
                    )
                    build_execute_spec_ms = float(getattr(task, "dispatch_build_execute_spec_ms", 0.0) or 0.0)
                    executor_ms = max(0.0, total_ms - build_execute_spec_ms)
                    if status_text == "FAILED_USER":
                        task.status = pb2.TASK_STATUS_FAILED_USER
                        task.result = None
                        task.error_type = normalized_error_type
                        task.error_message = normalized_error_message
                    elif status_text in {"FAILED_INFRA", DEPENDENCY_FAILURE_STATUS}:
                        task.status = pb2.TASK_STATUS_FAILED_INFRA
                        task.result = None
                        task.error_type = normalized_error_type
                        task.error_message = normalized_error_message
                    else:
                        task.status = pb2.TASK_STATUS_SUCCEEDED
                        if isinstance(result, StoredResultArtifact):
                            data_store = self.data_store
                            data_store.register_stored_result(result)
                            task.result = data_store.result_ref_from_stored_artifact(result)
                        else:
                            task.result = {} if result is None else result
                        task.error_type = ""
                        task.error_message = ""
                    self._active_pool_task_ids.discard(task_id)
                    result_snapshot = replace(task)
                    pool.returned_count += 1
                    timing_event = self._record_task_pool_timing_locked(
                        pool,
                        method=pool.task_method,
                        ok=ok,
                        setup_ms=0.0,
                        build_execute_spec_ms=build_execute_spec_ms,
                        executor_ms=executor_ms,
                        finalize_ms=0.0,
                        total_ms=total_ms,
                        subprocess_timings=subprocess_timings,
                        error_type=task.error_type,
                        error_message=task.error_message,
                    )
                    result_hook = self._pool_result_hook
                    self._cv.notify_all()
                    if status_text == DEPENDENCY_FAILURE_STATUS:
                        self._mark_task_pool_dependency_failure_locked(pool, reason=normalized_error_message)
            event_lock_sec = time.perf_counter() - event_lock_started_at
            if result_snapshot is not None:
                try:
                    queued_result = result_snapshot.as_result()
                except Exception as exc:
                    result_snapshot.result = None
                    result_snapshot.status = pb2.TASK_STATUS_FAILED_INFRA
                    result_snapshot.error_type = "SerializationError"
                    result_snapshot.error_message = str(exc)
                    queued_result = result_snapshot.as_result()
                with self._cv:
                    current = self._pool_tasks.get(result_snapshot.task_id)
                    if current is task and current.attempt == result_snapshot.attempt:
                        current.status = result_snapshot.status
                        current.error_type = result_snapshot.error_type
                        current.error_message = result_snapshot.error_message
                        result_hook.push(pool_id, queued_result)
            total_lock_sec += event_lock_sec
            if event_lock_sec >= HEARTBEAT_LOCK_WAIT_LOG_SEC:
                slow_event_count += 1
                logger.warning(
                    "executor event handling slow node_id=%s node_instance_id=%s kind=%s lock_sec=%.3f",
                    self.node_id,
                    self.node_instance_id,
                    str(item.get("kind", "") or ""),
                    event_lock_sec,
                )
            if timing_event is not None:
                sample, timing_pool_id, timing_pool_name = timing_event
                timing_payload = build_execution_timing_event(
                    event="task_pool_timing",
                    id_key="pool_id",
                    id_value=timing_pool_id,
                    name_key="pool_name",
                    name_value=timing_pool_name,
                    sample=sample,
                    include_http_status=False,
                    include_queue_wait=True,
                )
                timing_log_started_at = time.perf_counter()
                service_timing_logger.info(json.dumps(timing_payload, ensure_ascii=False))
                timing_log_sec = time.perf_counter() - timing_log_started_at
                total_timing_log_sec += timing_log_sec
                if timing_log_sec >= HEARTBEAT_LOCK_WAIT_LOG_SEC:
                    logger.warning(
                        "task pool timing log slow node_id=%s node_instance_id=%s pool_id=%s log_sec=%.3f",
                        self.node_id,
                        self.node_instance_id,
                        str(timing_payload.get("pool_id", "") or ""),
                        timing_log_sec,
                    )
        total_sec = time.perf_counter() - drain_started_at
        if events and (total_sec >= HEARTBEAT_TOTAL_LOG_SEC or total_lock_sec >= HEARTBEAT_LOCK_WAIT_LOG_SEC):
            logger.warning(
                "executor event drain slow node_id=%s node_instance_id=%s event_count=%s total_sec=%.3f lock_sec=%.3f timing_log_sec=%.3f slow_events=%s",
                self.node_id,
                self.node_instance_id,
                len(events),
                total_sec,
                total_lock_sec,
                total_timing_log_sec,
                slow_event_count,
            )

    def _dispatch_loop(self) -> None:
        consecutive_failures = 0
        last_failure_log_at = 0.0
        while not self._stop_event.is_set():
            try:
                self._drain_executor_events()
                rebuilt = self._ensure_executor_host_alive()
                if rebuilt:
                    self._drain_executor_events()
                consecutive_failures = 0
            except Exception:
                consecutive_failures += 1
                now = time.monotonic()
                if consecutive_failures == 1 or now - last_failure_log_at >= 5.0:
                    last_failure_log_at = now
                    logger.exception(
                        "nodecontrol dispatcher iteration failed node_id=%s node_instance_id=%s "
                        "consecutive_failures=%s",
                        self.node_id,
                        self.node_instance_id,
                        consecutive_failures,
                    )
            self._stop_event.wait(self.executor_poll_interval_sec)

    def _monitor_loop(self) -> None:
        while not self._stop_event.wait(self.monitor_interval_sec):
            self._handle_service_timeouts()

    def _fetch_resource_liveness(self) -> Tuple[Optional[Dict[Tuple[str, str], int]], Optional[str]]:
        if not RESOURCE_LIVENESS_ENABLED:
            return None, None
        with self._lock:
            executor_host = self._executor_host
            now_monotonic = time.monotonic()
            if now_monotonic - float(self._last_resource_liveness_refresh_at or 0.0) < RESOURCE_LIVENESS_REFRESH_INTERVAL_SEC:
                return None, None
            self._last_resource_liveness_refresh_at = now_monotonic
        if executor_host is None:
            return None, None
        try:
            if hasattr(executor_host, "resource_worker_liveness"):
                liveness = executor_host.resource_worker_liveness()
            else:
                liveness = {
                    ("service", str(service_id)): int(alive)
                    for service_id, alive in executor_host.service_worker_liveness().items()
                }
        except Exception as exc:
            logger.warning(
                "[NodeControl] resource worker liveness refresh failed node_id=%s node_instance_id=%s err=%r",
                self.node_id,
                self.node_instance_id,
                exc,
            )
            return None, repr(exc)
        return liveness, None

    def _apply_resource_liveness_locked(self, liveness: Dict[Tuple[str, str], int]) -> None:
        seen: set[Tuple[str, str]] = set()
        for (kind, resource_id), alive_count in liveness.items():
            resource_kind = str(kind or "")
            if resource_kind == "service":
                service_id = str(resource_id or "")
                seen.add(("service", service_id))
                session = self._services.get(str(service_id or ""))
                if session is None or session.status == pb2.SERVICE_STATUS_STOPPED:
                    continue
                session.alive_workers = max(0, int(alive_count or 0))
                continue
            if resource_kind not in {"task_pool", "taskpool", "pool"}:
                continue
            pool_id = str(resource_id or "")
            seen.add(("task_pool", pool_id))
            pool = self._task_pools.get(pool_id)
            if pool is None or not pool.is_running():
                continue
            pool.alive_workers = max(0, int(alive_count or 0))
        now_monotonic = time.monotonic()
        for service_id, session in self._services.items():
            if ("service", str(service_id or "")) in seen:
                continue
            if (
                session.status == pb2.SERVICE_STATUS_RUNNING
                and bool(getattr(session, "executor_ready", False))
                and int(getattr(session, "worker_count", 0) or 0) > 0
            ):
                previous_alive = int(getattr(session, "alive_workers", 0) or 0)
                session.alive_workers = 0
                last_report_at = float(getattr(session, "last_liveness_missing_report_at", 0.0) or 0.0)
                if now_monotonic - last_report_at >= 60.0:
                    session.last_liveness_missing_report_at = now_monotonic
                    logger.warning(
                        "[NodeControl] resource worker liveness missing "
                        "node_id=%s node_instance_id=%s resource_kind=service resource_id=%s worker_count=%s "
                        "previous_alive_workers=%s alive_workers=0 handling=owner_disconnect_signal",
                        self.node_id,
                        self.node_instance_id,
                        service_id,
                        int(getattr(session, "worker_count", 0) or 0),
                        previous_alive,
                    )
        for pool_id, pool in self._task_pools.items():
            if ("task_pool", str(pool_id or "")) in seen:
                continue
            if (
                pool.is_running()
                and bool(getattr(pool, "executor_ready", False))
                and int(getattr(pool, "worker_count", 0) or 0) > 0
            ):
                previous_alive = int(getattr(pool, "alive_workers", 0) or 0)
                pool.alive_workers = 0
                last_report_at = float(getattr(pool, "last_liveness_missing_report_at", 0.0) or 0.0)
                if now_monotonic - last_report_at >= 60.0:
                    pool.last_liveness_missing_report_at = now_monotonic
                    logger.warning(
                        "[NodeControl] resource worker liveness missing "
                        "node_id=%s node_instance_id=%s resource_kind=task_pool resource_id=%s worker_count=%s "
                        "previous_alive_workers=%s alive_workers=0 handling=owner_disconnect_signal",
                        self.node_id,
                        self.node_instance_id,
                        pool_id,
                        int(getattr(pool, "worker_count", 0) or 0),
                        previous_alive,
                    )

    def _handle_service_resource_health_locked(self, session: ServiceSession, *, now: datetime) -> None:
        if _is_resource_create_in_progress(session):
            if now > session.lease_expire_at:
                _refresh_resource_lease(session, now=now)
            return
        if session.status != pb2.SERVICE_STATUS_RUNNING:
            return

        # Worker liveness is telemetry for the owner. NodeControl stops owner-managed
        # resources only when the owner heartbeat lease expires; the owner applies the
        # zero-alive 100s disconnect/blacklist/compensation policy.
        if not bool(getattr(session, "node_managed", False)) and now > session.lease_expire_at:
            self._stop_service_locked(session, reason=_resource_stop_reason("owner heartbeat timeout"))
            return

        if int(session.alive_workers or 0) > 0:
            session.degraded = False

    def _handle_task_pool_resource_health_locked(self, pool: TaskPoolState, *, now: datetime) -> None:
        if _is_resource_create_in_progress(pool):
            if now > pool.lease_expire_at:
                _refresh_resource_lease(pool, now=now)
            return
        if not pool.is_running():
            return

        # Same boundary as Service: zero worker liveness is reported upward; local
        # cleanup is driven by the owner heartbeat lease, not by telemetry alone.
        if now > pool.lease_expire_at:
            self._stop_task_pool_resource_locked(
                pool,
                reason=_resource_stop_reason("owner heartbeat timeout"),
                async_stop=True,
            )
            return

        if int(pool.alive_workers or 0) > 0 and hasattr(pool, "degraded"):
            pool.degraded = False

    def _handle_service_timeouts(self) -> None:
        started_at = time.perf_counter()
        now = utc_now()
        liveness_started_at = time.perf_counter()
        liveness, liveness_error = self._fetch_resource_liveness()
        executor_rpc_sec = time.perf_counter() - liveness_started_at
        lock_wait_started_at = time.perf_counter()
        with self._lock:
            lock_wait_sec = time.perf_counter() - lock_wait_started_at
            lock_held_started_at = time.perf_counter()
            if liveness_error:
                pass
            elif liveness is not None:
                self._apply_resource_liveness_locked(liveness)
            for session in self._services.values():
                self._handle_service_resource_health_locked(session, now=now)
            for pool in self._task_pools.values():
                self._handle_task_pool_resource_health_locked(pool, now=now)
            lock_held_sec = time.perf_counter() - lock_held_started_at
        self._log_nodecontrol_slow_path(
            operation="handle_service_timeouts",
            started_at=started_at,
            lock_wait_sec=lock_wait_sec,
            lock_held_sec=lock_held_sec,
            executor_rpc_sec=executor_rpc_sec,
        )

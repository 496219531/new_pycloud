"""Tests for the V1 service-facing API surface."""

import asyncio
import contextlib
from concurrent.futures import ThreadPoolExecutor
import importlib
import io
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, AsyncMock, patch

import pytest

from pycloud_parallel.controlplane.artifact import Artifact
from pycloud_parallel.controlplane.infocenter_client import InfoCenterNode
from pycloud_parallel.execution.service_session import Service
from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2


ROOT = Path(__file__).resolve().parents[1]


def _wait_until(predicate, *, timeout_sec: float = 2.0, interval_sec: float = 0.01) -> bool:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval_sec)
    return bool(predicate())


def _build_service_entry_module(tmp_path, monkeypatch):
    package_name = "demo_service_pkg_entry"
    sys.modules.pop(package_name, None)
    sys.modules.pop(f"{package_name}.worker", None)
    sys.modules.pop(f"{package_name}.helper", None)
    package_dir = tmp_path / package_name
    package_dir.mkdir()
    (package_dir / "__init__.py").write_text("", encoding="utf-8")
    (package_dir / "helper.py").write_text(
        "def normalize(value):\n"
        "    return int(value)\n",
        encoding="utf-8",
    )
    (package_dir / "ignored.csv").write_text("value\n1\n", encoding="utf-8")
    (package_dir / "worker.py").write_text(
        "from .helper import normalize\n\n"
        "def run(value=0, **_kwargs):\n"
        "    return {'value': normalize(value)}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    return importlib.import_module(f"{package_name}.worker")


def _build_service_entry_module_with_resource(tmp_path, monkeypatch):
    worker_module = _build_service_entry_module(tmp_path, monkeypatch)
    package_dir = tmp_path / worker_module.__package__
    (package_dir / "data.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    return worker_module


def _fake_service_heartbeat_response(service_id: str = "") -> SimpleNamespace:
    return SimpleNamespace(
        ok=True,
        accepted=True,
        status=pb2.SERVICE_STATUS_RUNNING,
        next_heartbeat_in_sec=15,
        service_id=service_id,
    )


def test_service_route_summary_reports_fixed_routes():
    node = InfoCenterNode(
        node_instance_id="node-inst-1",
        node_id="node-1",
        control_addr="10.0.0.1:50061",
        healthy=True,
        capacity=4,
        queue_capacity=32,
        queued=0,
        inflight=0,
        credit=32,
    )
    session = SimpleNamespace(
        service_id="svc-1",
        http_base_url="http://10.0.0.1:18081/svc/svc-1",
    )
    group = Service(
        owner_client_id="owner-1",
        service_name="calc",
        sessions={"node-inst-1": session},
        nodes={"node-inst-1": node},
    )

    assert group.routes() == [
        {
            "node_instance_id": "node-inst-1",
            "node_id": "node-1",
            "control_addr": "10.0.0.1:50061",
            "service_name": "calc",
            "service_id": "svc-1",
            "http_base_url": "http://10.0.0.1:18081/svc/svc-1",
        }
    ]


def test_service_runtime_boundary_does_not_use_taskpool_protocol_surface() -> None:
    text = (ROOT / "src/pycloud_parallel/execution/service_session.py").read_text(encoding="utf-8")
    assert "/taskpools/" not in text
    assert "submit_pool_tasks" not in text
    assert "pull_pool_results" not in text


def test_service_runtime_boundary_keeps_service_discovery_and_namespace() -> None:
    text = (ROOT / "src/pycloud_parallel/execution/service_session.py").read_text(encoding="utf-8")
    assert "service_name" in text
    assert "list_service_routes" in text


def test_service_try_compensate_replicas_adds_newly_available_node(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    node_1 = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-1",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    node_2 = SimpleNamespace(
        node_id="node-2",
        node_instance_id="node-inst-2",
        control_addr="127.0.0.1:50062",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    created = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node_1, node_2]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            created.append((self.target, dict(kwargs)))
            return SimpleNamespace(
                service_id=f"svc-{self.target.rsplit(':', 1)[-1]}",
                service_token="token",
                http_base_url=f"http://{self.target}/svc/demo",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=lambda **_kwargs: SimpleNamespace(ok=True, accepted=True),
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={
            "node-inst-1": SimpleNamespace(
                service_id="svc-existing",
                service_token="token",
                http_base_url="http://127.0.0.1:50061/svc/demo",
                heartbeat_timeout_sec=30,
                worker_count=1,
            )
        },
        nodes={"node-inst-1": node_1},
    )
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 2,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    added = group.try_compensate_replicas()

    assert added == 1
    assert set(group.sessions) == {"node-inst-1", "node-inst-2"}
    assert created[0][0] == "127.0.0.1:50062"
    assert created[0][1]["service_name"] == "svc-demo"


def test_service_compensation_skips_when_no_new_node_is_available(monkeypatch):
    node_1 = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-1",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    node_2 = SimpleNamespace(
        node_id="node-2",
        node_instance_id="node-inst-2",
        control_addr="127.0.0.1:50062",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    created = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node_1, node_2]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            del timeout_sec
            self.target = target

        def create_service_from_bytes(self, **kwargs):
            created.append((self.target, dict(kwargs)))
            raise AssertionError("compensation should not create on active nodes")

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={
            "node-inst-1": SimpleNamespace(service_id="svc-1", service_token="token", heartbeat_timeout_sec=30, worker_count=1),
            "node-inst-2": SimpleNamespace(service_id="svc-2", service_token="token", heartbeat_timeout_sec=30, worker_count=1),
        },
        nodes={"node-inst-1": node_1, "node-inst-2": node_2},
    )
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 3,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    assert group.try_compensate_replicas() == 0
    assert created == []


def test_service_compensation_attaches_each_replica_before_next_create_finishes(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    node_1 = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-1",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    node_2 = SimpleNamespace(
        node_id="node-2",
        node_instance_id="node-inst-2",
        control_addr="127.0.0.1:50062",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    created = []
    heartbeats = []
    second_create_started = threading.Event()
    release_second_create = threading.Event()

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node_1, node_2]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            created.append((self.target, dict(kwargs)))
            node_instance_id = str(kwargs["expected_node_instance_id"])
            if node_instance_id == "node-inst-2":
                second_create_started.set()
                assert release_second_create.wait(2.0)

            def _heartbeat(**_kwargs):
                heartbeats.append(node_instance_id)
                return SimpleNamespace(ok=True, accepted=True)

            return SimpleNamespace(
                service_id=f"svc-{node_instance_id}",
                service_token="token",
                http_base_url=f"http://{self.target}/svc/{node_instance_id}",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=_heartbeat,
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(owner_client_id="owner-1", service_name="svc-demo", sessions={}, nodes={})
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 2,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    result = {}
    worker = threading.Thread(target=lambda: result.setdefault("added", group.try_compensate_replicas()), daemon=True)
    worker.start()
    try:
        assert second_create_started.wait(1.0)
        assert "node-inst-1" in group.sessions
        assert "node-inst-1" in group._active_replica_snapshot()  # noqa: SLF001
        assert heartbeats == ["node-inst-1"]
    finally:
        release_second_create.set()
        worker.join(2.0)
    assert not worker.is_alive()
    assert result["added"] == 2
    assert set(group.sessions) == {"node-inst-1", "node-inst-2"}
    assert heartbeats == ["node-inst-1", "node-inst-2"]
    assert [item[0] for item in created] == ["127.0.0.1:50061", "127.0.0.1:50062"]


def test_service_compensation_starts_create_requests_in_parallel(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    node_1 = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-1",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    node_2 = SimpleNamespace(
        node_id="node-2",
        node_instance_id="node-inst-2",
        control_addr="127.0.0.1:50062",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    create_started = []
    first_release = threading.Event()
    both_started = threading.Event()

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node_1, node_2]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            node_instance_id = str(kwargs["expected_node_instance_id"])
            create_started.append(node_instance_id)
            if len(set(create_started)) == 2:
                both_started.set()
            if node_instance_id == "node-inst-1":
                assert first_release.wait(2.0)
            return SimpleNamespace(
                service_id=f"svc-{node_instance_id}",
                service_token="token",
                http_base_url=f"http://{self.target}/svc/{node_instance_id}",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_STARTING,
                readiness="initializing",
                heartbeat=lambda **_kwargs: SimpleNamespace(ok=True, accepted=True),
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(owner_client_id="owner-1", service_name="svc-demo", sessions={}, nodes={})
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 2,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    result = {}
    worker = threading.Thread(target=lambda: result.setdefault("added", group.try_compensate_replicas()), daemon=True)
    worker.start()
    try:
        assert both_started.wait(1.0)
    finally:
        first_release.set()
        worker.join(2.0)
    assert not worker.is_alive()
    assert result["added"] == 2
    assert set(create_started) == {"node-inst-1", "node-inst-2"}


def test_service_zero_alive_disconnects_owner_replica_and_compensates(monkeypatch) -> None:
    replica = SimpleNamespace(
        kind="service",
        service_id="svc-zero",
        service_name="svc-zero",
        worker_count=1,
        alive_workers=0,
        heartbeat_timeout_sec=30,
        status=pb2.SERVICE_STATUS_RUNNING,
        readiness="ready",
    )
    group = Service(owner_client_id="owner-1", service_name="svc-zero", sessions={"node-1": replica}, nodes={})
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "node_count": 1,
            "infocenter_target": "127.0.0.1:1",
        }
    )
    submitted = []
    group._submit_compensation_attempt = lambda **kwargs: submitted.append(kwargs) or True  # type: ignore[method-assign]  # noqa: SLF001

    now = [1000.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    try:
        group._mark_replica_heartbeat_success("node-1", replica)  # noqa: SLF001
        assert group._active_replica_snapshot() == {"node-1"}  # noqa: SLF001
        now[0] += 101.0
        group._mark_replica_heartbeat_success("node-1", replica)  # noqa: SLF001
        assert group._active_replica_snapshot() == set()  # noqa: SLF001
        assert "node-1" in group._terminal_replica_ids  # noqa: SLF001
        assert "alive_workers=0" in group.failures["node-1"]
        group._after_keepalive_tick()  # noqa: SLF001
        assert submitted
    finally:
        group._stop_keepalive()  # noqa: SLF001


def test_service_repeated_zero_alive_disconnect_blacklists_node_instance(monkeypatch) -> None:
    replica = SimpleNamespace(
        kind="service",
        service_id="svc-zero",
        service_name="svc-zero",
        worker_count=1,
        alive_workers=0,
        heartbeat_timeout_sec=30,
        status=pb2.SERVICE_STATUS_RUNNING,
        readiness="ready",
    )
    group = Service(owner_client_id="owner-1", service_name="svc-zero", sessions={"node-1": replica}, nodes={})
    now = [1000.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])

    try:
        group._mark_replica_heartbeat_success("node-1", replica)  # noqa: SLF001
        now[0] += 101.0
        group._mark_replica_heartbeat_success("node-1", replica)  # noqa: SLF001
        assert "node-1" not in group._create_failure_node_blacklist  # noqa: SLF001

        group._discard_terminal_replica("node-1")  # noqa: SLF001
        group._add_active_replica("node-1")  # noqa: SLF001
        group._zero_alive_started_at.pop("node-1", None)  # noqa: SLF001
        now[0] += 10.0
        group._mark_replica_heartbeat_success("node-1", replica)  # noqa: SLF001
        now[0] += 101.0
        group._mark_replica_heartbeat_success("node-1", replica)  # noqa: SLF001

        assert "node-1" in group._create_failure_node_blacklist  # noqa: SLF001
        assert "repeat zero-alive disconnect" in group._create_failure_node_blacklist["node-1"]  # noqa: SLF001
    finally:
        group._stop_keepalive()  # noqa: SLF001


def test_service_repeated_owner_node_disconnect_blacklists_node_instance(monkeypatch) -> None:
    replica = SimpleNamespace(
        kind="service",
        service_id="svc-disconnect",
        service_name="svc-disconnect",
        worker_count=1,
        alive_workers=1,
        heartbeat_timeout_sec=30,
        heartbeat_failure_threshold=1,
        status=pb2.SERVICE_STATUS_RUNNING,
        readiness="ready",
    )
    group = Service(owner_client_id="owner-1", service_name="svc-disconnect", sessions={"node-1": replica}, nodes={})
    now = [1000.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])

    try:
        group._record_heartbeat_failure("node-1", replica, TimeoutError("cannot connect"))  # noqa: SLF001
        assert "node-1" not in group._create_failure_node_blacklist  # noqa: SLF001
        assert "node-1" in group._retry_probe_replica_snapshot()  # noqa: SLF001

        group._discard_retry_probe_replica("node-1")  # noqa: SLF001
        group._discard_terminal_replica("node-1")  # noqa: SLF001
        group._add_active_replica("node-1")  # noqa: SLF001
        now[0] += 1800.0
        group._record_heartbeat_failure("node-1", replica, TimeoutError("cannot connect again"))  # noqa: SLF001

        assert "node-1" in group._create_failure_node_blacklist  # noqa: SLF001
        assert "repeat owner-node disconnect" in group._create_failure_node_blacklist["node-1"]  # noqa: SLF001
        assert "node-1" not in group._active_replica_snapshot()  # noqa: SLF001
        assert "node-1" in group._terminal_replica_ids  # noqa: SLF001
    finally:
        group._stop_keepalive()  # noqa: SLF001


def test_service_compensation_initial_heartbeat_runs_outside_route_lock(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    node = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-1",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    group = Service(owner_client_id="owner-1", service_name="svc-demo", sessions={}, nodes={})
    heartbeat_called = threading.Event()

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            node_instance_id = str(kwargs["expected_node_instance_id"])

            def _heartbeat(**_kwargs):
                assert not group._route_lock.locked()  # noqa: SLF001
                heartbeat_called.set()
                return SimpleNamespace(ok=True, accepted=True)

            return SimpleNamespace(
                service_id=f"svc-{node_instance_id}",
                service_token="token",
                http_base_url=f"http://{self.target}/svc/{node_instance_id}",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=_heartbeat,
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 1,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    assert group.try_compensate_replicas() == 1
    assert heartbeat_called.is_set()
    assert "node-inst-1" in group.sessions
    assert "node-inst-1" in group._active_replica_snapshot()  # noqa: SLF001


def test_service_compensation_submits_async_globals_without_blocking(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    node = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-1",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    async_updates = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target

        def create_service_from_bytes(self, **kwargs):
            return SimpleNamespace(
                service_id="svc-new",
                service_token="token",
                http_base_url=f"http://{self.target}/svc/new",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=lambda **_kwargs: SimpleNamespace(ok=True, accepted=True),
            )

        def close(self):
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(owner_client_id="owner-1", service_name="svc-demo", sessions={}, nodes={})
    group._last_managed_globals = {"value": 1}  # noqa: SLF001
    monkeypatch.setattr(group, "update_globals", lambda _values: (_ for _ in ()).throw(AssertionError("must be async")))
    monkeypatch.setattr(
        group,
        "_submit_async_update_globals",
        lambda values, *, reason="": async_updates.append((dict(values), reason)) or True,
    )
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 1,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    assert group.try_compensate_replicas() == 1
    assert async_updates == [({"value": 1}, "compensation")]
    assert "node-inst-1" in group.sessions


def test_service_async_update_globals_keeps_latest_pending(monkeypatch):
    group = Service(owner_client_id="owner-1", service_name="svc-demo", sessions={}, nodes={})
    started = threading.Event()
    release = threading.Event()
    calls = []

    def _update(values):
        calls.append(dict(values))
        if values.get("value") == 1:
            started.set()
            release.wait(timeout=5.0)
        return "digest"

    monkeypatch.setattr(group, "update_globals", _update)
    try:
        assert group._submit_async_update_globals({"value": 1}, reason="first") is True  # noqa: SLF001
        assert started.wait(timeout=2.0)
        assert group._submit_async_update_globals({"value": 2}, reason="middle") is True  # noqa: SLF001
        assert group._submit_async_update_globals({"value": 3}, reason="latest") is True  # noqa: SLF001
        release.set()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and len(calls) < 2:
            time.sleep(0.01)
        assert calls == [{"value": 1}, {"value": 3}]
    finally:
        release.set()
        group.close(end_services=False)


def test_service_call_balanced_skips_initializing_replica():
    ready = SimpleNamespace(
        readiness="ready",
        worker_count=1,
        get_status=lambda: SimpleNamespace(status=pb2.SERVICE_STATUS_RUNNING, in_flight=0, alive_workers=1),
        get_progress=lambda: {"readiness": "ready"},
        call=lambda method, payload, **_kwargs: {"node": "ready", "method": method, "payload": payload},
    )
    initializing = SimpleNamespace(
        readiness="initializing",
        worker_count=1,
        get_status=lambda: SimpleNamespace(status=pb2.SERVICE_STATUS_RUNNING, in_flight=0, alive_workers=1),
        get_progress=lambda: {"readiness": "initializing"},
        call=lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("initializing replica must not be called")),
    )
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={"node-ready": ready, "node-init": initializing},
        nodes={},
    )

    node_id, response = group.call_balanced("run", {"value": 1}, refresh_status=True)

    assert node_id == "node-ready"
    assert response["node"] == "ready"


def test_service_default_proxy_and_worker_capacity_use_heartbeat_state_without_status_rpc():
    calls = {"status": 0, "progress": 0}

    def _unexpected_status():
        calls["status"] += 1
        raise AssertionError("default service call must not fetch status")

    def _unexpected_progress():
        calls["progress"] += 1
        raise AssertionError("default service call must not fetch progress")

    replica = SimpleNamespace(
        kind="service",
        service_id="svc-node-1",
        readiness="ready",
        status=pb2.SERVICE_STATUS_RUNNING,
        worker_count=2,
        alive_workers=3,
        in_flight=1,
        get_status=_unexpected_status,
        get_progress=_unexpected_progress,
        call=lambda method, payload, **_kwargs: {"ok": True, "data": {"method": method, **payload}},
    )
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={"node-1": replica},
        nodes={},
    )
    group._discovered_methods = ["run"]  # noqa: SLF001

    assert group._effective_worker_count() == 3  # noqa: SLF001
    assert group.run._refresh_status is False  # noqa: SLF001
    node_id, response = group.call_balanced("run", {"value": 1})

    assert node_id == "node-1"
    assert response["data"]["value"] == 1
    assert calls == {"status": 0, "progress": 0}


def test_service_context_manager_stops_remote_replicas_immediately():
    end_reasons = []
    stopped = SimpleNamespace(
        ok=True,
        accepted=True,
        status=pb2.SERVICE_STATUS_STOPPED,
    )
    replica = SimpleNamespace(end=lambda reason: end_reasons.append(reason) or stopped)
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={"node-1": replica},
        nodes={},
    )

    with group:
        pass

    assert end_reasons == ["service context exited"]
    assert group._closed is True  # noqa: SLF001


def test_service_call_balanced_all_initializing_has_clear_error():
    initializing = SimpleNamespace(
        readiness="initializing",
        worker_count=1,
        get_status=lambda: SimpleNamespace(status=pb2.SERVICE_STATUS_RUNNING, in_flight=0, alive_workers=1),
        get_progress=lambda: {"readiness": "initializing"},
        call=lambda *_args, **_kwargs: {"unexpected": True},
    )
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={"node-init": initializing},
        nodes={},
    )

    with pytest.raises(RuntimeError, match="initializing|no ready"):
        group.call_balanced("run", {}, refresh_status=True)


def test_service_call_balanced_blacklists_dependency_failure_per_method():
    class _Replica:
        kind = "service"
        heartbeat_timeout_sec = 30
        service_token = "token"
        status = pb2.SERVICE_STATUS_RUNNING
        worker_count = 1
        readiness = "ready"

        def __init__(self, node_id: str, *, dependency_error_method: str = "") -> None:
            self.node_id = node_id
            self.service_id = f"svc-{node_id}"
            self.dependency_error_method = dependency_error_method
            self.calls: list[str] = []

        def get_status(self):
            return SimpleNamespace(status=pb2.SERVICE_STATUS_RUNNING, in_flight=0, alive_workers=1)

        def call(self, method, payload, **_kwargs):
            self.calls.append(method)
            if self.dependency_error_method == method:
                raise RuntimeError("FAILED_DEPENDENCY DependencyError: No module named 'missing_pkg'")
            return {"node": self.node_id, "method": method, "payload": payload}

        def lease(self):
            return None

        def snapshot(self, **kwargs):
            return SimpleNamespace(**kwargs)

        def identity(self):
            return SimpleNamespace()

        def binding(self):
            return SimpleNamespace()

    bad = _Replica("node-bad", dependency_error_method="bad_func")
    good = _Replica("node-good")
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={"node-bad": bad, "node-good": good},
        nodes={},
    )

    node_id, response = group.call_balanced(
        "bad_func",
        {"value": 1},
        strategy="round_robin",
        refresh_status=False,
        max_attempts=2,
    )
    node_id_2, response_2 = group.call_balanced(
        "bad_func",
        {"value": 2},
        strategy="round_robin",
        refresh_status=False,
        max_attempts=2,
    )
    group._route_index = 0  # noqa: SLF001
    node_id_3, response_3 = group.call_balanced(
        "good_func",
        {"value": 3},
        strategy="round_robin",
        refresh_status=False,
        max_attempts=2,
    )

    assert node_id == "node-good"
    assert response["node"] == "node-good"
    assert node_id_2 == "node-good"
    assert response_2["payload"] == {"value": 2}
    assert node_id_3 == "node-bad"
    assert response_3["node"] == "node-bad"
    assert bad.calls == ["bad_func", "good_func"]


def test_service_dependency_failures_escalate_to_owner_node_blacklist_when_ratio_exceeds_threshold():
    class _Replica:
        kind = "service"
        heartbeat_timeout_sec = 30
        service_token = "token"
        status = pb2.SERVICE_STATUS_RUNNING
        worker_count = 1
        readiness = "ready"

        def __init__(self, node_id: str) -> None:
            self.node_id = node_id
            self.service_id = f"svc-{node_id}"
            self.failed = False
            self.last_error = ""

        def get_status(self):
            return SimpleNamespace(status=pb2.SERVICE_STATUS_RUNNING, in_flight=0, alive_workers=1)

        def call(self, method, payload, **_kwargs):
            del payload
            raise RuntimeError(f"FAILED_DEPENDENCY DependencyError: No module named 'missing_{method}'")

        def lease(self):
            return None

        def snapshot(self, **kwargs):
            return SimpleNamespace(**kwargs)

        def identity(self):
            return SimpleNamespace()

        def binding(self):
            return SimpleNamespace()

    bad = _Replica("node-bad")
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={"node-bad": bad},
        nodes={},
    )
    group._discovered_methods = [f"func_{idx}" for idx in range(5)]  # noqa: SLF001

    with pytest.raises(RuntimeError):
        group.call_balanced("func_0", {}, strategy="round_robin", refresh_status=False, max_attempts=1)
    assert "node-bad" in group._active_replica_snapshot()  # noqa: SLF001
    assert "node-bad" not in group._create_failure_node_blacklist  # noqa: SLF001

    with pytest.raises(RuntimeError):
        group.call_balanced("func_1", {}, strategy="round_robin", refresh_status=False, max_attempts=1)

    assert "node-bad" not in group._active_replica_snapshot()  # noqa: SLF001
    assert "node-bad" in group._terminal_replica_ids  # noqa: SLF001
    assert "node-bad" in group._create_failure_node_blacklist  # noqa: SLF001
    assert "runtime dependency failure threshold exceeded" in group._create_failure_node_blacklist["node-bad"]  # noqa: SLF001


def test_service_dependency_failures_escalate_to_owner_node_blacklist_after_three_methods():
    class _Replica:
        kind = "service"
        heartbeat_timeout_sec = 30
        service_token = "token"
        status = pb2.SERVICE_STATUS_RUNNING
        worker_count = 1
        readiness = "ready"

        def __init__(self, node_id: str) -> None:
            self.node_id = node_id
            self.service_id = f"svc-{node_id}"
            self.failed = False
            self.last_error = ""

        def get_status(self):
            return SimpleNamespace(status=pb2.SERVICE_STATUS_RUNNING, in_flight=0, alive_workers=1)

        def call(self, method, payload, **_kwargs):
            del payload
            raise RuntimeError(f"FAILED_DEPENDENCY DependencyError: No module named 'missing_{method}'")

        def lease(self):
            return None

        def snapshot(self, **kwargs):
            return SimpleNamespace(**kwargs)

        def identity(self):
            return SimpleNamespace()

        def binding(self):
            return SimpleNamespace()

    bad = _Replica("node-bad")
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={"node-bad": bad},
        nodes={},
    )
    group._discovered_methods = [f"func_{idx}" for idx in range(10)]  # noqa: SLF001

    for method in ("func_0", "func_1"):
        with pytest.raises(RuntimeError):
            group.call_balanced(method, {}, strategy="round_robin", refresh_status=False, max_attempts=1)
        assert "node-bad" in group._active_replica_snapshot()  # noqa: SLF001
        assert "node-bad" not in group._create_failure_node_blacklist  # noqa: SLF001

    with pytest.raises(RuntimeError):
        group.call_balanced("func_2", {}, strategy="round_robin", refresh_status=False, max_attempts=1)

    assert "node-bad" not in group._active_replica_snapshot()  # noqa: SLF001
    assert "node-bad" in group._terminal_replica_ids  # noqa: SLF001
    assert "node-bad" in group._create_failure_node_blacklist  # noqa: SLF001
    assert "runtime dependency failure threshold exceeded" in group._create_failure_node_blacklist["node-bad"]  # noqa: SLF001


def test_service_heartbeat_reported_method_failures_drive_owner_blacklist():
    replica = SimpleNamespace(
        kind="service",
        service_id="svc-node",
        service_name="svc-node",
        worker_count=1,
        alive_workers=1,
        heartbeat_timeout_sec=30,
        status=pb2.SERVICE_STATUS_RUNNING,
        readiness="ready",
        method_failures={
            "func_a": {"reason": "No module named 'missing_a'"},
            "func_b": {"reason": "No module named 'missing_b'"},
        },
    )
    group = Service(owner_client_id="owner-1", service_name="svc-node", sessions={"node-1": replica}, nodes={})
    group._discovered_methods = ["func_a", "func_b", "func_c", "func_d", "func_e"]  # noqa: SLF001

    group._mark_replica_heartbeat_success("node-1", replica)  # noqa: SLF001

    assert "node-1" not in group._active_replica_snapshot()  # noqa: SLF001
    assert "node-1" in group._create_failure_node_blacklist  # noqa: SLF001
    assert "runtime dependency failure threshold exceeded" in group._create_failure_node_blacklist["node-1"]  # noqa: SLF001


def test_service_call_balanced_retries_if_response_source_becomes_untrusted():
    class _Replica:
        kind = "service"
        heartbeat_timeout_sec = 30
        service_token = "token"
        status = pb2.SERVICE_STATUS_RUNNING
        worker_count = 1
        readiness = "ready"

        def __init__(self, node_id: str, service_id: str, group=None) -> None:
            self.node_id = node_id
            self.service_id = service_id
            self.group = group
            self.calls = 0

        def get_status(self):
            return SimpleNamespace(status=pb2.SERVICE_STATUS_RUNNING, in_flight=0, alive_workers=1)

        def call(self, method, payload, **_kwargs):
            self.calls += 1
            if self.group is not None:
                self.group._discard_active_replica(self.node_id)  # noqa: SLF001
            return {"node": self.node_id, "method": method, "payload": payload}

        def lease(self):
            return None

        def snapshot(self, **kwargs):
            return SimpleNamespace(**kwargs)

        def identity(self):
            return SimpleNamespace()

        def binding(self):
            return SimpleNamespace()

    old = _Replica("node-a-old", "svc-old")
    new = _Replica("node-b-new", "svc-new")
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={"node-a-old": old, "node-b-new": new},
        nodes={},
    )
    old.group = group

    node_id, response = group.call_balanced(
        "run",
        {"value": 1},
        strategy="round_robin",
        refresh_status=False,
        max_attempts=2,
    )

    assert node_id == "node-b-new"
    assert response["node"] == "node-b-new"
    assert old.calls == 1
    assert new.calls == 1


def test_service_acall_balanced_retries_if_response_source_becomes_untrusted():
    class _Replica:
        kind = "service"
        heartbeat_timeout_sec = 30
        service_token = "token"
        status = pb2.SERVICE_STATUS_RUNNING
        worker_count = 1
        readiness = "ready"

        def __init__(self, node_id: str, service_id: str, group=None) -> None:
            self.node_id = node_id
            self.service_id = service_id
            self.group = group
            self.calls = 0

        def get_status(self):
            return SimpleNamespace(status=pb2.SERVICE_STATUS_RUNNING, in_flight=0, alive_workers=1)

        def call(self, method, payload, **_kwargs):
            self.calls += 1
            if self.group is not None:
                self.group._discard_active_replica(self.node_id)  # noqa: SLF001
            return {"node": self.node_id, "method": method, "payload": payload}

        def lease(self):
            return None

        def snapshot(self, **kwargs):
            return SimpleNamespace(**kwargs)

        def identity(self):
            return SimpleNamespace()

        def binding(self):
            return SimpleNamespace()

    old = _Replica("node-a-old", "svc-old")
    new = _Replica("node-b-new", "svc-new")
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={"node-a-old": old, "node-b-new": new},
        nodes={},
    )
    old.group = group

    node_id, response = asyncio.run(
        group.acall_balanced(
            "run",
            {"value": 1},
            strategy="round_robin",
            refresh_status=False,
            max_attempts=2,
        )
    )

    assert node_id == "node-b-new"
    assert response["node"] == "node-b-new"
    assert old.calls == 1
    assert new.calls == 1


def test_service_compensation_uses_active_count_and_skips_failed_node(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    node_1 = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-1",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    node_2 = SimpleNamespace(
        node_id="node-2",
        node_instance_id="node-inst-2",
        control_addr="127.0.0.1:50062",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    created = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node_1, node_2]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            created.append((self.target, dict(kwargs)))
            return SimpleNamespace(
                service_id="svc-new",
                service_token="token",
                http_base_url=f"http://{self.target}/svc/demo",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=lambda **_kwargs: SimpleNamespace(ok=True, accepted=True),
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={
            "node-inst-1": SimpleNamespace(
                service_id="svc-existing",
                service_token="token",
                http_base_url="http://127.0.0.1:50061/svc/demo",
                heartbeat_timeout_sec=30,
                worker_count=1,
                failed=True,
                last_error="ModuleNotFoundError: missing_pkg",
            )
        },
        nodes={"node-inst-1": node_1},
    )
    group._active_replica_ids.discard("node-inst-1")  # noqa: SLF001
    group.failures["node-inst-1"] = "ModuleNotFoundError: missing_pkg"
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 1,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    added = group.try_compensate_replicas()

    assert added == 1
    assert created[0][0] == "127.0.0.1:50062"
    assert "node-inst-1" in group.failures


def test_service_compensation_blacklists_permanent_create_failure_node_id(monkeypatch):
    node_old = SimpleNamespace(
        node_id="node-bad",
        node_instance_id="node-bad-old",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    node_new = SimpleNamespace(
        node_id="node-bad",
        node_instance_id="node-bad-new",
        control_addr="127.0.0.1:50062",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    calls = []
    nodes_by_attempt = [[node_old], [node_new]]

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return nodes_by_attempt[min(len(calls), len(nodes_by_attempt) - 1)]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            calls.append((self.target, dict(kwargs)))
            raise RuntimeError("ModuleNotFoundError: No module named 'missing_pkg'")

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(owner_client_id="owner-1", service_name="svc-demo", sessions={}, nodes={})
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 1,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    assert group.try_compensate_replicas() == 0
    assert group.try_compensate_replicas() == 0
    assert [target for target, _kwargs in calls] == ["127.0.0.1:50061", "127.0.0.1:50062"]
    assert group._create_failure_node_blacklist["node-bad-old"].startswith("category=import_error")  # noqa: SLF001
    assert "missing_module=missing_pkg" in group._create_failure_node_blacklist["node-bad-old"]  # noqa: SLF001
    assert group._create_failure_node_blacklist["node-bad-new"].startswith("category=import_error")  # noqa: SLF001


def test_service_compensation_redeploys_retryable_failed_same_node(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    node_1 = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-1",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    created = []
    heartbeats = []
    closed = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node_1]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            created.append((self.target, dict(kwargs)))
            return SimpleNamespace(
                service_id="svc-recreated",
                service_token="token-new",
                http_base_url=f"http://{self.target}/svc/demo-new",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=lambda **kwargs: heartbeats.append(dict(kwargs)) or SimpleNamespace(ok=True, accepted=True),
            )

        def close(self) -> None:
            closed.append(self.target)

    old_client = SimpleNamespace(close=lambda: closed.append("old-client"))
    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={
            "node-inst-1": SimpleNamespace(
                service_id="svc-old",
                service_token="token-old",
                http_base_url="http://127.0.0.1:50061/svc/demo-old",
                heartbeat_timeout_sec=30,
                worker_count=1,
                failed=True,
                last_error="RuntimeError('service executor host missing')",
            )
        },
        nodes={"node-inst-1": node_1},
        _clients={"node-inst-1": old_client},
    )
    group._active_replica_ids.discard("node-inst-1")  # noqa: SLF001
    group.failures["node-inst-1"] = "RuntimeError('service executor host missing')"
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 1,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    added = group.try_compensate_replicas()

    assert added == 1
    assert created[0][0] == "127.0.0.1:50061"
    assert created[0][1]["expected_node_instance_id"] == "node-inst-1"
    assert group.sessions["node-inst-1"].service_id == "svc-recreated"
    assert "node-inst-1" not in group.failures
    assert "node-inst-1" in group._active_replica_ids  # noqa: SLF001
    assert "old-client" in closed


def test_service_compensation_allows_retry_probe_when_no_active_replicas(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    node_1 = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-1",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    created = []
    heartbeats = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node_1]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            created.append((self.target, dict(kwargs)))
            return SimpleNamespace(
                service_id="svc-recovered",
                service_token="token-new",
                http_base_url=f"http://{self.target}/svc/demo-new",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=lambda **kwargs: heartbeats.append(dict(kwargs)) or SimpleNamespace(ok=True, accepted=True),
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={
            "node-inst-1": SimpleNamespace(
                service_id="svc-old",
                service_token="token-old",
                http_base_url="http://127.0.0.1:50061/svc/demo-old",
                heartbeat_timeout_sec=30,
                worker_count=1,
                failed=True,
                last_error="ConnectionResetError(10054, 'connection reset')",
            )
        },
        nodes={"node-inst-1": node_1},
    )
    group._discard_active_replica("node-inst-1")  # noqa: SLF001
    group._mark_retry_probe_replica("node-inst-1")  # noqa: SLF001
    group.failures["node-inst-1"] = "ConnectionResetError(10054, 'connection reset')"
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 1,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    added = group.try_compensate_replicas()

    assert added == 1
    assert created[0][1]["expected_node_instance_id"] == "node-inst-1"
    assert heartbeats
    assert group.sessions["node-inst-1"].service_id == "svc-recovered"
    assert "node-inst-1" in group._active_replica_ids  # noqa: SLF001
    assert "node-inst-1" not in group.failures


def test_service_compensation_allows_restarted_node_with_new_instance_id(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    old_node = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-old",
        control_addr="127.0.0.1:50061",
        healthy=False,
        schedulable=False,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=0,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    restarted_node = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-new",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    created = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [restarted_node]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            created.append((self.target, dict(kwargs)))
            return SimpleNamespace(
                service_id="svc-restarted",
                service_token="token",
                http_base_url=f"http://{self.target}/svc/demo",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=lambda **_kwargs: SimpleNamespace(ok=True, accepted=True),
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={
            "node-inst-old": SimpleNamespace(
                service_id="svc-old",
                service_token="token",
                http_base_url="http://127.0.0.1:50061/svc/demo",
                heartbeat_timeout_sec=30,
                worker_count=1,
                failed=True,
                last_error="ModuleNotFoundError: missing_pkg",
            )
        },
        nodes={"node-inst-old": old_node},
    )
    group._active_replica_ids.discard("node-inst-old")  # noqa: SLF001
    group.failures["node-inst-old"] = "ModuleNotFoundError: missing_pkg"
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_ids": ["node-1"],
            "node_count": 1,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    added = group.try_compensate_replicas()

    assert added == 1
    assert created[0][0] == "127.0.0.1:50061"
    assert created[0][1]["expected_node_instance_id"] == "node-inst-new"
    assert "node-inst-new" in group.sessions
    assert "node-inst-old" in group.failures


def test_service_compensation_does_not_defer_stale_retry_probe_with_active_replica(monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    active_node = SimpleNamespace(
        node_id="node-2",
        node_instance_id="node-2-current",
        control_addr="127.0.0.1:50062",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=1,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    old_node = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-1-old",
        control_addr="127.0.0.1:50061",
        healthy=False,
        schedulable=False,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=0,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    new_node = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-1-new",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=1,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    created = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [active_node, new_node]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            created.append((self.target, dict(kwargs)))
            return SimpleNamespace(
                service_id="svc-new",
                service_token="token-new",
                http_base_url=f"http://{self.target}/svc/demo",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=lambda **_kwargs: SimpleNamespace(ok=True, accepted=True),
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={
            "node-2-current": SimpleNamespace(
                service_id="svc-active",
                http_base_url="http://127.0.0.1:50062/svc/active",
                heartbeat_timeout_sec=30,
                failed=False,
            ),
            "node-1-old": SimpleNamespace(
                service_id="svc-old",
                http_base_url="http://127.0.0.1:50061/svc/old",
                heartbeat_timeout_sec=30,
                failed=True,
            ),
        },
        nodes={"node-2-current": active_node, "node-1-old": old_node},
    )
    group._discard_active_replica("node-1-old")  # noqa: SLF001
    group._mark_retry_probe_replica("node-1-old")  # noqa: SLF001
    group.failures["node-1-old"] = "ConnectionResetError(10054, 'connection reset')"
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 2,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    added = group.try_compensate_replicas()

    assert added == 1
    assert created[0][1]["expected_node_instance_id"] == "node-1-new"
    assert "node-1-old" not in group._retry_probe_replica_snapshot()  # noqa: SLF001


def test_service_compensation_defers_current_retry_probe_with_active_replica(monkeypatch):
    active_node = SimpleNamespace(
        node_id="node-2",
        node_instance_id="node-2-current",
        control_addr="127.0.0.1:50062",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=1,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    probe_node = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-1-current",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=True,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=1,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [active_node, probe_node]

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())

    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={
            "node-2-current": SimpleNamespace(service_id="svc-active", heartbeat_timeout_sec=30, failed=False),
            "node-1-current": SimpleNamespace(service_id="svc-probe", heartbeat_timeout_sec=30, failed=True),
        },
        nodes={"node-2-current": active_node, "node-1-current": probe_node},
    )
    group._discard_active_replica("node-1-current")  # noqa: SLF001
    group._mark_retry_probe_replica("node-1-current")  # noqa: SLF001
    group.failures["node-1-current"] = "ConnectionResetError(10054, 'connection reset')"
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_count": 2,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    assert group.try_compensate_replicas() == 0
    assert "node-1-current" in group._retry_probe_replica_snapshot()  # noqa: SLF001


def test_service_compensation_retry_probe_ttl_expiry_does_not_defer():
    node = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-1-current",
        control_addr="127.0.0.1:50061",
    )
    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={
            "node-1-current": SimpleNamespace(service_id="svc-probe", heartbeat_timeout_sec=1, failed=True),
            "node-2-current": SimpleNamespace(service_id="svc-active", heartbeat_timeout_sec=30, failed=False),
        },
        nodes={"node-1-current": node},
    )
    group._discard_active_replica("node-1-current")  # noqa: SLF001
    group._mark_retry_probe_replica("node-1-current")  # noqa: SLF001
    group._retry_probe_entered_at["node-1-current"] = time.monotonic() - 5.0  # noqa: SLF001

    deferred = group._compensation_deferred_by_retry_probe(  # noqa: SLF001
        resource_name="svc-demo",
        active={"node-2-current"},
        desired=2,
        current_node_instance_ids={"node-1-current", "node-2-current"},
        candidate_node_instance_ids={"node-1-current"},
    )

    assert deferred is False
    assert "node-1-current" not in group._retry_probe_replica_snapshot()  # noqa: SLF001


def test_service_compensation_rejects_requested_cordon_or_drain_nodes(monkeypatch):
    node_cordon = SimpleNamespace(
        node_id="node-1",
        node_instance_id="node-inst-cordon",
        control_addr="127.0.0.1:50061",
        healthy=True,
        schedulable=False,
        drain=False,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    node_drain = SimpleNamespace(
        node_id="node-2",
        node_instance_id="node-inst-drain",
        control_addr="127.0.0.1:50062",
        healthy=True,
        schedulable=True,
        drain=True,
        accept_service_deploy=True,
        service_worker_available=2,
        capacity=2,
        queued=0,
        python_version="py3.11",
    )
    created = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_nodes(self, **_kwargs):
            return [node_cordon, node_drain]

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            created.append((self.target, dict(kwargs)))
            raise AssertionError("cordon/drain nodes must not receive compensation deploy")

        def close(self) -> None:
            return None

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *args, **kwargs: _FakeInfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.service_session._new_node_control_client", _FakeNodeControlClient)

    group = Service(
        owner_client_id="owner-1",
        service_name="svc-demo",
        sessions={},
        nodes={},
        failures={},
    )
    group._configure_dynamic_compensation(  # noqa: SLF001
        {
            "infocenter_target": "127.0.0.1:50051",
            "blob": b"def run(**_kwargs): return {'ok': True}\n",
            "runtime": "py3",
            "entry_module": "demo_service",
            "entry_callable": "run",
            "package_format": "py",
            "export_mode": "all",
            "export_methods": [],
            "managed_global_names": [],
            "policy_id": "default_safe",
            "worker_count": 1,
            "heartbeat_timeout_sec": 30,
            "idle_ttl_sec": 0,
            "expose_http": True,
            "node_ids": ["node-1", "node-2"],
            "node_count": 1,
            "node_limit": 10,
            "timeout_sec": 1.0,
        }
    )

    assert group.try_compensate_replicas() == 0
    assert created == []


def test_service_deploy_from_infocenter_creates_node_services_concurrently(tmp_path):
    from pycloud_parallel.execution.service_session import Service
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    nodes = [
        SimpleNamespace(
            node_id="node-1",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        ),
        SimpleNamespace(
            node_id="node-2",
            control_addr="127.0.0.1:50062",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        ),
    ]
    condition = threading.Condition()
    started = []

    class _FakeNodeControlClient:
        def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
            self.target = target
            self.timeout_sec = timeout_sec

        def create_service_from_bytes(self, **kwargs):
            with condition:
                started.append(self.target)
                condition.notify_all()
                if len(started) < 2:
                    assert condition.wait_for(lambda: len(started) >= 2, timeout=1.0)
            return SimpleNamespace(
                service_id=f"svc-{self.target.rsplit(':', 1)[-1]}",
                service_token="token",
                http_base_url=f"http://{self.target}/svc/demo",
                heartbeat_timeout_sec=30,
                worker_count=int(kwargs["worker_count"]),
                status=pb2.SERVICE_STATUS_RUNNING,
            )

        def heartbeat_service(self, **kwargs):
            return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

        def close(self) -> None:
            return None

    with patch(
        "pycloud_parallel.execution.service_session._retry_infocenter_request",
        return_value=((), nodes),
    ), patch(
        "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
        _FakeNodeControlClient,
    ), patch.object(
        Service,
        "_persist_session_cache",
        lambda self: None,
    ), patch.object(
        Service,
        "_start_keepalive",
        lambda self, interval_sec=None: None,
    ):
        group = Service._deploy_from_infocenter(
            infocenter_target="127.0.0.1:50051",
            owner_client_id="owner-demo",
            service_name="svc-concurrent",
            source=b"def run(**_kwargs):\n    return {'ok': True}\n",
            entry_module="svc_concurrent",
            entry_callable="run",
            worker_count=2,
            node_count=2,
            min_success_nodes=2,
            allow_partial=False,
            session_cache_dir=str(tmp_path),
        )

    try:
        assert started == ["127.0.0.1:50061", "127.0.0.1:50062"]
        assert sorted(group.node_instance_ids()) == ["node-1", "node-2"]
    finally:
        group.close(end_services=False)


def test_service_update_globals_fans_out_to_nodes_concurrently(monkeypatch):
    from pycloud_parallel.execution import service_session as service_session_mod
    from pycloud_parallel.execution.service_session import Service

    condition = threading.Condition()
    started = []
    encoded_calls = []

    class _FakeServiceSession:
        failed = False

        def __init__(self, node_id: str) -> None:
            self.node_id = node_id
            self.service_id = f"svc-{node_id}"
            self.http_base_url = ""

        def update_globals_encoded(self, *, prepared_keys, values=None, transport_values=None):
            assert prepared_keys == ["cfg"]
            assert values is not None or transport_values is not None
            with condition:
                started.append(self.node_id)
                condition.notify_all()
                if len(started) < 2:
                    assert condition.wait_for(lambda: len(started) >= 2, timeout=1.0)
            return SimpleNamespace(globals_digest=f"digest-{self.node_id}")

        def update_globals_prepared(self, *_args, **_kwargs):
            raise AssertionError("service update should use pre-encoded globals")

    from pycloud_parallel.execution import managed_globals as managed_globals_mod

    monkeypatch.setattr(
        managed_globals_mod,
        "_prepare_managed_globals_batches_for_upload",
        lambda _clients, values, **_kwargs: ([dict(values)], {
            "globals_batch_count": 1,
            "batch_keys": [["cfg"]],
            "batch_bytes": [0],
            "staged_keys": [],
            "inline_keys": ["cfg"],
        }),
    )
    def _fake_encode_batches(prepared_batches, **_kwargs):
        encoded = []
        for value in prepared_batches:
            encoded_calls.append(dict(value))
            encoded.append((dict(value), {"encoded": dict(value)}, None))
        return encoded

    monkeypatch.setattr(managed_globals_mod, "_encode_managed_globals_batches", _fake_encode_batches)

    group = Service(
        owner_client_id="owner-demo",
        service_name="svc-update",
        sessions={
            "node-1": _FakeServiceSession("node-1"),
            "node-2": _FakeServiceSession("node-2"),
        },
        nodes={
            "node-1": SimpleNamespace(node_id="node-1", control_addr="127.0.0.1:50061"),
            "node-2": SimpleNamespace(node_id="node-2", control_addr="127.0.0.1:50062"),
        },
        _clients={"node-1": object(), "node-2": object()},
    )

    digest = group.update_globals({"cfg": {"mode": "fast"}})

    assert digest in {"digest-node-1", "digest-node-2"}
    assert sorted(started) == ["node-1", "node-2"]
    assert len(encoded_calls) == 1


def test_service_close_handle_and_shutdown_services_aliases(monkeypatch):
    from pycloud_parallel.execution.service_session import Service

    calls = []
    group = Service(
        owner_client_id="owner-demo",
        service_name="svc-close-alias",
        sessions={},
        nodes={},
        _clients={},
    )
    monkeypatch.setattr(group, "close", lambda **kwargs: calls.append(dict(kwargs)))

    group.close_handle()
    group.shutdown_services(reason="test stop")

    assert calls == [
        {"end_services": False},
        {"end_services": True, "reason": "test stop"},
    ]


def test_service_call_async_alias_delegates_to_call():
    from pycloud_parallel.execution.service_session import Service

    group = Service(
        owner_client_id="owner-demo",
        service_name="svc-call-alias",
        sessions={},
        nodes={},
        _clients={},
    )

    async def _fake_call(method: str, **kwargs):
        return {"method": method, "kwargs": kwargs}

    group.call = _fake_call  # type: ignore[method-assign]

    assert asyncio.run(group.call_async("ping", value=1)) == {"method": "ping", "kwargs": {"value": 1}}


def test_connected_service_does_not_expose_owner_shutdown_methods():
    from pycloud_parallel.execution.service_session import _ConnectedService

    client = SimpleNamespace(close=lambda: None)
    connected = _ConnectedService(
        transport_client=client,
        service_name="svc-public",
        route="gateway",
        timeout_sec=1.0,
        validate_on_init=False,
    )

    with pytest.raises(AttributeError):
        object.__getattribute__(connected, "shutdown_services")
    with pytest.raises(AttributeError):
        object.__getattribute__(connected, "end")
    connected.close()


def test_service_startup_uses_process_backed_module_service(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_calc_service.py"
    module_path.write_text(
        "def add(x=0, y=0):\n"
        "    return {'value': int(x) + int(y)}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        service_name="startup-calc",
        entry_module="startup_calc_service",
        export_methods=("add",),
        bind="",
        worker_count=2,
        start=False,
    )
    try:
        from pycloud_parallel.controlplane.nodecontrol_state import NodeControlState

        assert isinstance(node, NodeControlState)
        assert node.accept_service_deploy is False
        session = next(iter(node._services.values()))  # noqa: SLF001
        assert session.worker_count == 2
        assert session.executor_ready is True
        assert not node._startup_services  # noqa: SLF001
        assert node.methods == ["add"]
        assert node.list_methods(include_docs=True)[0]["method"] == "add"

        invoke_calls = []
        original_invoke = node._invoke_local_startup_service  # noqa: SLF001

        def _record_invoke(*args, **kwargs):
            invoke_calls.append((args, dict(kwargs)))
            return original_invoke(*args, **kwargs)

        monkeypatch.setattr(node, "_invoke_local_startup_service", _record_invoke)
        assert node.add.sync(x=1, y=2) == {"value": 3}
        assert invoke_calls
        assert invoke_calls[0][0][0] == "add"
        assert invoke_calls[0][1]["stream_response"] is False

        code, body = node._invoke_local_startup_service(  # noqa: SLF001
            "add",
            {"args": [4], "kwargs": {"y": 5}},
            timeout_sec=5.0,
            serialization_mode="legacy_v1",
            stream_response=False,
        )
        assert code == 200
        assert body["data"] == {"value": 9}

        node._handle_service_timeouts()  # noqa: SLF001
        assert node.service_report_payloads()[0]["service_name"] == "startup-calc"
    finally:
        node.close()


def test_service_startup_initial_globals_module_mount_before_visible(tmp_path, monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    module_path = tmp_path / "startup_module_initial_globals.py"
    module_path.write_text(
        "cfg = None\n"
        "def read_cfg():\n"
        "    return cfg\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    module = importlib.import_module("startup_module_initial_globals")

    node = Service.startup(
        source=module,
        service_name="startup-module-initial-globals",
        export_methods=("read_cfg",),
        managed_global_names=("cfg",),
        initial_globals={"cfg": {"value": 42}},
        start=False,
    )
    try:
        session = next(iter(node._services.values()))  # noqa: SLF001
        assert node.service_report_payloads()[0]["status"] == pb2.SERVICE_STATUS_RUNNING
        assert session.managed_globals_digest
        assert node.read_cfg.sync() == {"value": 42}
    finally:
        node.close()


def test_service_startup_module_source_defaults_to_process_executor(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_module_source_default.py"
    module_path.write_text(
        "def add(x=0, y=0):\n"
        "    return {'value': int(x) + int(y)}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    module = importlib.import_module("startup_module_source_default")

    node = Service.startup(
        source=module,
        service_name="startup-module-default",
        export_methods=("add",),
        start=False,
    )
    try:
        assert node._services  # noqa: SLF001
        assert node._startup_services == {}  # noqa: SLF001
        session = next(iter(node._services.values()))  # noqa: SLF001
        artifact = node._codes[session.code_version]  # noqa: SLF001
        assert artifact.source_kind == "module_import"
        assert artifact.entry_module == "startup_module_source_default"
        assert Path(artifact.path) == tmp_path
        assert node.add.sync(x=2, y=5) == {"value": 7}
    finally:
        node.close()


def test_service_startup_worker_count_creates_parallel_processes(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_process_workers.py"
    module_path.write_text(
        "import os\n"
        "import time\n"
        "def worker_pid(delay=0.1):\n"
        "    time.sleep(float(delay))\n"
        "    return os.getpid()\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        entry_module="startup_process_workers",
        service_name="startup-process-workers",
        export_methods=("worker_pid",),
        worker_count=2,
        start=False,
    )
    try:
        with ThreadPoolExecutor(max_workers=4) as executor:
            worker_pids = set(executor.map(lambda _index: node.worker_pid.sync(delay=0.2), range(4)))
        assert len(worker_pids) == 2
        assert os.getpid() not in worker_pids
        status = node.service_status_info(node.service_id)
        assert status["requested_workers"] == 2
        assert status["alive_workers"] == 2
        assert set(status["worker_pids"]) == worker_pids
        assert status["executor_generation"] == 1
    finally:
        node.close()


def test_service_startup_inline_backend_is_explicit(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_inline_worker.py"
    module_path.write_text(
        "import os\n"
        "def worker_pid():\n"
        "    return os.getpid()\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        entry_module="startup_inline_worker",
        service_name="startup-inline-worker",
        export_methods=("worker_pid",),
        worker_backend="inline",
        start=False,
    )
    try:
        assert node._startup_services  # noqa: SLF001
        assert node._services == {}  # noqa: SLF001
        assert node.worker_pid.sync() == os.getpid()
    finally:
        node.close()


def test_service_startup_inline_backend_honors_worker_count(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_inline_capacity.py"
    module_path.write_text(
        "import threading\n"
        "import time\n"
        "_lock = threading.Lock()\n"
        "_active = 0\n"
        "_max_active = 0\n"
        "def work(delay=0.1):\n"
        "    global _active, _max_active\n"
        "    with _lock:\n"
        "        _active += 1\n"
        "        _max_active = max(_max_active, _active)\n"
        "    try:\n"
        "        time.sleep(float(delay))\n"
        "        return _max_active\n"
        "    finally:\n"
        "        with _lock:\n"
        "            _active -= 1\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        entry_module="startup_inline_capacity",
        service_name="startup-inline-capacity",
        export_methods=("work",),
        worker_count=2,
        worker_backend="inline",
        start=False,
    )
    try:
        with ThreadPoolExecutor(max_workers=8) as executor:
            observed = list(executor.map(lambda _index: node.work.sync(delay=0.1), range(8)))
        assert max(observed) == 2
        mount = next(iter(node._startup_services.values()))  # noqa: SLF001
        assert mount.in_flight == 0
        assert mount.queued == 0
    finally:
        node.close()


def test_service_startup_inline_stream_holds_worker_slot(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_inline_stream_capacity.py"
    module_path.write_text(
        "import threading\n"
        "import time\n"
        "started = threading.Event()\n"
        "def stream(delay=0.2):\n"
        "    started.set()\n"
        "    time.sleep(float(delay))\n"
        "    yield 1\n"
        "def ping():\n"
        "    return 'ok'\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    module = importlib.import_module("startup_inline_stream_capacity")

    node = Service.startup(
        source=module,
        service_name="startup-inline-stream-capacity",
        export_methods=("stream", "ping"),
        worker_count=1,
        worker_backend="inline",
        start=False,
    )
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            stream_future = executor.submit(lambda: list(node.stream.stream(delay=0.2)))
            assert module.started.wait(timeout=1.0)
            started_at = time.monotonic()
            assert node.ping.sync() == "ok"
            elapsed_sec = time.monotonic() - started_at
            assert stream_future.result(timeout=1.0) == [1]
        assert elapsed_sec >= 0.15
    finally:
        node.close()


def test_service_startup_rejects_unknown_worker_backend(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_unknown_backend.py"
    module_path.write_text("def run():\n    return None\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    with pytest.raises(ValueError, match="worker_backend"):
        Service.startup(
            entry_module="startup_unknown_backend",
            worker_backend="threads",
            start=False,
        )


def test_service_startup_explicit_package_format_keeps_prepared_service_path(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_module_explicit_package.py"
    module_path.write_text(
        "def add(x=0, y=0):\n"
        "    return {'value': int(x) + int(y)}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    node = Service.startup(
        entry_module="startup_module_explicit_package",
        service_name="startup-module-package",
        export_methods=("add",),
        package_format="tar.gz",
        start=False,
    )
    try:
        assert node._services  # noqa: SLF001
        assert node._startup_services == {}  # noqa: SLF001
        assert node.accept_service_deploy is False
        assert node.add.sync(x=2, y=6) == {"value": 8}
    finally:
        node.close()


def test_service_startup_local_proxy_calls_module_without_http(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_local_proxy_service.py"
    module_path.write_text(
        "def add(x=0, y=0):\n"
        "    return {'value': int(x) + int(y)}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        target="local",
        service_name="startup-local-proxy",
        entry_module="startup_local_proxy_service",
        export_methods=("add",),
        worker_count=1,
    )
    try:
        assert node.service_name == "startup-local-proxy"
        assert node.service_id
        assert node.policy_id
        assert node.service_http_bind == ""
        assert node.add.sync(x=4, y=6) == {"value": 10}
        assert asyncio.run(node.add.broadcast(x=2, y=3))[0][1] == {"value": 5}
    finally:
        node.close()


def test_service_startup_local_proxy_streams(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_local_stream_service.py"
    module_path.write_text(
        "def count(limit=3):\n"
        "    for value in range(1, int(limit) + 1):\n"
        "        yield value\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        target="local",
        service_name="startup-local-stream",
        entry_module="startup_local_stream_service",
        export_methods=("count",),
        worker_count=1,
    )
    try:
        assert list(node.count.stream(limit=3)) == [1, 2, 3]
    finally:
        node.close()


def test_service_startup_local_stream_uses_process_executor_path(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_local_shared_invoke_service.py"
    module_path.write_text(
        "def add(x=0, y=0):\n"
        "    return {'value': int(x) + int(y)}\n\n"
        "def count(limit=3):\n"
        "    for value in range(1, int(limit) + 1):\n"
        "        yield value\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        target="local",
        service_name="startup-local-shared-invoke",
        entry_module="startup_local_shared_invoke_service",
        export_methods=("add", "count"),
        worker_count=1,
    )
    calls = []
    original = node._invoke_local_startup_service  # noqa: SLF001

    def _tracking_invoke(*args, **kwargs):
        calls.append(bool(kwargs.get("stream_response", False)))
        return original(*args, **kwargs)

    node._invoke_local_startup_service = _tracking_invoke  # type: ignore[method-assign]  # noqa: SLF001
    try:
        assert node.add.sync(x=2, y=5) == {"value": 7}
        assert list(node.count.stream(limit=2)) == [1, 2]
        assert calls == [False, True]
    finally:
        node.close()


def test_service_startup_local_replace_existing_stops_previous_service(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_local_replace_service.py"
    module_path.write_text(
        "def value():\n"
        "    return {'value': 1}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    first = Service.startup(
        target="local",
        service_name="startup-local-replace",
        entry_module="startup_local_replace_service",
        export_methods=("value",),
        worker_count=1,
    )
    second = None
    try:
        second = Service.startup(
            target="local",
            service_name="startup-local-replace",
            entry_module="startup_local_replace_service",
            export_methods=("value",),
            worker_count=1,
            replace_existing=True,
        )
        assert second.service_name == "startup-local-replace"
        assert second.value.sync() == {"value": 1}
    finally:
        if second is not None:
            second.close()
        first.close()


def test_service_deploy_local_returns_direct_proxy(tmp_path, monkeypatch):
    worker_module = _build_service_entry_module(tmp_path, monkeypatch)

    service = Service.deploy(
        target="local",
        service_name="deploy-local-proxy",
        source=worker_module,
        worker_count=1,
    )
    try:
        assert service.service_name == "deploy-local-proxy"
        assert service.service_id
        assert service.owner_client_id.startswith("local-client-")
        assert service.code_version
        assert service.route_summary()[0]["service_name"] == "deploy-local-proxy"
        assert list(service.sessions.keys()) == service.node_instance_ids()
        assert service.node_ids() == ["deploy-local-proxy-local"]
        assert service.failures == {}
        assert service.service_http_bind == ""
        assert service.run.sync(value=7) == {"value": 7}
    finally:
        service.close()


def test_service_deploy_local_defaults_to_direct_module_process_path(tmp_path, monkeypatch):
    worker_module = _build_service_entry_module(tmp_path, monkeypatch)

    service = Service.deploy(
        target="local",
        service_name="deploy-local-direct-module-path",
        source=worker_module,
        worker_count=1,
    )
    try:
        assert service._services  # noqa: SLF001
        assert service._startup_services == {}  # noqa: SLF001
        assert service.run.sync(value=3) == {"value": 3}
    finally:
        service.close()


def test_service_deploy_local_direct_module_does_not_prepare_artifact(tmp_path, monkeypatch):
    worker_module = _build_service_entry_module(tmp_path, monkeypatch)
    monkeypatch.setattr(
        "pycloud_parallel.execution.service_session._prepare_artifact",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("local direct module must not package")),
    )

    service = Service.deploy(
        target="local",
        service_name="deploy-local-no-package",
        source=worker_module,
        worker_count=1,
    )
    try:
        assert service.run.sync(value=4) == {"value": 4}
    finally:
        service.close()


def test_service_deploy_local_keeps_explicit_artifact_service_path(tmp_path, monkeypatch):
    worker_module = _build_service_entry_module(tmp_path, monkeypatch)

    service = Service.deploy(
        target="local",
        service_name="deploy-local-artifact-path",
        artifact=Artifact.from_module(worker_module),
        worker_count=1,
    )
    try:
        assert service._services  # noqa: SLF001
        assert service._startup_services == {}  # noqa: SLF001
        assert service.accept_service_deploy is False
        assert service.run.sync(value=3) == {"value": 3}
    finally:
        service.close()


def test_service_deploy_local_accepts_explicit_export_methods(tmp_path, monkeypatch):
    module_path = tmp_path / "deploy_local_explicit_exports.py"
    module_path.write_text(
        "def visible(value=0):\n"
        "    return {'value': value}\n\n"
        "def hidden(value=0):\n"
        "    return {'hidden': value}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    worker_module = importlib.import_module("deploy_local_explicit_exports")

    service = Service.deploy(
        target="local",
        service_name="deploy-local-explicit-exports",
        source=worker_module,
        export_methods=("visible",),
        worker_count=1,
    )
    try:
        assert service.visible.sync(value=5) == {"value": 5}
        assert service.methods == ["visible"]
        with pytest.raises(AttributeError):
            service.hidden.sync(value=5)
    finally:
        service.close()


def test_service_connect_local_streams_via_ipc(tmp_path, monkeypatch):
    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc"))
    module_path = tmp_path / "connect_local_stream_service.py"
    module_path.write_text(
        "def run(limit=3):\n"
        "    for value in range(1, int(limit) + 1):\n"
        "        yield value\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    service = Service.deploy(
        target="local",
        service_name="connect-local-stream",
        source=importlib.import_module("connect_local_stream_service"),
        worker_count=1,
    )
    try:
        client = Service.connect(target="local", service_name="connect-local-stream", timeout_sec=5.0)
        try:
            assert list(client.run.stream(limit=4)) == [1, 2, 3, 4]
        finally:
            client.close()
    finally:
        service.close()


def test_service_connect_local_startup_module_streams_via_ipc(tmp_path, monkeypatch):
    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc-startup"))
    module_path = tmp_path / "connect_local_startup_stream_service.py"
    module_path.write_text(
        "def ping():\n"
        "    return {'ok': True, 'service': 'startup'}\n\n"
        "def chunks(limit=3):\n"
        "    for value in range(1, int(limit) + 1):\n"
        "        yield {'value': value}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        target="local",
        service_name="connect-local-startup-stream",
        entry_module="connect_local_startup_stream_service",
        export_methods=("ping", "chunks"),
        worker_count=1,
    )
    try:
        client = Service.connect(target="local", service_name="connect-local-startup-stream", timeout_sec=5.0)
        try:
            assert client.call_sync("ping") == {"ok": True, "service": "startup"}
            assert list(client.stream_call("chunks", {"limit": 3}, timeout_sec=5.0)) == [
                {"value": 1},
                {"value": 2},
                {"value": 3},
            ]
        finally:
            client.close()
    finally:
        node.close()


def test_service_connect_local_startup_stream_restores_dataframe_items(tmp_path, monkeypatch):
    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc-startup-df"))
    module_path = tmp_path / "connect_local_startup_stream_dataframe_service.py"
    module_path.write_text(
        "import pandas as pd\n\n"
        "def frames():\n"
        "    frame = pd.DataFrame({'param': ['参数', 'strategy'], 'value': ['窗口', 'demo']})\n"
        "    yield {'chunk': frame, 'meta': {'rows': len(frame)}}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        target="local",
        service_name="connect-local-startup-stream-dataframe",
        entry_module="connect_local_startup_stream_dataframe_service",
        export_methods=("frames",),
        worker_count=1,
    )
    try:
        client = Service.connect(target="local", service_name="connect-local-startup-stream-dataframe", timeout_sec=5.0)
        try:
            items = list(client.stream_call("frames", {}, timeout_sec=5.0))
        finally:
            client.close()
    finally:
        node.close()

    import pandas as pd

    assert len(items) == 1
    assert isinstance(items[0], dict)
    assert items[0]["meta"] == {"rows": 2}
    assert isinstance(items[0]["chunk"], pd.DataFrame)
    assert items[0]["chunk"].equals(pd.DataFrame({"param": ["参数", "strategy"], "value": ["窗口", "demo"]}))


def test_service_connect_local_startup_stream_supports_pickle_dataframe_items(tmp_path, monkeypatch):
    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc-startup-df-pickle"))
    module_path = tmp_path / "connect_local_startup_stream_pickle_dataframe_service.py"
    module_path.write_text(
        "import pandas as pd\n\n"
        "def frames():\n"
        "    frame = pd.DataFrame({'param': ['参数', 'strategy'], 'value': ['窗口', 'demo']})\n"
        "    yield {'chunk': frame, 'meta': {'rows': len(frame)}}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        target="local",
        service_name="connect-local-startup-stream-pickle-dataframe",
        entry_module="connect_local_startup_stream_pickle_dataframe_service",
        export_methods=("frames",),
        worker_count=1,
    )
    try:
        client = Service.connect(
            target="local",
            service_name="connect-local-startup-stream-pickle-dataframe",
            timeout_sec=5.0,
            serialization_mode="pickle_stable_v1",
        )
        try:
            items = list(client.stream_call("frames", {}, timeout_sec=5.0, serialization_mode="pickle_stable_v1"))
        finally:
            client.close()
    finally:
        node.close()

    import pandas as pd

    assert len(items) == 1
    assert isinstance(items[0], dict)
    assert items[0]["meta"] == {"rows": 2}
    assert isinstance(items[0]["chunk"], pd.DataFrame)
    assert items[0]["chunk"].equals(pd.DataFrame({"param": ["参数", "strategy"], "value": ["窗口", "demo"]}))


def test_service_connect_local_startup_stream_preserves_native_python_items(tmp_path, monkeypatch):
    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc-startup-native-stream"))
    module_path = tmp_path / "connect_local_startup_stream_native_service.py"
    module_path.write_text(
        "import pandas as pd\n\n"
        "class CustomChunk:\n"
        "    def __init__(self, value):\n"
        "        self.value = value\n\n"
        "def chunks():\n"
        "    frame = pd.DataFrame({'param': ['窗口'], 'value': [{'n': 20}]})\n"
        "    yield {'chunk': frame, 'custom': CustomChunk('kept')}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        target="local",
        service_name="connect-local-startup-stream-native",
        entry_module="connect_local_startup_stream_native_service",
        export_methods=("chunks",),
        worker_count=1,
    )
    try:
        client = Service.connect(target="local", service_name="connect-local-startup-stream-native", timeout_sec=5.0)
        try:
            items = list(client.stream_call("chunks", {}, timeout_sec=5.0))
        finally:
            client.close()
    finally:
        node.close()

    import pandas as pd

    assert len(items) == 1
    assert isinstance(items[0]["chunk"], pd.DataFrame)
    assert items[0]["chunk"].equals(pd.DataFrame({"param": ["窗口"], "value": [{"n": 20}]}))
    assert type(items[0]["custom"]).__name__ == "CustomChunk"
    assert items[0]["custom"].value == "kept"


def test_service_connect_local_fetches_large_result_dataref_via_ipc(tmp_path, monkeypatch):
    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc"))
    module_path = tmp_path / "connect_local_large_result_service.py"
    module_path.write_text(
        "from pathlib import Path\n"
        "import tempfile\n\n"
        "def run(size=1048576):\n"
        "    path = Path(tempfile.gettempdir()) / 'pycloud-local-large-result.bin'\n"
        "    path.write_bytes(b'x' * int(size))\n"
        "    return path\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    service = Service.deploy(
        target="local",
        service_name="connect-local-large-result",
        source=importlib.import_module("connect_local_large_result_service"),
        worker_count=1,
    )
    try:
        client = Service.connect(target="local", service_name="connect-local-large-result", timeout_sec=5.0)
        try:
            result_path = client.run.sync(size=1024 * 1024 + 17)
            assert isinstance(result_path, Path)
            assert result_path.read_bytes() == b"x" * (1024 * 1024 + 17)
        finally:
            client.close()
    finally:
        service.close()


def test_service_connect_local_handles_many_concurrent_ipc_calls(tmp_path, monkeypatch):
    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc"))
    module_path = tmp_path / "connect_local_many_calls_service.py"
    module_path.write_text(
        "import time\n\n"
        "def run(value=0):\n"
        "    time.sleep(0.01)\n"
        "    return {'value': int(value)}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    service = Service.deploy(
        target="local",
        service_name="connect-local-many-calls",
        source=importlib.import_module("connect_local_many_calls_service"),
        worker_count=1,
    )

    async def _run_many():
        client = Service.connect(target="local", service_name="connect-local-many-calls", timeout_sec=10.0)
        try:
            tasks = [client.run(value=index) for index in range(80)]
            return await asyncio.gather(*tasks)
        finally:
            client.close()

    try:
        assert asyncio.run(_run_many()) == [{"value": index} for index in range(80)]
    finally:
        service.close()


def test_service_connect_local_uses_ipc_registry(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.local_ipc import local_service_metadata_path

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc"))
    worker_module = _build_service_entry_module(tmp_path, monkeypatch)

    service = Service.deploy(
        target="local",
        service_name="deploy-local-ipc",
        source=worker_module,
        worker_count=1,
    )
    try:
        assert local_service_metadata_path("deploy-local-ipc").exists()
        client = Service.connect(
            target="local",
            service_name="deploy-local-ipc",
            route="gateway",
            validate_on_init=True,
        )
        try:
            assert client.run.sync(value=11) == {"value": 11}
            assert asyncio.run(client.run.broadcast(value=12))[0][1] == {"value": 12}
            assert client.route_summary()[0]["control_addr"] == "local"
        finally:
            client.close()
    finally:
        service.close()
    assert not local_service_metadata_path("deploy-local-ipc").exists()


def test_service_connect_local_discards_stale_ipc_registry(tmp_path, monkeypatch):
    import base64
    import json

    from pycloud_parallel.controlplane.local_ipc import LocalServiceClient, local_service_metadata_path

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc"))
    service_name = "deploy-local-stale-ipc-client"
    socket_path = tmp_path / "stale.sock"
    metadata_path = local_service_metadata_path(service_name)
    metadata_path.write_text(
        json.dumps(
            {
                "version": 1,
                "service_name": service_name,
                "pid": 999999,
                "address": str(socket_path),
                "family": "AF_UNIX",
                "authkey": base64.b64encode(b"0" * 32).decode("ascii"),
                "ipc_token": "stale-token",
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(RuntimeError, match="registered process pid=999999 is not running"):
        LocalServiceClient(service_name=service_name, timeout_sec=0.1)
    assert not metadata_path.exists()


def test_service_connect_local_missing_service_fails_immediately(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.local_ipc import LocalServiceClient

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc"))
    started = time.monotonic()
    with pytest.raises(RuntimeError, match="registry entry was not found"):
        LocalServiceClient(service_name="missing-local-service", timeout_sec=5.0)
    assert time.monotonic() - started < 0.5


def test_service_local_ipc_address_changes_between_restarts(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.local_ipc import LocalServiceIpcServer

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc"))

    class _FakeNode:
        node_id = "fake-local-node"
        node_instance_id = "fake-local-node-inst"
        object_dir = tmp_path / "objects"
        methods = ["run"]

    first = LocalServiceIpcServer(node=_FakeNode(), service_name="local-address-restart")
    second = LocalServiceIpcServer(node=_FakeNode(), service_name="local-address-restart")

    assert first.address != second.address
    assert first.family == second.family


def test_service_local_ipc_client_reuses_thread_connection(monkeypatch):
    from pycloud_parallel.controlplane import local_ipc as local_ipc_mod
    from pycloud_parallel.controlplane.local_ipc import LocalServiceClient

    connect_count = 0

    class _FakeConn:
        def __init__(self):
            self.request = {}
            self.closed = False

        def send(self, request):
            self.request = dict(request or {})

        def send_bytes(self, message):
            from multiprocessing.reduction import ForkingPickler

            self.request = ForkingPickler.loads(message)

        def poll(self, timeout):
            del timeout
            return True

        def recv(self):
            action = self.request.get("action")
            if action == "ping":
                return {"ok": True}
            if action == "list_methods":
                return {"ok": True, "methods": []}
            if action == "get_status":
                return {"ok": True, "routes": []}
            return {"ok": False, "error": f"unexpected action: {action}"}

        def close(self):
            self.closed = True

    def _fake_read_metadata(service_name):
        return {
            "version": 1,
            "service_name": service_name,
            "address": "fake",
            "family": "AF_UNIX",
            "ipc_token": "token-1",
            "authkey": "",
        }

    def _fake_connect(meta):
        nonlocal connect_count
        assert meta["ipc_token"] == "token-1"
        connect_count += 1
        return _FakeConn()

    monkeypatch.setattr(local_ipc_mod, "_read_metadata", _fake_read_metadata)
    monkeypatch.setattr(local_ipc_mod, "_connect_local_service", _fake_connect)
    monkeypatch.setattr(local_ipc_mod, "_local_service_stale_reason", lambda meta: "")

    client = LocalServiceClient(service_name="reuse-test", timeout_sec=1.0)
    try:
        client.list_methods()
        client.get_status()
    finally:
        client.close()

    assert connect_count == 2


def test_service_local_ipc_sends_small_payload_directly(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.local_ipc import LocalServiceClient, start_local_service_ipc
    from pycloud_parallel.controlplane.serialization import is_inline_transport_carrier

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc"))
    captured = {}

    class _FakeNode:
        node_id = "fake-local-node"
        node_instance_id = "fake-local-node-inst"
        object_dir = tmp_path / "objects"
        methods = ["run"]

        def call_balanced(self, method, payload, **kwargs):
            captured["method"] = method
            captured["payload"] = payload
            captured["kwargs"] = dict(kwargs)
            return "fake-local-node-inst", {"ok": True, "data": {"value": 3}}

    server = start_local_service_ipc(node=_FakeNode(), service_name="local-direct-payload")
    try:
        client = LocalServiceClient(service_name="local-direct-payload", timeout_sec=5.0)
        assert client.call(method="run", payload={"x": 1, "y": 2}, serialization_mode="pickle_stable_v1")["data"] == {"value": 3}
    finally:
        server.close()

    assert captured["method"] == "run"
    assert captured["payload"] == {"x": 1, "y": 2}
    assert not is_inline_transport_carrier(captured["payload"])
    assert captured["kwargs"]["serialization_mode"] == "pickle_native_v1"


def test_service_connect_local_ignores_external_serialization_mode(tmp_path, monkeypatch):
    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc-connect-ignore-mode"))
    module_path = tmp_path / "connect_local_ignore_mode_service.py"
    module_path.write_text(
        "def inspect_mode(_serialization_mode=''):\n"
        "    return {'mode': _serialization_mode}\n\n"
        "def stream_mode(_serialization_mode=''):\n"
        "    yield {'mode': _serialization_mode}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        target="local",
        service_name="connect-local-ignore-mode",
        entry_module="connect_local_ignore_mode_service",
        export_methods=("inspect_mode", "stream_mode"),
        worker_count=1,
    )
    try:
        client = Service.connect(
            target="local",
            service_name="connect-local-ignore-mode",
            timeout_sec=5.0,
            serialization_mode="structured_v1",
        )
        try:
            assert client.serialization_mode == "pickle_native_v1"
            assert client.call_sync("inspect_mode") == {"mode": "pickle_native_v1"}
            assert list(client.stream_call("stream_mode", {}, timeout_sec=5.0, serialization_mode="legacy_v1")) == [
                {"mode": "pickle_native_v1"}
            ]
        finally:
            client.close()
    finally:
        node.close()


def test_service_local_ipc_uses_local_payload_thresholds_for_dataref(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane import config
    from pycloud_parallel.controlplane.local_ipc import LocalServiceClient, start_local_service_ipc
    from pycloud_parallel.data.ref import DataRef

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "local-ipc"))
    monkeypatch.setenv("PYCLOUD_LOCAL_INLINE_PAYLOAD_THRESHOLD_BYTES", "64")
    monkeypatch.setenv("PYCLOUD_LOCAL_INLINE_PAYLOAD_HARD_LIMIT_BYTES", "16384")
    config.reload_config()
    captured = {}

    class _FakeNode:
        node_id = "fake-local-node"
        node_instance_id = "fake-local-node-inst"
        object_dir = tmp_path / "objects"
        methods = ["run"]

        def call_balanced(self, method, payload, **kwargs):
            captured["payload"] = payload
            return "fake-local-node-inst", {"ok": True, "data": {"value": 3}}

    server = start_local_service_ipc(node=_FakeNode(), service_name="local-dataref-threshold")
    try:
        client = LocalServiceClient(service_name="local-dataref-threshold", timeout_sec=5.0)
        assert client.call(method="run", payload={"blob": b"x" * 4096})["data"] == {"value": 3}
    finally:
        server.close()
        monkeypatch.delenv("PYCLOUD_LOCAL_INLINE_PAYLOAD_THRESHOLD_BYTES", raising=False)
        monkeypatch.delenv("PYCLOUD_LOCAL_INLINE_PAYLOAD_HARD_LIMIT_BYTES", raising=False)
        config.reload_config()

    assert isinstance(captured["payload"]["blob"], DataRef)
    assert captured["payload"]["blob"].locator_kind == "node_local"
    assert captured["payload"]["blob"].node_instance_id == "fake-local-node-inst"


def test_service_local_ipc_fetch_result_data_materializes_dataref_directly(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane import local_ipc
    from pycloud_parallel.controlplane.local_ipc import LocalServiceClient
    from pycloud_parallel.data.ref import DataRef

    client = object.__new__(LocalServiceClient)
    client.service_name = "local-direct-dataref"
    client.timeout_sec = 5.0
    client._meta = {"object_dir": str(tmp_path / "objects")}  # noqa: SLF001

    def _fail_request(*args, **kwargs):
        raise AssertionError("fetch_result_data should not call back through IPC")

    monkeypatch.setattr(client, "_request", _fail_request)
    monkeypatch.setattr(
        local_ipc,
        "_resolve_single_data_ref",
        lambda ref, *, object_dir: {"object_id": ref.object_id, "object_dir": object_dir},
    )
    ref = DataRef(
        ref_id="sha256:" + "a" * 64,
        storage_id="sha256:" + "a" * 64,
        format="bin",
        materialize_as="bytes",
        locator_kind="node_local",
    )

    assert client.fetch_result_data({"data": ref}) == {
        "object_id": "sha256:" + "a" * 64,
        "object_dir": str(tmp_path / "objects"),
    }


def test_service_local_duplicate_service_name_rejected(tmp_path, monkeypatch):
    worker_module = _build_service_entry_module(tmp_path, monkeypatch)
    first = Service.deploy(
        target="local",
        service_name="deploy-local-duplicate",
        source=worker_module,
        worker_count=1,
    )
    try:
        with pytest.raises(RuntimeError, match="local service_name already exists"):
            Service.deploy(
                target="local",
                service_name="deploy-local-duplicate",
                source=worker_module,
                worker_count=1,
            )
    finally:
        first.close()


def test_service_connect_local_across_processes(tmp_path):
    service_name = "deploy-local-cross-process"
    module_path = tmp_path / "local_cross_process_worker.py"
    module_path.write_text(
        "def run(value=0, **_kwargs):\n"
        "    return {'value': int(value) + 100}\n",
        encoding="utf-8",
    )
    server_script = tmp_path / "local_cross_process_server.py"
    server_script.write_text(
        "import importlib, sys\n\n"
        "from pycloud_parallel import Service\n"
        "\n"
        "def main():\n"
        f"    sys.path.insert(0, {str(tmp_path)!r})\n"
        "    importlib.invalidate_caches()\n"
        "    worker = importlib.import_module('local_cross_process_worker')\n"
        f"    svc = Service.deploy(target='local', service_name={service_name!r}, source=worker, worker_count=1)\n"
        "    print('READY', flush=True)\n"
        "    try:\n"
        "        sys.stdin.readline()\n"
        "    finally:\n"
        "        svc.close()\n"
        "\n"
        "if __name__ == '__main__':\n"
        "    main()\n",
        encoding="utf-8",
    )
    env = {
        **os.environ,
        "PYTHONPATH": str((Path(__file__).resolve().parents[1] / "src")),
        "PYCLOUD_LOCAL_IPC_DIR": str(tmp_path / "local-ipc"),
    }
    old_ipc_dir = os.environ.get("PYCLOUD_LOCAL_IPC_DIR")
    os.environ["PYCLOUD_LOCAL_IPC_DIR"] = env["PYCLOUD_LOCAL_IPC_DIR"]
    proc = subprocess.Popen(
        [sys.executable, str(server_script)],
        cwd=str(tmp_path),
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        ready = proc.stdout.readline().strip() if proc.stdout is not None else ""
        if ready != "READY":
            stderr = proc.stderr.read() if proc.stderr is not None else ""
            raise AssertionError(f"local service server did not become ready: stdout={ready!r} stderr={stderr}")
        client = Service.connect(target="local", service_name=service_name, timeout_sec=5.0)
        try:
            assert client.run.sync(value=23) == {"value": 123}
        finally:
            client.close()
    finally:
        if proc.stdin is not None:
            with contextlib.suppress(Exception):
                proc.stdin.write("STOP\n")
                proc.stdin.flush()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        if old_ipc_dir is None:
            os.environ.pop("PYCLOUD_LOCAL_IPC_DIR", None)
        else:
            os.environ["PYCLOUD_LOCAL_IPC_DIR"] = old_ipc_dir


def test_service_local_stale_registry_allows_same_name_restart_after_crash(tmp_path):
    from pycloud_parallel.controlplane.local_ipc import local_service_metadata_path

    service_name = "deploy-local-stale-restart"
    module_path = tmp_path / "local_stale_worker.py"
    module_path.write_text(
        "def run(value=0, **_kwargs):\n"
        "    return {'value': int(value) + 1}\n",
        encoding="utf-8",
    )
    server_script = tmp_path / "local_stale_server.py"
    server_script.write_text(
        "import importlib, sys, time\n\n"
        "from pycloud_parallel import Service\n"
        "\n"
        "def main():\n"
        f"    sys.path.insert(0, {str(tmp_path)!r})\n"
        "    importlib.invalidate_caches()\n"
        "    worker = importlib.import_module('local_stale_worker')\n"
        f"    svc = Service.deploy(target='local', service_name={service_name!r}, source=worker, worker_count=1)\n"
        "    print('READY', flush=True)\n"
        "    while True:\n"
        "        time.sleep(1.0)\n"
        "\n"
        "if __name__ == '__main__':\n"
        "    main()\n",
        encoding="utf-8",
    )
    env = {
        **os.environ,
        "PYTHONPATH": str((Path(__file__).resolve().parents[1] / "src")),
        "PYCLOUD_LOCAL_IPC_DIR": str(tmp_path / "local-ipc"),
    }
    old_ipc_dir = os.environ.get("PYCLOUD_LOCAL_IPC_DIR")
    os.environ["PYCLOUD_LOCAL_IPC_DIR"] = env["PYCLOUD_LOCAL_IPC_DIR"]
    proc = subprocess.Popen(
        [sys.executable, str(server_script)],
        cwd=str(tmp_path),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        ready = proc.stdout.readline().strip() if proc.stdout is not None else ""
        if ready != "READY":
            stderr = proc.stderr.read() if proc.stderr is not None else ""
            raise AssertionError(f"local stale server did not become ready: stdout={ready!r} stderr={stderr}")
        assert local_service_metadata_path(service_name).exists()
        proc.kill()
        proc.wait(timeout=10)
        assert local_service_metadata_path(service_name).exists()

        monkeypatch = pytest.MonkeyPatch()
        try:
            monkeypatch.syspath_prepend(str(tmp_path))
            importlib.invalidate_caches()
            service = Service.deploy(
                target="local",
                service_name=service_name,
                source=importlib.import_module("local_stale_worker"),
                worker_count=1,
            )
            try:
                assert service.run.sync(value=10) == {"value": 11}
            finally:
                service.close()
        finally:
            monkeypatch.undo()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        if old_ipc_dir is None:
            os.environ.pop("PYCLOUD_LOCAL_IPC_DIR", None)
        else:
            os.environ["PYCLOUD_LOCAL_IPC_DIR"] = old_ipc_dir


def test_service_startup_defaults_to_dynamic_http_bind(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_dynamic_bind_service.py"
    module_path.write_text("def ping():\n    return {'ok': True}\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        service_name="startup-dynamic",
        entry_module="startup_dynamic_bind_service",
        start=False,
    )

    try:
        assert node.service_http_bind == "0.0.0.0:0"
    finally:
        node.close()


def test_service_startup_installs_process_interrupt_shutdown(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_interrupt_service.py"
    module_path.write_text("def ping():\n    return {'ok': True}\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    calls = []

    def _fake_install(self):
        calls.append(self.node_id)

    monkeypatch.setattr(
        "pycloud_parallel.controlplane.node_runtime_base.NodeRuntimeBase.install_interrupt_shutdown_handlers",
        _fake_install,
    )

    node = Service.startup(
        service_name="startup-interrupt",
        entry_module="startup_interrupt_service",
        node_id="startup-interrupt-node",
        start=False,
    )
    try:
        assert calls == ["startup-interrupt-node"]
    finally:
        node.close()


def test_node_runtime_join_timeout_accepts_service_join_options():
    from pycloud_parallel.controlplane.node_runtime_base import NodeRuntimeBase

    node = NodeRuntimeBase(node_id="runtime-join-timeout", service_http_bind="")

    started = time.monotonic()
    result = node.join(
        timeout=0.02,
        poll_interval_sec=0.01,
        end_services_on_interrupt=True,
        end_reason="owner interrupted",
        handle_sigterm=True,
        graceful_timeout_sec=0.01,
    )
    elapsed = time.monotonic() - started

    assert result is None
    assert elapsed < 0.5
    assert not node._closed.is_set()  # noqa: SLF001


def test_node_runtime_join_sigterm_closes_runtime(monkeypatch):
    from pycloud_parallel.controlplane import node_runtime_base as runtime_mod
    from pycloud_parallel.controlplane.node_runtime_base import NodeRuntimeBase

    calls = []
    handlers = {}

    class _ClosedEvent:
        def __init__(self):
            self.closed = False
            self.wait_count = 0

        def is_set(self):
            return self.closed

        def wait(self, timeout=None):
            del timeout
            self.wait_count += 1
            if self.wait_count == 1:
                handler = handlers.get(runtime_mod.signal.SIGTERM)
                assert handler is not None
                handler(runtime_mod.signal.SIGTERM, None)
            return self.closed

        def set(self):
            self.closed = True

    class _Runtime(NodeRuntimeBase):
        def close(self):
            calls.append("close")
            self._closed.set()

    node = _Runtime(node_id="runtime-join-term", service_http_bind="")
    node._closed = _ClosedEvent()  # noqa: SLF001
    monkeypatch.setattr(runtime_mod.signal, "getsignal", lambda sig: handlers.get(sig))
    monkeypatch.setattr(runtime_mod.signal, "signal", lambda sig, handler: handlers.__setitem__(sig, handler))

    result = node.join(
        timeout=1.0,
        poll_interval_sec=0.01,
        end_services_on_interrupt=True,
        end_reason="term stop",
        handle_sigterm=True,
        graceful_timeout_sec=0.1,
    )

    assert result is None
    assert calls == ["close"]


def test_service_startup_same_endpoint_binds_before_infocenter_register(tmp_path, monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    module_path = tmp_path / "startup_same_endpoint_service.py"
    module_path.write_text("def ping():\n    return {'ok': True}\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    events = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_service_routes(self, **kwargs):
            assert kwargs["service_name"] == "startup-same-endpoint"
            return [
                SimpleNamespace(
                    service_name="startup-same-endpoint",
                    service_id="svc-old",
                    status=pb2.SERVICE_STATUS_RUNNING,
                    node_healthy=True,
                    node_id="startup-old",
                    node_instance_id="startup-old",
                    control_addr="",
                    http_base_url="http://127.0.0.1:18081/svc/svc-old",
                )
            ]

    def _fake_infocenter(*_args, **_kwargs):
        return _FakeInfoCenter()

    def _fake_start_gateway(self):
        if not self.service_http_bind:
            return
        events.append("bind")
        self.service_http_base_url = "http://127.0.0.1:18081"

    def _fake_start_registration(self, **_kwargs):
        events.append("register")

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", _fake_infocenter)
    monkeypatch.setattr(
        "pycloud_parallel.controlplane.nodecontrol_state.NodeControlState.start_node_service_gateway",
        _fake_start_gateway,
    )
    monkeypatch.setattr(
        "pycloud_parallel.controlplane.nodecontrol_state.NodeControlState.start_infocenter_registration",
        _fake_start_registration,
    )

    node = Service.startup(
        target="127.0.0.1:50051",
        service_name="startup-same-endpoint",
        entry_module="startup_same_endpoint_service",
        bind="127.0.0.1:18081",
    )
    try:
        assert events == ["bind", "register"]
    finally:
        node.close()


def test_service_startup_different_endpoint_fails_before_bind(tmp_path, monkeypatch):
    from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

    module_path = tmp_path / "startup_other_endpoint_service.py"
    module_path.write_text("def ping():\n    return {'ok': True}\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    events = []

    class _FakeInfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def list_service_routes(self, **_kwargs):
            return [
                SimpleNamespace(
                    service_name="startup-other-endpoint",
                    service_id="svc-old",
                    status=pb2.SERVICE_STATUS_RUNNING,
                    node_healthy=True,
                    node_id="startup-old",
                    node_instance_id="startup-old",
                    control_addr="",
                    http_base_url="http://127.0.0.1:18082/svc/svc-old",
                )
            ]

    monkeypatch.setattr("pycloud_parallel.execution.service_session._infocenter_client", lambda *_args, **_kwargs: _FakeInfoCenter())
    monkeypatch.setattr(
        "pycloud_parallel.controlplane.nodecontrol_state.NodeControlState.start_node_service_gateway",
        lambda self: events.append("bind") if self.service_http_bind else None,
    )
    monkeypatch.setattr(
        "pycloud_parallel.controlplane.nodecontrol_state.NodeControlState.start_infocenter_registration",
        lambda self, **_kwargs: events.append("register"),
    )

    with pytest.raises(RuntimeError, match="different endpoint"):
        Service.startup(
            target="127.0.0.1:50051",
            service_name="startup-other-endpoint",
            entry_module="startup_other_endpoint_service",
            bind="127.0.0.1:18081",
        )

    assert events == []


def test_service_startup_http_gateway_uses_large_accept_backlog(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_backlog_service.py"
    module_path.write_text("def ping():\n    return {'ok': True}\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        service_name="startup-backlog",
        entry_module="startup_backlog_service",
        bind="127.0.0.1:0",
    )
    try:
        server = node._service_http_gateway._server  # noqa: SLF001
        assert server is not None
        assert server.request_queue_size >= 1024
    finally:
        node.close()


def test_service_startup_http_gateway_serves_data_refs(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_http_dataref_service.py"
    module_path.write_text("def ping():\n    return {'ok': True}\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        service_name="startup-http-dataref",
        entry_module="startup_http_dataref_service",
        bind="127.0.0.1:0",
    )
    try:
        from pycloud_parallel.data.ref import DataRef
        from pycloud_parallel.controlplane.discovery_client import DiscoveryServiceClient

        session = next(iter(node._services.values()))  # noqa: SLF001
        source = tmp_path / "payload.txt"
        source.write_text("startup-http-result", encoding="utf-8")
        artifact = node.data_store.store_path(source)
        ref = DataRef(
            ref_id=artifact.object_id,
            storage_id=artifact.object_id,
            logical_type="text",
            format=artifact.format,
            size_bytes=artifact.size_bytes,
            materialize_as="text",
            locator_kind="service_http",
            locator_token=session.http_base_url,
            node_id=node.node_id,
        )

        with DiscoveryServiceClient("127.0.0.1:1", timeout_sec=1.0) as client:
            assert client.fetch_result_data({"data": ref}) == "startup-http-result"
    finally:
        node.close()


def test_discovery_service_client_uses_method_specific_routes(monkeypatch):
    from datetime import datetime, timezone

    from pycloud_parallel.controlplane.discovery_client import DiscoveryServiceClient
    from pycloud_parallel.controlplane.infocenter_client import InfoCenterServiceRoute

    bad = InfoCenterServiceRoute(
        service_name="svc-method-client",
        service_id="svc-bad",
        status=pb2.SERVICE_STATUS_RUNNING,
        node_instance_id="node-bad",
        node_id="node-bad",
        control_addr="127.0.0.1:50061",
        node_healthy=True,
        worker_count=1,
        alive_workers=1,
        in_flight=0,
        lease_expire_at=datetime.now(timezone.utc),
        http_base_url="http://127.0.0.1:18081/svc/svc-bad",
        method_failures={"bad_func": {"reason": "missing dependency"}},
    )
    good = InfoCenterServiceRoute(
        service_name="svc-method-client",
        service_id="svc-good",
        status=pb2.SERVICE_STATUS_RUNNING,
        node_instance_id="node-good",
        node_id="node-good",
        control_addr="127.0.0.1:50062",
        node_healthy=True,
        worker_count=1,
        alive_workers=1,
        in_flight=0,
        lease_expire_at=datetime.now(timezone.utc),
        http_base_url="http://127.0.0.1:18082/svc/svc-good",
    )

    class _FakeRouteCache:
        def __init__(self, **_kwargs):
            self.routes = [bad, good]
            self.selected_methods = []
            self.refreshed_methods = []

        def start(self):
            return None

        def stop(self):
            return None

        def refresh_for_method(self, service_name, *, method):
            del service_name
            self.refreshed_methods.append(method)
            return [
                route
                for route in self.routes
                if method not in dict(getattr(route, "method_failures", {}) or {})
            ]

        def select_route(self, service_name, *, exclude_service_ids=None, strategy="predicted_busy", method=""):
            del service_name, strategy
            self.selected_methods.append(method)
            excluded = set(exclude_service_ids or ())
            for route in self.refresh_for_method("svc-method-client", method=method):
                if route.service_id not in excluded:
                    return route
            raise RuntimeError("no available route")

        def mark_success(self, route):
            return None

        def mark_failure(self, route, error):
            return None

        def release_route(self, route):
            return None

        def record_call_observation(self, service_name, **kwargs):
            return None

    calls = []

    def _fake_call_route_http(route, **kwargs):
        calls.append((route.service_id, kwargs["method"]))
        return {"ok": True, "data": {"route": route.service_id}}

    fake_cache_holder = {}

    def _fake_cache_factory(**kwargs):
        cache = _FakeRouteCache(**kwargs)
        fake_cache_holder["cache"] = cache
        return cache

    monkeypatch.setattr(
        "pycloud_parallel.controlplane.discovery_client.client_mod._DiscoveryRouteCache",
        _fake_cache_factory,
    )
    monkeypatch.setattr(
        "pycloud_parallel.controlplane.discovery_client.client_mod._call_route_http",
        _fake_call_route_http,
    )
    monkeypatch.setattr(
        "pycloud_parallel.controlplane.discovery_client.client_mod._prepare_remote_call_payload",
        lambda _clients, payload, **_kwargs: dict(payload or {}),
    )

    with DiscoveryServiceClient("127.0.0.1:50051", timeout_sec=1.0) as client:
        resp = client.call(service_name="svc-method-client", method="bad_func", payload={})

    assert resp["data"]["route"] == "svc-good"
    assert calls == [("svc-good", "bad_func")]
    assert fake_cache_holder["cache"].selected_methods == ["bad_func"]


def test_service_startup_registers_infocenter_when_target_is_set(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_registered_service.py"
    module_path.write_text("def ping():\n    return {'ok': True}\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    calls = []

    def _fake_start_infocenter_registration(self, **kwargs):
        calls.append(kwargs)

    monkeypatch.setattr(
        "pycloud_parallel.controlplane.nodecontrol_state.NodeControlState.start_infocenter_registration",
        _fake_start_infocenter_registration,
    )

    node = Service.startup(
        target="127.0.0.1:50051",
        service_name="startup-registered",
        entry_module="startup_registered_service",
        worker_count=3,
        policy_id="trusted_internal",
        start=False,
    )

    try:
        assert node.service_worker_capacity == 3
        session = next(iter(node._services.values()))  # noqa: SLF001
        assert session.policy_id == "trusted_internal"
        assert not node._startup_services  # noqa: SLF001
        assert calls == [
                {
                    "infocenter_target": "127.0.0.1:50051",
                    "control_addr": "",
                    "queue_capacity": 0,
                    "tags": None,
                    "version": "",
                    "metadata": {
                        "service_name": "startup-registered",
                        "entry_module": "startup_registered_service",
                },
                "heartbeat_sec": 10,
                "rpc_timeout_sec": 5.0,
            }
        ]
        assert node.close_on_registration_lost is False
    finally:
        node.close()


def test_service_startup_update_globals_uses_process_service_path(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_globals_service.py"
    module_path.write_text(
        "cfg = None\n"
        "def read_cfg():\n"
        "    return cfg\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        service_name="startup-globals",
        entry_module="startup_globals_service",
        export_methods=("read_cfg",),
        managed_global_names=("cfg",),
        start=False,
    )

    try:
        session = next(iter(node._services.values()))  # noqa: SLF001
        code, body = node._invoke_local_startup_service(  # noqa: SLF001
            "read_cfg",
            {},
            timeout_sec=5.0,
            serialization_mode="legacy_v1",
            stream_response=False,
        )
        assert code == 200
        assert body["data"] == {}

        first_digest = node.update_globals({"cfg": {"value": 42}})
        code, body = node._invoke_local_startup_service(  # noqa: SLF001
            "read_cfg",
            {},
            timeout_sec=5.0,
            serialization_mode="legacy_v1",
            stream_response=False,
        )
        assert code == 200
        assert body["data"] == {"value": 42}
        assert first_digest
        assert session.managed_globals_digest == first_digest
        assert node.globals_digests == {session.service_id: first_digest}
    finally:
        node.close()


def test_service_startup_update_globals_applies_to_worker_module(tmp_path, monkeypatch):
    module_path = tmp_path / "startup_globals_recreate_service.py"
    module_path.write_text(
        "cfg = None\n"
        "def read_cfg():\n"
        "    return cfg\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()

    node = Service.startup(
        service_name="startup-globals-recreate",
        entry_module="startup_globals_recreate_service",
        export_methods=("read_cfg",),
        managed_global_names=("cfg",),
        start=False,
    )

    try:
        session = next(iter(node._services.values()))  # noqa: SLF001

        digest = node.update_globals({"cfg": {"value": 43}})
        code, body = node._invoke_local_startup_service(  # noqa: SLF001
            "read_cfg",
            {},
            timeout_sec=5.0,
            serialization_mode="legacy_v1",
            stream_response=False,
        )

        assert digest
        assert code == 200
        assert body["data"] == {"value": 43}
        assert session.managed_globals_digest == digest
    finally:
        node.close()


def test_connected_service_async_calls_are_gated():
    from pycloud_parallel.execution.service_session import _ConnectedService

    service = _ConnectedService.__new__(_ConnectedService)
    service._async_call_gate = None
    service._async_call_gate_loop = None
    service._async_call_gate_capacity = 0
    service._default_max_in_flight = lambda: 2
    active = 0
    max_active = 0
    lock = threading.Lock()

    def _call_balanced(method, payload, **kwargs):
        nonlocal active, max_active
        del method, payload, kwargs
        with lock:
            active += 1
            max_active = max(max_active, active)
        try:
            time.sleep(0.05)
            return "node-1", {"ok": True}
        finally:
            with lock:
                active -= 1

    service.call_balanced = _call_balanced

    async def _run():
        await asyncio.gather(
            *[
                service.acall_balanced("run", {}, timeout_sec=1.0, refresh_status=False)
                for _ in range(8)
            ]
        )

    asyncio.run(_run())
    assert max_active == 2


def test_connected_service_does_not_expose_owner_update_globals():
    from pycloud_parallel.execution.service_session import _ConnectedService

    service = _ConnectedService.__new__(_ConnectedService)
    service._discovered_methods = ["update_globals"]

    with pytest.raises(AttributeError, match="only available on owner service handles"):
        _ = service.update_globals


class TestCallProxy:
    """测试 _CallProxy 类。"""

    def test_repr(self):
        """测试 __repr__ 方法。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group)

        assert "square" in repr(proxy)

    def test_method_property(self):
        """测试 method 属性。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("fibonacci", mock_group)

        assert proxy.method == "fibonacci"

    def test_sync_property(self):
        """测试 sync 属性。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy, _SyncCallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group)

        sync_proxy = proxy.sync

        assert isinstance(sync_proxy, _SyncCallProxy)
        assert sync_proxy._method == "square"

    def test_broadcast_property(self):
        """测试 broadcast 属性。"""
        from pycloud_parallel.execution.call_proxy import _BroadcastProxy, _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group)

        broadcast_proxy = proxy.broadcast

        assert isinstance(broadcast_proxy, _BroadcastProxy)
        assert broadcast_proxy._method == "square"

    def test_with_options(self):
        """测试 with_options 方法。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group, timeout_sec=60.0)

        new_proxy = proxy.with_options(timeout_sec=30.0, strategy="round_robin")

        assert new_proxy._timeout_sec == 30.0
        assert new_proxy._strategy == "round_robin"
        assert new_proxy._method == "square"

    def test_with_options_accepts_service_latency_profile(self):
        """测试 with_options 支持显式 service profile 名称。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group, timeout_sec=60.0)

        new_proxy = proxy.with_options(strategy="service_latency_first")

        assert new_proxy._strategy == "service_latency_first"

    def test_map_delegates_to_group_batch_map(self):
        """测试 map 会委托给 group.map_calls。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        mock_group.map_calls = MagicMock(return_value=[{"value": 1}, {"value": 4}])
        proxy = _CallProxy("square", mock_group)

        result = proxy.map([1, 2], arg_name="x")

        assert result == [{"value": 1}, {"value": 4}]
        mock_group.map_calls.assert_called_once()

    def test_amap_delegates_to_group_async_batch_map(self):
        """测试 amap 会委托给 group.amap_calls。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = AsyncMock()
        mock_group.amap_calls = AsyncMock(return_value=[{"value": 1}, {"value": 4}])
        proxy = _CallProxy("square", mock_group)

        async def _run():
            return await proxy.amap([1, 2], arg_name="x")

        result = asyncio.run(_run())

        assert result == [{"value": 1}, {"value": 4}]
        mock_group.amap_calls.assert_awaited_once()

    def test_map_values_alias_delegates_to_map(self):
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group)
        proxy.map = MagicMock(return_value=[{"value": 1}])

        assert proxy.map_values([1], arg_name="x") == [{"value": 1}]
        proxy.map.assert_called_once_with([1], arg_name="x", timeout_sec=30.0)

    def test_amap_values_alias_delegates_to_amap(self):
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group)
        proxy.amap = AsyncMock(return_value=[{"value": 1}])

        async def _run():
            return await proxy.amap_values([1], arg_name="x")

        assert asyncio.run(_run()) == [{"value": 1}]
        proxy.amap.assert_awaited_once_with([1], arg_name="x", timeout_sec=30.0)

    def test_unordered_returns_stream_object(self):
        """测试 unordered 返回同步可迭代流对象。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group)

        stream = proxy.unordered([{"x": 1}, {"x": 2}], max_in_flight=2)

        assert hasattr(stream, "__iter__")
        assert not hasattr(stream, "__aiter__")

    def test_aunordered_returns_async_iterable_stream_object(self):
        """测试 aunordered 返回异步可迭代流对象。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group)

        stream = proxy.aunordered([{"x": 1}, {"x": 2}], max_in_flight=2)

        assert hasattr(stream, "__aiter__")
        assert not hasattr(stream, "__iter__")

    def test_iter_items_returns_sync_iterable_stream_object(self):
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group)

        stream = proxy.iter_items([{"x": 1}, {"x": 2}], max_in_flight=2)

        assert hasattr(stream, "__iter__")
        assert not hasattr(stream, "__aiter__")

    def test_aiter_items_returns_async_iterable_stream_object(self):
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        proxy = _CallProxy("square", mock_group)

        stream = proxy.aiter_items([{"x": 1}, {"x": 2}], max_in_flight=2)

        assert hasattr(stream, "__aiter__")
        assert not hasattr(stream, "__iter__")

    def test_collect_items_delegates_to_group_collect_item_calls(self):
        from pycloud_parallel.execution.base import ExecutionItem
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        mock_group.collect_item_calls = MagicMock(return_value=[ExecutionItem(index=0, ok=True, result={"value": 1})])
        proxy = _CallProxy("square", mock_group)

        result = proxy.collect_items([{"x": 1}])

        assert len(result) == 1
        assert result[0].result == {"value": 1}
        mock_group.collect_item_calls.assert_called_once()

    def test_collect_items_forwards_progress_to_group(self):
        from pycloud_parallel.execution.base import ExecutionItem
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        mock_group.collect_item_calls = MagicMock(return_value=[ExecutionItem(index=0, ok=True, result={"value": 1})])
        proxy = _CallProxy("square", mock_group)
        callback = lambda event: None

        proxy.collect_items([{"x": 1}], progress=callback, progress_interval_sec=0.5)

        assert mock_group.collect_item_calls.call_args.kwargs["progress"] is callback
        assert mock_group.collect_item_calls.call_args.kwargs["progress_interval_sec"] == 0.5

    def test_map_uses_dynamic_default_max_in_flight_when_not_explicit(self):
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        mock_group.map_calls = MagicMock(return_value=[{"value": 1}, {"value": 4}])
        proxy = _CallProxy("square", mock_group)

        result = proxy.map([1, 2], arg_name="x")

        assert result == [{"value": 1}, {"value": 4}]
        assert mock_group.map_calls.call_args.kwargs["max_in_flight"] is None

    def test_map_forwards_progress_to_group(self):
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        mock_group.map_calls = MagicMock(return_value=[{"value": 1}])
        proxy = _CallProxy("square", mock_group)
        callback = lambda event: None

        proxy.map([1], arg_name="x", progress=callback, progress_interval_sec=0.25)

        assert mock_group.map_calls.call_args.kwargs["progress"] is callback
        assert mock_group.map_calls.call_args.kwargs["progress_interval_sec"] == 0.25

    def test_map_keeps_non_option_progress_as_payload_field(self):
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = MagicMock()
        mock_group.map_calls = MagicMock(return_value=[{"value": 1}])
        proxy = _CallProxy("square", mock_group)

        proxy.map([1], arg_name="x", progress="business-progress")

        assert mock_group.map_calls.call_args.args[1] == [{"x": 1, "progress": "business-progress"}]
        assert "progress" not in mock_group.map_calls.call_args.kwargs

    def test_acollect_items_delegates_to_group_acollect_item_calls(self):
        from pycloud_parallel.execution.base import ExecutionItem
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = AsyncMock()
        mock_group.acollect_item_calls = AsyncMock(return_value=[ExecutionItem(index=0, ok=True, result={"value": 1})])
        proxy = _CallProxy("square", mock_group)

        async def _run():
            return await proxy.acollect_items([{"x": 1}])

        result = asyncio.run(_run())

        assert len(result) == 1
        assert result[0].result == {"value": 1}
        mock_group.acollect_item_calls.assert_awaited_once()


def test_service_iter_item_calls_uses_group_dynamic_default_max_in_flight():
    from pycloud_parallel.execution.service_session import _service_iter_item_calls

    class _Group:
        def _default_max_in_flight(self):
            return 3

        def call_balanced(self, method, payload, *, timeout_sec, strategy, refresh_status):  # noqa: ARG002
            return "node-1", {"data": payload}

    items = list(
        _service_iter_item_calls(
            _Group(),
            method="square",
            payloads=[{"x": 1}, {"x": 2}, {"x": 3}, {"x": 4}],
            timeout_sec=30.0,
            strategy="predicted_busy",
            refresh_status=True,
            max_in_flight=None,
        )
    )

    assert len(items) == 4


def test_service_iter_item_calls_reports_callback_progress():
    from pycloud_parallel.execution.service_session import _service_iter_item_calls

    events = []

    class _Group:
        def call_balanced(self, method, payload, *, timeout_sec, strategy, refresh_status):  # noqa: ARG002
            return "node-1", {"data": payload}

    items = list(
        _service_iter_item_calls(
            _Group(),
            method="square",
            payloads=[{"x": 1}, {"x": 2}],
            timeout_sec=30.0,
            strategy="predicted_busy",
            refresh_status=True,
            max_in_flight=1,
            progress=events.append,
        )
    )

    assert [item.ok for item in items] == [True, True]
    assert events[0].phase == "running"
    assert events[-1].phase == "done"
    assert events[-1].total == 2
    assert events[-1].completed == 2
    assert events[-1].succeeded == 2


def test_service_iter_item_calls_submits_streaming_window_only():
    from pycloud_parallel.execution.service_session import _service_iter_item_calls

    produced = []
    started = []
    release = threading.Event()

    def _payloads():
        for idx in range(5):
            produced.append(idx)
            yield {"x": idx}

    class _Group:
        def call_balanced(self, method, payload, *, timeout_sec, strategy, refresh_status):  # noqa: ARG002
            started.append(int(payload["x"]))
            release.wait(timeout=5.0)
            return "node-1", {"data": payload}

    iterator = _service_iter_item_calls(
        _Group(),
        method="square",
        payloads=_payloads(),
        timeout_sec=30.0,
        strategy="predicted_busy",
        refresh_status=True,
        max_in_flight=2,
    )
    results = []
    thread = threading.Thread(target=lambda: results.append(next(iterator)), daemon=True)
    thread.start()
    deadline = time.time() + 2.0
    while len(started) < 2 and time.time() < deadline:
        time.sleep(0.01)

    assert produced == [0, 1]
    release.set()
    thread.join(timeout=2.0)
    assert len(results) == 1
    assert produced == [0, 1]

    def test_async_call(self):
        """测试异步调用。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = AsyncMock()
        mock_group.acall_balanced = AsyncMock(return_value=("node1", {"data": {"result": 49}}))
        proxy = _CallProxy("square", mock_group)

        async def test():
            result = await proxy(x=7)
            # resp.get("data", resp) 返回 {"result": 49}
            assert result == {"result": 49}
            mock_group.acall_balanced.assert_called_once_with(
                "square",
                {"x": 7},
                timeout_sec=60.0,
                strategy="predicted_busy",
                refresh_status=True,
            )

        asyncio.run(test())

    def test_await_syntax(self):
        """测试 await 语法。"""
        from pycloud_parallel.execution.call_proxy import _CallProxy

        mock_group = AsyncMock()
        mock_group.acall_balanced = AsyncMock(return_value=("node1", {"data": {"y": 100}}))
        proxy = _CallProxy("square", mock_group)

        async def test():
            result = await proxy(x=10)
            assert result == {"y": 100}

        asyncio.run(test())


class TestSyncCallProxy:
    """测试 _SyncCallProxy 类。"""

    def test_repr(self):
        """测试 __repr__ 方法。"""
        from pycloud_parallel.execution.call_proxy import _SyncCallProxy

        mock_group = MagicMock()
        proxy = _SyncCallProxy("square", mock_group)

        assert "square" in repr(proxy)

    def test_sync_call(self):
        """测试同步调用。"""
        from pycloud_parallel.execution.call_proxy import _SyncCallProxy

        mock_group = MagicMock()
        mock_group.call_balanced = MagicMock(return_value=("node1", {"data": {"result": 64}}))
        proxy = _SyncCallProxy("square", mock_group)

        result = proxy(x=8)

        assert result == {"result": 64}
        mock_group.call_balanced.assert_called_once()


class TestBroadcastProxy:
    """测试 _BroadcastProxy 类。"""

    def test_repr(self):
        """测试 __repr__ 方法。"""
        from pycloud_parallel.execution.call_proxy import _BroadcastProxy

        mock_group = MagicMock()
        proxy = _BroadcastProxy("square", mock_group)

        assert "square" in repr(proxy)

    def test_async_broadcast(self):
        """测试异步广播调用。"""
        from pycloud_parallel.execution.call_proxy import _BroadcastProxy

        mock_group = AsyncMock()
        mock_results = [
            ("node1", {"data": {"result": 49}}, None),
            ("node2", {"data": {"result": 49}}, None),
        ]
        mock_group.acall_all = AsyncMock(return_value=mock_results)
        proxy = _BroadcastProxy("square", mock_group)

        async def test():
            results = await proxy(x=7)
            assert len(results) == 2
            assert results[0][1] == {"result": 49}

        asyncio.run(test())


class TestOwnerServiceFacade:
    """测试 V1 owner service facade。"""

    def test_legacy_deploy_from_bytes_facade_removed(self):
        from pycloud_parallel import Service as OwnerServiceFacade

        assert not hasattr(OwnerServiceFacade, "deploy_from_bytes")

    def test_deploy_forwards_replace_changed_code_option(self):
        from pycloud_parallel import Service as OwnerServiceFacade

        sentinel = object()
        with patch("pycloud_parallel.execution.service_session.Service._deploy_from_infocenter", return_value=sentinel) as mocked:
            result = OwnerServiceFacade.deploy(
                target="127.0.0.1:50051",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                service_name="demo-service",
                replace_existing_if_code_changed=False,
            )

        assert result is sentinel
        assert mocked.call_args.kwargs["replace_existing_if_code_changed"] is False

    def test_service_session_cache_lock_rejects_second_local_owner(self, tmp_path):
        """测试同一个 session cache 文件不能被第二个本地 deploy 进程持有。"""
        from pycloud_parallel.execution.service_session import _ServiceSessionFileLock

        path = tmp_path / "owner" / "svc.json"
        first = _ServiceSessionFileLock(path).acquire()
        try:
            with pytest.raises(RuntimeError, match="already holds cache lock|already active"):
                _ServiceSessionFileLock(path).acquire()
        finally:
            first.close()

        second = _ServiceSessionFileLock(path).acquire()
        second.close()

    def test_getattr_creates_proxy(self):
        """测试 __getattr__ 创建代理。"""
        from pycloud_parallel import Service as OwnerServiceFacade
        from pycloud_parallel.execution.call_proxy import _CallProxy
        from unittest.mock import MagicMock

        # 模拟有方法的 session
        mock_session = MagicMock()
        mock_method_info = MagicMock()
        mock_method_info.method = "square"
        mock_session.list_methods.return_value = [mock_method_info]

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="test-service",
            sessions={"node1": mock_session},
            nodes={"node1": MagicMock()},
        )
        group._discovered_methods = None

        proxy = group.square

        assert isinstance(proxy, _CallProxy)
        assert proxy._method == "square"
        assert proxy._strategy == "predicted_busy"

    def test_getattr_with_empty_methods_raises(self):
        """测试当方法列表为空时，访问任何方法都应该报错。"""
        from pycloud_parallel import Service as OwnerServiceFacade
        from unittest.mock import MagicMock

        # 模拟返回空方法列表的 session
        mock_session = MagicMock()
        mock_session.list_methods.return_value = []

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="test-service",
            sessions={"node1": mock_session},
            nodes={"node1": MagicMock()},
        )
        group._discovered_methods = None

        # 当列表为空时，访问任何方法都应该报错
        with pytest.raises(AttributeError, match="has no method 'square'"):
            _ = group.square

    def test_getattr_with_discovered_methods(self):
        """测试已发现方法时的 __getattr__。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="test-service",
            sessions={},
            nodes={},
        )
        group._discovered_methods = ["square", "fibonacci"]

        proxy = group.square
        assert proxy._method == "square"

    def test_getattr_unknown_method_raises(self):
        """测试访问已知列表中不存在的方法时抛出异常。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="test-service",
            sessions={},
            nodes={},
        )
        # 设置已知的非空方法列表
        group._discovered_methods = ["square", "fibonacci"]

        # 当列表非空且包含已知方法时，访问未知方法应该报错
        with pytest.raises(AttributeError, match="has no method 'unknown'"):
            _ = group.unknown

    def test_getattr_private_raises(self):
        """测试访问私有属性时抛出异常。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="test-service",
            sessions={},
            nodes={},
        )

        with pytest.raises(AttributeError):
            _ = group._private

    def test_methods_property(self):
        """测试 methods 属性。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="test-service",
            sessions={},
            nodes={},
        )
        group._discovered_methods = ["square", "fibonacci"]

        assert group.methods == ["square", "fibonacci"]

    def test_repr(self):
        """测试 __repr__ 方法。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="compute-service",
            sessions={"node1": MagicMock()},
            nodes={"node1": MagicMock()},
        )
        group._discovered_methods = ["square", "fibonacci"]

        repr_str = repr(group)

        assert "compute-service" in repr_str
        assert "square" in repr_str

    def test_repr_not_discovered(self):
        """测试未发现方法时的 __repr__。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="compute-service",
            sessions={},
            nodes={},
        )
        group._discovered_methods = None

        repr_str = repr(group)

        assert "compute-service" in repr_str

    def test_async_call_interface(self):
        """测试异步 call 接口。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="test-service",
            sessions={},
            nodes={},
        )
        group.acall_balanced = AsyncMock(return_value=("node1", {"data": {"result": 100}}))

        async def test():
            result = await group.call("square", x=10)
            assert result == {"result": 100}

        asyncio.run(test())

    def test_sync_call_interface(self):
        """测试同步 call_sync 接口。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="test-service",
            sessions={},
            nodes={},
        )
        group.call_balanced = MagicMock(return_value=("node1", {"data": {"result": 100}}))

        result = group.call_sync("square", x=10)
        assert result == {"result": 100}

    def test_deploy_from_infocenter_emits_message_when_no_nodes(self, capsys):
        from pycloud_parallel.execution.service_session import Service

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), []),
        ):
            with pytest.raises(RuntimeError, match="no available nodes from InfoCenter"):
                Service._deploy_from_infocenter(
                    infocenter_target="127.0.0.1:50051",
                    owner_client_id="owner-demo",
                    service_name="demo-service",
                    source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                    entry_module="demo_service",
                    entry_callable="run",
                )

        err = capsys.readouterr().err
        assert "[Service] deploy start" in err
        assert "[Service] deploy failed: no available nodes" in err
        assert "127.0.0.1:50051" in err

    def test_deploy_from_infocenter_emits_success_message(self, tmp_path, capsys):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        fake_node = SimpleNamespace(
            node_id="node-1",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **_kwargs):
                return SimpleNamespace(
                    service_id="svc-1",
                    service_token="token-1",
                    http_base_url="http://127.0.0.1:18081/svc/svc-1",
                heartbeat_timeout_sec=30,
                worker_count=1,
                status=pb2.SERVICE_STATUS_RUNNING,
                heartbeat=lambda **_kwargs: SimpleNamespace(ok=True, accepted=True),
            )

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), [fake_node]),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-service",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                entry_module="demo_service",
                entry_callable="run",
                session_cache_dir=str(tmp_path),
            )

        err = capsys.readouterr().err
        assert "[Service] deploy start" in err
        assert "[Service] deploy success service_name=demo-service routes=" in err
        assert "node-1/node-1@127.0.0.1:50061(service_id=svc-1, http=http://127.0.0.1:18081/svc/svc-1)" in err
        for client in group._clients.values():  # noqa: SLF001
            client.close()

    def test_deploy_heartbeats_fast_replica_while_other_create_is_still_running(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        node_a = SimpleNamespace(
            node_id="node-a",
            node_instance_id="node-a-inst",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        node_b = SimpleNamespace(
            node_id="node-b",
            node_instance_id="node-b-inst",
            control_addr="127.0.0.1:50062",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        slow_create_started = threading.Event()
        release_slow_create = threading.Event()
        fast_heartbeat_before_slow_release = threading.Event()
        create_wait_ready = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **_kwargs):
                create_wait_ready.append(_kwargs.get("wait_ready", True))
                if self.target.endswith(":50062"):
                    slow_create_started.set()
                    assert release_slow_create.wait(timeout=5.0)
                suffix = self.target.rsplit(":", 1)[-1]
                from pycloud_parallel.controlplane.replica_client import ServiceSessionClient

                return ServiceSessionClient(
                    _client=self,
                    owner_client_id=_kwargs.get("owner_client_id", ""),
                    service_id=f"svc-{suffix}",
                    service_token=f"token-{suffix}",
                    code_version="sha256:test",
                    http_base_url=f"http://{self.target}/svc/svc-{suffix}",
                    heartbeat_timeout_sec=max(1, int(_kwargs.get("heartbeat_timeout_sec", 30) or 30)),
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                if kwargs.get("service_id") == "svc-50061" and slow_create_started.is_set() and not release_slow_create.is_set():
                    fast_heartbeat_before_slow_release.set()
                return SimpleNamespace(
                    ok=True,
                    accepted=True,
                    status=pb2.SERVICE_STATUS_RUNNING,
                    next_heartbeat_in_sec=15,
                    service_id=kwargs.get("service_id", ""),
                )

            def close(self) -> None:
                return None

        try:
            with patch(
                "pycloud_parallel.execution.service_session._retry_infocenter_request",
                return_value=((), [node_a, node_b]),
            ), patch(
                "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
                _FakeNodeControlClient,
            ), patch.object(
                Service,
                "_persist_session_cache",
                lambda self: None,
            ):
                result_holder = {}
                error_holder = {}

                def _deploy():
                    try:
                        result_holder["group"] = Service._deploy_from_infocenter(
                            infocenter_target="127.0.0.1:50051",
                            owner_client_id="owner-demo",
                            service_name="demo-slow-create",
                            source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                            entry_module="demo_service",
                            entry_callable="run",
                            node_count=2,
                            min_success_nodes=2,
                            heartbeat_timeout_sec=1,
                            session_cache_dir=str(tmp_path),
                        )
                    except Exception as exc:  # pragma: no cover - surfaced below
                        error_holder["error"] = exc

                thread = threading.Thread(target=_deploy)
                thread.start()
                assert slow_create_started.wait(timeout=2.0)
                assert fast_heartbeat_before_slow_release.wait(timeout=3.0)
                release_slow_create.set()
                thread.join(timeout=3.0)
                assert not thread.is_alive()
                assert error_holder == {}
                group = result_holder["group"]
        finally:
            release_slow_create.set()

        try:
            assert sorted(group.sessions) == ["node-a-inst", "node-b-inst"]
            assert sorted(create_wait_ready) == [True, True]
        finally:
            for client in group._clients.values():  # noqa: SLF001
                client.close()

    def test_deploy_create_with_terminal_initial_heartbeat_does_not_count_as_success(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        node = SimpleNamespace(
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        ended = []
        closed = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.closed = False

            def create_service_from_bytes(self, **_kwargs):
                from pycloud_parallel.controlplane.replica_client import ServiceSessionClient

                return ServiceSessionClient(
                    _client=self,
                    owner_client_id=_kwargs.get("owner_client_id", ""),
                    service_id="svc-stopped",
                    service_token="token-stopped",
                    code_version="sha256:test",
                    http_base_url="http://127.0.0.1:18081/svc/svc-stopped",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **_kwargs):
                raise RuntimeError("service is stopped")

            def end_service(self, **kwargs):
                ended.append(dict(kwargs))
                return SimpleNamespace(status=pb2.SERVICE_STATUS_STOPPED)

            def close(self) -> None:
                self.closed = True
                closed.append(self.target)

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), [node]),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            with pytest.raises(RuntimeError, match="success nodes=0"):
                Service._deploy_from_infocenter(
                    infocenter_target="127.0.0.1:50051",
                    owner_client_id="owner-demo",
                    service_name="demo-terminal-heartbeat",
                    source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                    entry_module="demo_service",
                    entry_callable="run",
                    min_success_nodes=1,
                    session_cache_dir=str(tmp_path),
                )

        assert [item["service_id"] for item in ended] == ["svc-stopped"]
        assert closed == []

    def test_deploying_service_does_not_submit_compensation(self):
        from pycloud_parallel.execution.service_session import Service

        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-deploying",
            sessions={},
            nodes={},
            _deploying=True,
        )

        with patch.object(group, "_submit_compensation_attempt") as mocked_submit:
            submitted = group._maybe_submit_compensation_after_tick(  # noqa: SLF001
                {"node_count": 1},
                resource_name="demo-deploying",
            )

        assert submitted is False
        mocked_submit.assert_not_called()

    def test_deploy_same_code_without_token_cache_redeploys_fresh(self, tmp_path, capsys):
        from datetime import datetime, timezone, timedelta

        from pycloud_parallel.controlplane.infocenter_client import InfoCenterServiceRoute
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.execution.support import _artifact_code_version
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        source = b"def run(**_kwargs):\n    return {'ok': True}\n"
        code_version = _artifact_code_version(
            source,
            runtime="py3",
            entry_module="demo_service",
            entry_callable="run",
            package_format="py",
            export_mode="all",
            export_methods=[],
        )
        node = SimpleNamespace(
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            accept_service_deploy=True,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        route = InfoCenterServiceRoute(
            service_name="demo-service",
            service_id="svc-old",
            status=pb2.SERVICE_STATUS_RUNNING,
            node_instance_id="node-1-inst",
            node_id="node-1",
            control_addr="127.0.0.1:50061",
            node_healthy=True,
            worker_count=1,
            alive_workers=1,
            in_flight=0,
            lease_expire_at=datetime.now(timezone.utc) + timedelta(seconds=30),
            http_base_url="http://127.0.0.1:18081/svc/svc-old",
            owner_client_id="owner-demo",
            code_version=code_version,
            policy_id="default_safe",
        )
        created = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def get_service_status(self, *, service_id: str):
                assert service_id == "svc-old"
                return SimpleNamespace(
                    service_name="demo-service",
                    service_id="svc-old",
                    status=pb2.SERVICE_STATUS_RUNNING,
                    owner_client_id="owner-demo",
                    code_version=code_version,
                    policy_id="default_safe",
                    worker_count=1,
                    alive_workers=1,
                    in_flight=0,
                    http_base_url="http://127.0.0.1:18081/svc/svc-old",
                    created_at=0,
                    last_heartbeat_at=0,
                    lease_expire_at=0,
                )

            def create_service_from_bytes(self, **_kwargs):
                created.append(True)
                return SimpleNamespace(
                    service_id="svc-new",
                    service_token="token-new",
                    http_base_url="http://127.0.0.1:18081/svc/svc-new",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                    heartbeat=lambda **_kwargs: SimpleNamespace(ok=True, accepted=True),
                )

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=([route], [node]),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-service",
                source=source,
                entry_module="demo_service",
                entry_callable="run",
                session_cache_dir=str(tmp_path),
            )

        assert created == [True]
        assert list(group.sessions.values())[0].service_id == "svc-new"
        assert "no reusable local token cache" in capsys.readouterr().err
        for client in group._clients.values():  # noqa: SLF001
            client.close()

    def test_deploy_changed_code_without_token_cache_redeploys_fresh(self, tmp_path, capsys):
        from datetime import datetime, timezone, timedelta

        from pycloud_parallel.controlplane.infocenter_client import InfoCenterServiceRoute
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.execution.support import _artifact_code_version
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        old_source = b"def run(**_kwargs):\n    return {'version': 1}\n"
        new_source = b"def run(**_kwargs):\n    return {'version': 2}\n"
        old_code_version = _artifact_code_version(
            old_source,
            runtime="py3",
            entry_module="demo_service",
            entry_callable="run",
            package_format="py",
            export_mode="all",
            export_methods=[],
        )
        node = SimpleNamespace(
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            accept_service_deploy=True,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        route = InfoCenterServiceRoute(
            service_name="demo-service",
            service_id="svc-old",
            status=pb2.SERVICE_STATUS_RUNNING,
            node_instance_id="node-1-inst",
            node_id="node-1",
            control_addr="127.0.0.1:50061",
            node_healthy=True,
            worker_count=1,
            alive_workers=1,
            in_flight=0,
            lease_expire_at=datetime.now(timezone.utc) + timedelta(seconds=30),
            http_base_url="http://127.0.0.1:18081/svc/svc-old",
            owner_client_id="owner-demo",
            code_version=old_code_version,
            policy_id="default_safe",
        )
        created = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def get_service_status(self, *, service_id: str):
                assert service_id == "svc-old"
                return SimpleNamespace(
                    service_name="demo-service",
                    service_id="svc-old",
                    status=pb2.SERVICE_STATUS_RUNNING,
                    owner_client_id="owner-demo",
                    code_version=old_code_version,
                    policy_id="default_safe",
                    worker_count=1,
                    alive_workers=1,
                    in_flight=0,
                    http_base_url="http://127.0.0.1:18081/svc/svc-old",
                    created_at=0,
                    last_heartbeat_at=0,
                    lease_expire_at=0,
                )

            def create_service_from_bytes(self, **kwargs):
                created.append(kwargs.get("blob"))
                return SimpleNamespace(
                    service_id="svc-new",
                    service_token="token-new",
                    http_base_url="http://127.0.0.1:18081/svc/svc-new",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                    heartbeat=lambda **_kwargs: SimpleNamespace(ok=True, accepted=True),
                )

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=([route], [node]),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-service",
                source=new_source,
                entry_module="demo_service",
                entry_callable="run",
                session_cache_dir=str(tmp_path),
            )

        assert created == [new_source]
        assert list(group.sessions.values())[0].service_id == "svc-new"
        assert "changed-code service has no reusable local token cache" in capsys.readouterr().err
        for client in group._clients.values():  # noqa: SLF001
            client.close()

    def test_deploy_from_infocenter_filters_nodes_that_do_not_accept_service_deploy(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        deploy_node = SimpleNamespace(
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            accept_service_deploy=True,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        job_node = SimpleNamespace(
            node_id="job-orchestrator-01",
            node_instance_id="job-orchestrator-01-inst",
            control_addr="",
            healthy=True,
            schedulable=True,
            drain=False,
            accept_service_deploy=False,
            service_worker_available=0,
            capacity=1,
            queued=0,
            python_version="py3.11",
        )
        targets = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec
                targets.append(target)

            def create_service_from_bytes(self, **_kwargs):
                return SimpleNamespace(
                    service_id="svc-1",
                    service_token="token-1",
                    http_base_url="http://127.0.0.1:18081/svc/svc-1",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), [deploy_node, job_node]),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-service",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                entry_module="demo_service",
                entry_callable="run",
                node_count=2,
                session_cache_dir=str(tmp_path),
            )

        assert targets == ["127.0.0.1:50061"]
        assert list(group.nodes.keys()) == ["node-1-inst"]
        for client in group._clients.values():  # noqa: SLF001
            client.close()

    def test_deploy_from_infocenter_auto_keeps_duplicate_node_ids_by_instance(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        nodes = [
            SimpleNamespace(
                node_id="node-1",
                node_instance_id="node-1-a",
                control_addr="127.0.0.1:50061",
                healthy=True,
                schedulable=True,
                drain=False,
                accept_service_deploy=True,
                service_worker_available=2,
                capacity=2,
                queued=0,
                python_version="py3.11",
            ),
            SimpleNamespace(
                node_id="node-1",
                node_instance_id="node-1-b",
                control_addr="127.0.0.1:50062",
                healthy=True,
                schedulable=True,
                drain=False,
                accept_service_deploy=True,
                service_worker_available=2,
                capacity=2,
                queued=0,
                python_version="py3.11",
            ),
        ]
        targets = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec
                targets.append(target)

            def create_service_from_bytes(self, **_kwargs):
                return SimpleNamespace(
                    service_id=f"svc-{self.target.rsplit(':', 1)[-1]}",
                    service_token="token",
                    http_base_url=f"http://{self.target}/svc/demo",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), nodes),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-service",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                entry_module="demo_service",
                entry_callable="run",
                node_count=2,
                min_success_nodes=2,
                allow_partial=False,
                session_cache_dir=str(tmp_path),
            )

        assert targets == ["127.0.0.1:50061", "127.0.0.1:50062"]
        assert list(group.nodes.keys()) == ["node-1-a", "node-1-b"]
        for client in group._clients.values():  # noqa: SLF001
            client.close()

    def test_deploy_from_infocenter_retries_alternate_node_for_required_node_count(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        nodes = [
            SimpleNamespace(
                node_id="node-bad",
                node_instance_id="node-bad-inst",
                control_addr="127.0.0.1:50061",
                healthy=True,
                schedulable=True,
                drain=False,
                accept_service_deploy=True,
                service_worker_available=2,
                capacity=2,
                queued=0,
                python_version="py3.11",
            ),
            SimpleNamespace(
                node_id="node-good",
                node_instance_id="node-good-inst",
                control_addr="127.0.0.1:50062",
                healthy=True,
                schedulable=True,
                drain=False,
                accept_service_deploy=True,
                service_worker_available=1,
                capacity=1,
                queued=0,
                python_version="py3.11",
            ),
        ]
        targets = []
        expected_node_instance_ids = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec
                targets.append(target)

            def create_service_from_bytes(self, **kwargs):
                expected_node_instance_ids.append(kwargs.get("expected_node_instance_id"))
                if self.target.endswith(":50061"):
                    raise RuntimeError("node instance execution is fenced; NodeControl host should exit")
                return SimpleNamespace(
                    service_id="svc-good",
                    service_token="token-good",
                    http_base_url=f"http://{self.target}/svc/demo",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), nodes),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-fallback-service",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                entry_module="demo_service",
                entry_callable="run",
                node_count=1,
                min_success_nodes=1,
                allow_partial=False,
                session_cache_dir=str(tmp_path),
            )

        try:
            assert targets == ["127.0.0.1:50061", "127.0.0.1:50062"]
            assert expected_node_instance_ids == ["node-bad-inst", "node-good-inst"]
            assert list(group.nodes.keys()) == ["node-good-inst"]
            assert "node-bad-inst" in group.failures
        finally:
            for client in group._clients.values():  # noqa: SLF001
                client.close()

    def test_deploy_from_infocenter_defaults_compensation_target_to_min_success_nodes(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        nodes = [
            SimpleNamespace(
                node_id="node-1",
                node_instance_id="node-1-inst",
                control_addr="127.0.0.1:50061",
                healthy=True,
                schedulable=True,
                drain=False,
                accept_service_deploy=True,
                service_worker_available=2,
                capacity=2,
                queued=0,
                python_version="py3.11",
            )
        ]

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **_kwargs):
                return SimpleNamespace(
                    service_id="svc-node-1",
                    service_token="token-node-1",
                    http_base_url=f"http://{self.target}/svc/demo",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), nodes),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-default-compensation-service",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                entry_module="demo_service",
                entry_callable="run",
                min_success_nodes=1,
                session_cache_dir=str(tmp_path),
            )

        try:
            assert group._compensation_spec is not None  # noqa: SLF001
            assert group._compensation_spec["node_count"] == 1  # noqa: SLF001
        finally:
            for client in group._clients.values():  # noqa: SLF001
                client.close()

    def test_deploy_from_infocenter_rediscover_restarted_node_after_transient_create_failure(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        old_node = SimpleNamespace(
            node_id="node-1",
            node_instance_id="node-1-old",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            accept_service_deploy=True,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        new_node = SimpleNamespace(
            node_id="node-1",
            node_instance_id="node-1-new",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            accept_service_deploy=True,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        discovery_calls = {"count": 0}
        expected_node_instance_ids = []
        create_request_ids = []

        class _FakeInfoCenter:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return None

            def list_service_routes(self, **_kwargs):
                return []

            def list_nodes(self, **_kwargs):
                discovery_calls["count"] += 1
                if discovery_calls["count"] == 1:
                    return [old_node]
                return [new_node]

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **kwargs):
                expected_node_instance_id = kwargs.get("expected_node_instance_id")
                expected_node_instance_ids.append(expected_node_instance_id)
                create_request_ids.append(kwargs.get("create_request_id"))
                if expected_node_instance_id == "node-1-old":
                    raise RuntimeError("cannot connect to 127.0.0.1:50061")
                return SimpleNamespace(
                    service_id="svc-new",
                    service_token="token-new",
                    http_base_url="http://127.0.0.1:18081/svc/svc-new",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._infocenter_client",
            return_value=_FakeInfoCenter(),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ), patch(
            "pycloud_parallel.execution.service_session.time.sleep",
            return_value=None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-restarted-node-service",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                entry_module="demo_service",
                entry_callable="run",
                node_count=1,
                min_success_nodes=1,
                allow_partial=False,
                timeout_sec=1.0,
                session_cache_dir=str(tmp_path),
            )

        try:
            assert discovery_calls["count"] >= 2
            assert expected_node_instance_ids == ["node-1-old", "node-1-new"]
            assert all(create_request_ids)
            assert "node-1-old" in str(create_request_ids[0])
            assert "node-1-new" in str(create_request_ids[1])
            assert list(group.nodes.keys()) == ["node-1-new"]
            assert group.failures["node-1-old"] == "RuntimeError('cannot connect to 127.0.0.1:50061')"
        finally:
            for client in group._clients.values():  # noqa: SLF001
                client.close()

    def test_deploy_from_infocenter_retries_briefly_until_nodes_register(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        fake_node = SimpleNamespace(
            node_id="node-1",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        discovery_calls = {"count": 0}

        class _FakeInfoCenter:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return None

            def list_service_routes(self, **_kwargs):
                return []

            def list_nodes(self, **_kwargs):
                discovery_calls["count"] += 1
                if discovery_calls["count"] == 1:
                    return []
                return [fake_node]

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **_kwargs):
                return SimpleNamespace(
                    service_id="svc-1",
                    service_token="token-1",
                    http_base_url="http://127.0.0.1:18081/svc/svc-1",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._infocenter_client",
            return_value=_FakeInfoCenter(),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ), patch(
            "pycloud_parallel.execution.service_session.time.sleep",
            return_value=None,
        ) as mocked_sleep:
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-retry-service",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                entry_module="demo_service",
                entry_callable="run",
                timeout_sec=1.0,
                session_cache_dir=str(tmp_path),
            )

        try:
            assert discovery_calls["count"] == 2
            mocked_sleep.assert_called()
            assert list(group.sessions.keys()) == ["node-1"]
        finally:
            for client in group._clients.values():  # noqa: SLF001
                client.close()

    def test_deploy_from_infocenter_packages_module_object_entry_module(self, tmp_path, monkeypatch):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        worker_module = _build_service_entry_module(tmp_path, monkeypatch)
        fake_node = SimpleNamespace(
            node_id="node-1",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        create_calls = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **kwargs):
                create_calls.append(dict(kwargs))
                return SimpleNamespace(
                    service_id="svc-1",
                    service_token="token-1",
                    http_base_url="http://127.0.0.1:18081/svc/svc-1",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return SimpleNamespace(
                    ok=True,
                    accepted=True,
                    status=pb2.SERVICE_STATUS_RUNNING,
                    next_heartbeat_in_sec=15,
                    service_id=kwargs.get("service_id", ""),
                )

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), [fake_node]),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-module-service",
                source=worker_module,
                session_cache_dir=str(tmp_path),
            )

        try:
            assert len(create_calls) == 1
            create_call = create_calls[0]
            assert create_call["entry_module"] == worker_module.__name__
            assert create_call["package_format"] == "tar.gz"
            with tarfile.open(fileobj=io.BytesIO(create_call["blob"]), mode="r:gz") as tar:
                names = set(tar.getnames())
            assert f"{worker_module.__package__}/__init__.py" in names
            assert f"{worker_module.__package__}/worker.py" in names
            assert f"{worker_module.__package__}/helper.py" in names
            assert f"{worker_module.__package__}/ignored.csv" not in names
        finally:
            for client in group._clients.values():  # noqa: SLF001
                client.close()

    def test_deploy_from_infocenter_includes_only_explicit_resource_paths(self, tmp_path, monkeypatch):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        worker_module = _build_service_entry_module_with_resource(tmp_path, monkeypatch)
        fake_node = SimpleNamespace(
            node_id="node-1",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        create_calls = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **kwargs):
                create_calls.append(dict(kwargs))
                return SimpleNamespace(
                    service_id="svc-1",
                    service_token="token-1",
                    http_base_url="http://127.0.0.1:18081/svc/svc-1",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return SimpleNamespace(
                    ok=True,
                    accepted=True,
                    status=pb2.SERVICE_STATUS_RUNNING,
                    next_heartbeat_in_sec=15,
                    service_id=kwargs.get("service_id", ""),
                )

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), [fake_node]),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-module-service-resource",
                source=worker_module,
                resource_paths=["data.csv"],
                session_cache_dir=str(tmp_path),
            )

        try:
            create_call = create_calls[0]
            with tarfile.open(fileobj=io.BytesIO(create_call["blob"]), mode="r:gz") as tar:
                names = set(tar.getnames())
            assert f"{worker_module.__package__}/data.csv" in names
        finally:
            for client in group._clients.values():  # noqa: SLF001
                client.close()

    def test_deploy_from_infocenter_packages_callable_object_entry_callable(self, tmp_path, monkeypatch):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        worker_module = _build_service_entry_module(tmp_path, monkeypatch)
        fake_node = SimpleNamespace(
            node_id="node-1",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        create_calls = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **kwargs):
                create_calls.append(dict(kwargs))
                return SimpleNamespace(
                    service_id="svc-1",
                    service_token="token-1",
                    http_base_url="http://127.0.0.1:18081/svc/svc-1",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), [fake_node]),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-callable-service",
                source=worker_module.run,
                session_cache_dir=str(tmp_path),
            )

        try:
            assert len(create_calls) == 1
            create_call = create_calls[0]
            assert create_call["entry_module"] == worker_module.__name__
            assert create_call["entry_callable"] == "run"
            assert create_call["package_format"] == "tar.gz"
            with tarfile.open(fileobj=io.BytesIO(create_call["blob"]), mode="r:gz") as tar:
                names = set(tar.getnames())
            assert f"{worker_module.__package__}/__init__.py" in names
            assert f"{worker_module.__package__}/worker.py" in names
            assert f"{worker_module.__package__}/helper.py" in names
            assert f"{worker_module.__package__}/ignored.csv" not in names
        finally:
            for client in group._clients.values():  # noqa: SLF001
                client.close()

    def test_join_emits_failure_summary(self, capsys):
        from pycloud_parallel.execution.service_session import Service

        failed_session = SimpleNamespace(
            failed=True,
            last_error="RuntimeError('heartbeat unavailable')",
            _hb_lock=threading.Lock(),
            _hb_thread=None,
        )
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": failed_session},
            nodes={},
        )

        group.join(poll_interval_sec=0.01)
        err = capsys.readouterr().err
        assert "[Service] owner keepalive stopped service_name=demo-service" in err
        assert "node-1" in err

    def test_join_timeout_keeps_standard_join_semantics(self):
        from pycloud_parallel.execution.service_session import Service

        stop_event = threading.Event()

        def _wait_forever():
            stop_event.wait(2.0)

        thread = threading.Thread(target=_wait_forever, daemon=True)
        thread.start()
        session = SimpleNamespace(
            failed=False,
            last_error="",
            _hb_lock=threading.Lock(),
            _hb_thread=thread,
        )
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": session},
            nodes={},
        )
        group._hb_thread = thread  # noqa: SLF001

        started = time.monotonic()
        result = group.join(timeout=0.05, poll_interval_sec=0.01)
        elapsed = time.monotonic() - started

        stop_event.set()
        thread.join(timeout=1.0)
        assert result is None
        assert elapsed < 0.5
        assert group._closed is False  # noqa: SLF001

    def test_owner_keepalive_retries_after_transient_service_failure(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _FlakyReplica:
            kind = "service"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            service_id = "svc-flaky"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def __init__(self):
                self.calls = 0
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def heartbeat(self, **_kwargs):
                self.calls += 1
                if self.calls == 1:
                    raise RuntimeError("temporary server unavailable")
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replica = _FlakyReplica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )

        group._start_keepalive(interval_sec=0.05)  # noqa: SLF001
        try:
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and (
                replica.calls < 2 or "node-1" not in group._active_replica_ids  # noqa: SLF001
            ):
                time.sleep(0.02)
            assert replica.calls >= 2
            assert "node-1" in group._active_replica_ids  # noqa: SLF001
            assert group.failed is False
            assert replica.failed is False
            assert "node-1" not in group.failures
            with group._hb_lock:  # noqa: SLF001
                assert group._hb_thread is not None and group._hb_thread.is_alive()  # noqa: SLF001
        finally:
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_keepalive_waits_for_deploy_to_attach_first_replica(self):
        from pycloud_parallel.execution.service_session import Service

        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-deploying",
            sessions={},
            nodes={},
            _deploying=True,
        )

        group._start_keepalive(interval_sec=0.05)  # noqa: SLF001
        try:
            deadline = time.monotonic() + 0.3
            while time.monotonic() < deadline:
                with group._hb_lock:  # noqa: SLF001
                    assert group._hb_thread is not None and group._hb_thread.is_alive()  # noqa: SLF001
                assert group.failed is False
                time.sleep(0.03)
        finally:
            group._deploying = False  # noqa: SLF001
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_keepalive_survives_300s_deploy_without_compensation(self):
        from pycloud_parallel.execution.service_session import Service
        import pycloud_parallel.execution.base as base_mod

        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-slow-deploy",
            sessions={},
            nodes={},
            _deploying=True,
        )
        submitted = []
        group._submit_compensation_attempt = lambda **kwargs: submitted.append(kwargs) or True  # type: ignore[method-assign]  # noqa: SLF001
        group._configure_dynamic_compensation(  # noqa: SLF001
            {
                "node_count": 1,
                "check_interval_sec": 1.0,
                "infocenter_target": "127.0.0.1:1",
            }
        )

        current = {"value": 1000.0}
        original_monotonic = base_mod.time.monotonic
        try:
            base_mod.time.monotonic = lambda: current["value"]  # type: ignore[assignment]
            group._start_keepalive(interval_sec=0.05)  # noqa: SLF001
            for _ in range(10):
                current["value"] += 30.0
                with group._hb_lock:  # noqa: SLF001
                    if group._hb_thread is None or not group._hb_thread.is_alive():  # noqa: SLF001
                        break
                time.sleep(0.01)

            with group._hb_lock:  # noqa: SLF001
                assert group._hb_thread is not None and group._hb_thread.is_alive()  # noqa: SLF001
            assert group.failed is False
            assert submitted == []
            assert current["value"] >= 1300.0
        finally:
            group._deploying = False  # noqa: SLF001
            group._stop_keepalive()  # noqa: SLF001
            base_mod.time.monotonic = original_monotonic  # type: ignore[assignment]

    def test_owner_keepalive_continues_while_compensation_is_running(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            service_id = "svc-running"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def __init__(self):
                self.calls = 0
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def heartbeat(self, **_kwargs):
                self.calls += 1
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replica = _Replica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )
        group._configure_dynamic_compensation(  # noqa: SLF001
            {
                "node_count": 2,
                "check_interval_sec": 0.05,
                "infocenter_target": "127.0.0.1:1",
            }
        )
        compensation_started = threading.Event()
        release_compensation = threading.Event()

        def _slow_compensation():
            compensation_started.set()
            release_compensation.wait(0.6)
            return 0

        group.try_compensate_replicas = _slow_compensation  # type: ignore[method-assign]
        group._refresh_compensation_active_replicas = lambda _spec: None  # type: ignore[method-assign]  # noqa: SLF001

        group._start_keepalive(interval_sec=0.05)  # noqa: SLF001
        try:
            assert compensation_started.wait(1.0)
            calls_when_compensation_started = replica.calls
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline and replica.calls < calls_when_compensation_started + 2:
                time.sleep(0.02)
            assert replica.calls >= calls_when_compensation_started + 2
            assert group.failed is False
        finally:
            release_compensation.set()
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_keepalive_wakeup_runs_next_tick_without_waiting_full_interval(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 30
            heartbeat_failure_threshold = 1
            service_id = "svc-wakeup"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def __init__(self):
                self.calls = 0
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def heartbeat(self, **_kwargs):
                self.calls += 1
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replica = _Replica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )

        group._start_keepalive(interval_sec=10.0)  # noqa: SLF001
        try:
            time.sleep(0.1)
            assert replica.calls == 0
            group._wake_keepalive()  # noqa: SLF001
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline and replica.calls < 1:
                time.sleep(0.02)
            assert replica.calls >= 1
        finally:
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_keepalive_resubmits_after_completed_heartbeat_without_skipping_tick(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 30
            heartbeat_failure_threshold = 1
            service_id = "svc-resubmit"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def __init__(self):
                self.calls = []
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def heartbeat(self, **_kwargs):
                self.calls.append(time.monotonic())
                time.sleep(0.01)
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replica = _Replica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )

        group._start_keepalive(interval_sec=0.2)  # noqa: SLF001
        try:
            deadline = time.monotonic() + 0.75
            while time.monotonic() < deadline and len(replica.calls) < 3:
                time.sleep(0.02)
            assert len(replica.calls) >= 3
            deltas = [replica.calls[i] - replica.calls[i - 1] for i in range(1, len(replica.calls))]
            assert min(deltas) < 0.3
        finally:
            group._stop_keepalive()  # noqa: SLF001

    def test_replica_log_context_does_not_probe_remote_status_by_default(self):
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            service_id = "svc-log-context"
            service_name = "svc-log-context"
            heartbeat_timeout_sec = 30
            failed = False
            last_error = "previous"

            def lease(self):
                return SimpleNamespace(last_heartbeat_at="local-hb", lease_expire_at="local-expire")

            def get_status(self):
                raise AssertionError("diagnostic context must not synchronously call get_status")

        replica = _Replica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )

        context = group._replica_log_context("node-1", replica)  # noqa: SLF001

        assert context["node_instance_id"] == "node-1"
        assert context["service_id"] == "svc-log-context"
        assert context["last_heartbeat_at"] == "local-hb"
        assert "remote_status" not in context
        assert "remote_status_error" not in context

    def test_replica_log_context_can_probe_remote_status_when_debug_enabled(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            service_id = "svc-log-context-debug"
            service_name = "svc-log-context-debug"
            heartbeat_timeout_sec = 30
            failed = False
            last_error = ""

            def lease(self):
                return SimpleNamespace(last_heartbeat_at="local-hb", lease_expire_at="local-expire")

            def get_status(self):
                return SimpleNamespace(
                    status=pb2.SERVICE_STATUS_RUNNING,
                    worker_count=2,
                    task_count=0,
                    service_name="svc-log-context-debug",
                )

        replica = _Replica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )
        group._heartbeat_remote_diagnostics = True  # noqa: SLF001

        context = group._replica_log_context("node-1", replica)  # noqa: SLF001

        assert context["remote_status"] == str(pb2.SERVICE_STATUS_RUNNING)
        assert context["remote_worker_count"] == 2
        assert context["remote_service_name"] == "svc-log-context-debug"

    def test_owner_keepalive_large_replica_set_limits_queue_and_reports_tick_metrics(self, caplog):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        release_slow = threading.Event()
        first_late_call = threading.Event()

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 1
            heartbeat_rpc_timeout_sec = 0.2
            heartbeat_failure_threshold = 1
            service_id = "svc-large"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def __init__(self, node_id: str, *, slow: bool):
                self.node_id = node_id
                self.slow = slow
                self.calls = 0
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def heartbeat(self, **_kwargs):
                self.calls += 1
                if self.node_id == "node-050":
                    first_late_call.set()
                if self.slow:
                    release_slow.wait(5.0)
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replicas = {
            f"node-{idx:03d}": _Replica(f"node-{idx:03d}", slow=idx < 30)
            for idx in range(100)
        }
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions=replicas,
            nodes={},
        )

        caplog.set_level("INFO", logger="pycloud_parallel.execution.base")
        group._start_keepalive(interval_sec=0.05)  # noqa: SLF001
        try:
            assert first_late_call.wait(timeout=1.0)
            assert _wait_until(
                lambda: any(
                    "keepalive tick metrics" in record.getMessage()
                    and "node_count=100" in record.getMessage()
                    and "queued_not_started=" in record.getMessage()
                    for record in caplog.records
                )
            )
        finally:
            release_slow.set()
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_keepalive_does_not_submit_more_than_worker_capacity_per_tick(self, caplog):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        release = threading.Event()

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 5
            heartbeat_failure_threshold = 1
            service_id = "svc-capped"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def __init__(self):
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def heartbeat(self, **_kwargs):
                release.wait(1.0)
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replicas = {f"node-{idx:03d}": _Replica() for idx in range(20)}
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions=replicas,
            nodes={},
        )
        group._heartbeat_worker_count = 4  # noqa: SLF001

        caplog.set_level("INFO", logger="pycloud_parallel.execution.base")
        group._start_keepalive(interval_sec=0.05)  # noqa: SLF001
        try:
            assert _wait_until(
                lambda: any(
                    "keepalive tick metrics" in record.getMessage()
                    and "node_count=20" in record.getMessage()
                    and "submitted=4" in record.getMessage()
                    for record in caplog.records
                )
            )
        finally:
            release.set()
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_keepalive_picks_up_replicas_added_after_start(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 5
            heartbeat_failure_threshold = 1
            service_id = "svc-dynamic"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def __init__(self, node_id: str):
                self.node_id = node_id
                self.calls = 0
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def heartbeat(self, **_kwargs):
                self.calls += 1
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replicas = {
            "node-1": _Replica("node-1"),
            "node-2": _Replica("node-2"),
        }
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions=replicas,
            nodes={},
        )
        group._start_keepalive(interval_sec=0.05)  # noqa: SLF001
        try:
            assert _wait_until(lambda: replicas["node-1"].calls > 0 and replicas["node-2"].calls > 0)
            replicas["node-3"] = _Replica("node-3")
            group._add_active_replica("node-3")  # noqa: SLF001
            group._wake_keepalive()  # noqa: SLF001
            assert _wait_until(lambda: replicas["node-3"].calls > 0)
        finally:
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_compensation_tick_uses_recovery_intervals(self):
        from pycloud_parallel.execution.service_session import Service

        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={},
            nodes={},
        )
        group._configure_dynamic_compensation(  # noqa: SLF001
            {
                "node_count": 2,
                "check_interval_sec": 15.0,
                "infocenter_target": "127.0.0.1:1",
            }
        )
        submitted = []
        group._submit_compensation_attempt = lambda **kwargs: submitted.append(kwargs) or True  # type: ignore[method-assign]  # noqa: SLF001

        original_monotonic = time.monotonic
        try:
            time.monotonic = lambda: 100.0  # type: ignore[assignment]
            group._last_compensation_attempt_at = 99.2  # noqa: SLF001
            group._after_keepalive_tick()  # noqa: SLF001
            assert submitted == []

            time.monotonic = lambda: 100.3  # type: ignore[assignment]
            group._after_keepalive_tick()  # noqa: SLF001
            assert len(submitted) == 1

            group.sessions["node-1"] = SimpleNamespace(kind="service", service_id="svc-1", failed=False, last_error="")
            group._active_replica_ids = {"node-1"}  # noqa: SLF001
            group._last_compensation_attempt_at = 196.0  # noqa: SLF001
            time.monotonic = lambda: 200.0  # type: ignore[assignment]
            group._after_keepalive_tick()  # noqa: SLF001
            assert len(submitted) == 1

            time.monotonic = lambda: 255.9  # type: ignore[assignment]
            group._after_keepalive_tick()  # noqa: SLF001
            assert len(submitted) == 1

            time.monotonic = lambda: 256.1  # type: ignore[assignment]
            group._after_keepalive_tick()  # noqa: SLF001
            assert len(submitted) == 2

            group.sessions["node-2"] = SimpleNamespace(kind="service", service_id="svc-2", failed=False, last_error="")
            group._active_replica_ids = {"node-1", "node-2"}  # noqa: SLF001
            group._last_compensation_attempt_at = 0.0  # noqa: SLF001
            time.monotonic = lambda: 300.0  # type: ignore[assignment]
            group._after_keepalive_tick()  # noqa: SLF001
            assert len(submitted) == 2
        finally:
            time.monotonic = original_monotonic  # type: ignore[assignment]
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_compensation_tick_keeps_active_when_discovery_snapshot_misses_node(self, monkeypatch):
        from pycloud_parallel.execution import service_session as service_mod
        from pycloud_parallel.execution.service_session import Service

        old_node = InfoCenterNode(
            node_instance_id="node-184-old",
            node_id="node-184",
            control_addr="http://10.0.0.184:50061",
            healthy=True,
            capacity=8,
            queue_capacity=100,
            queued=0,
            inflight=0,
            credit=100,
            service_worker_available=0,
        )
        current_node = InfoCenterNode(
            node_instance_id="node-184-new",
            node_id="node-184",
            control_addr="http://10.0.0.184:50061",
            healthy=True,
            capacity=8,
            queue_capacity=100,
            queued=0,
            inflight=0,
            credit=100,
            service_worker_available=8,
        )
        node_1 = InfoCenterNode(
            node_instance_id="node-1",
            node_id="node-1",
            control_addr="http://10.0.0.1:50061",
            healthy=True,
            capacity=8,
            queue_capacity=100,
            queued=0,
            inflight=0,
            credit=100,
            service_worker_available=2,
        )
        node_2 = InfoCenterNode(
            node_instance_id="node-2",
            node_id="node-2",
            control_addr="http://10.0.0.2:50061",
            healthy=True,
            capacity=8,
            queue_capacity=100,
            queued=0,
            inflight=0,
            credit=100,
            service_worker_available=2,
        )
        sessions = {
            "node-1": SimpleNamespace(kind="service", service_id="svc-1", failed=False, last_error=""),
            "node-2": SimpleNamespace(kind="service", service_id="svc-2", failed=False, last_error=""),
            "node-184-old": SimpleNamespace(kind="service", service_id="svc-old", failed=False, last_error=""),
        }
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions=sessions,
            nodes={"node-1": node_1, "node-2": node_2, "node-184-old": old_node},
        )
        group._configure_dynamic_compensation(  # noqa: SLF001
            {
                "node_count": 3,
                "infocenter_target": "127.0.0.1:50051",
                "healthy_only": True,
                "tags": [],
                "node_limit": 100,
            }
        )

        class _FakeInfoCenter:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return None

            def list_nodes(self, **_kwargs):
                return [current_node, node_1, node_2]

            def list_service_routes(self, **_kwargs):
                return []

        monkeypatch.setattr(service_mod, "_infocenter_client", lambda *_args, **_kwargs: _FakeInfoCenter())
        submitted = []
        group._submit_compensation_attempt = lambda **kwargs: submitted.append(kwargs) or True  # type: ignore[method-assign]  # noqa: SLF001
        group._last_compensation_attempt_at = 0.0  # noqa: SLF001

        group._after_keepalive_tick()  # noqa: SLF001

        assert "node-184-old" in group._active_replica_snapshot()  # noqa: SLF001
        assert "node-184-old" in group.sessions
        assert submitted == []

    def test_owner_compensation_tick_prunes_stopped_route_before_counting(self, monkeypatch):
        from pycloud_parallel.execution import service_session as service_mod
        from pycloud_parallel.execution.service_session import Service

        node_1 = InfoCenterNode(
            node_instance_id="node-1",
            node_id="node-1",
            control_addr="http://10.0.0.1:50061",
            healthy=True,
            capacity=8,
            queue_capacity=100,
            queued=0,
            inflight=0,
            credit=100,
            service_worker_available=2,
        )
        node_2 = InfoCenterNode(
            node_instance_id="node-2",
            node_id="node-2",
            control_addr="http://10.0.0.2:50061",
            healthy=True,
            capacity=8,
            queue_capacity=100,
            queued=0,
            inflight=0,
            credit=100,
            service_worker_available=2,
        )
        node_3 = InfoCenterNode(
            node_instance_id="node-3",
            node_id="node-3",
            control_addr="http://10.0.0.3:50061",
            healthy=True,
            capacity=8,
            queue_capacity=100,
            queued=0,
            inflight=0,
            credit=100,
            service_worker_available=8,
        )
        sessions = {
            "node-1": SimpleNamespace(kind="service", service_id="svc-1", failed=False, last_error=""),
            "node-2": SimpleNamespace(kind="service", service_id="svc-2", failed=False, last_error=""),
            "node-3": SimpleNamespace(kind="service", service_id="svc-3", failed=False, last_error=""),
        }
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions=sessions,
            nodes={"node-1": node_1, "node-2": node_2, "node-3": node_3},
        )
        group._configure_dynamic_compensation(  # noqa: SLF001
            {
                "node_count": 3,
                "infocenter_target": "127.0.0.1:50051",
                "healthy_only": True,
                "tags": [],
                "node_limit": 100,
            }
        )
        running_route_1 = SimpleNamespace(
            node_instance_id="node-1",
            service_id="svc-1",
            status=pb2.SERVICE_STATUS_RUNNING,
            readiness="ready",
            resource_health="running",
        )
        running_route_2 = SimpleNamespace(
            node_instance_id="node-2",
            service_id="svc-2",
            status=pb2.SERVICE_STATUS_RUNNING,
            readiness="ready",
            resource_health="running",
        )
        stopped_route_3 = SimpleNamespace(
            node_instance_id="node-3",
            service_id="svc-3",
            status=pb2.SERVICE_STATUS_STOPPED,
            readiness="stopped",
            resource_health="stopped",
        )

        class _FakeInfoCenter:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return None

            def list_service_routes(self, **_kwargs):
                return [running_route_1, running_route_2, stopped_route_3]

        monkeypatch.setattr(service_mod, "_infocenter_client", lambda *_args, **_kwargs: _FakeInfoCenter())
        submitted = []
        group._submit_compensation_attempt = lambda **kwargs: submitted.append(kwargs) or True  # type: ignore[method-assign]  # noqa: SLF001
        group._last_compensation_attempt_at = 0.0  # noqa: SLF001

        group._after_keepalive_tick()  # noqa: SLF001

        assert "node-3" not in group._active_replica_snapshot()  # noqa: SLF001
        assert "node-3" not in group.sessions
        assert len(submitted) == 1

    def test_owner_compensation_tick_keeps_initializing_route_active(self, monkeypatch):
        from pycloud_parallel.execution import service_session as service_mod
        from pycloud_parallel.execution.service_session import Service

        node = InfoCenterNode(
            node_instance_id="node-1",
            node_id="node-1",
            control_addr="http://10.0.0.1:50061",
            healthy=True,
            capacity=8,
            queue_capacity=100,
            queued=0,
            inflight=0,
            credit=100,
            service_worker_available=2,
        )
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": SimpleNamespace(kind="service", service_id="svc-1", failed=False, last_error="")},
            nodes={"node-1": node},
        )
        group._configure_dynamic_compensation(  # noqa: SLF001
            {
                "node_count": 1,
                "infocenter_target": "127.0.0.1:50051",
                "healthy_only": True,
                "tags": [],
                "node_limit": 100,
            }
        )
        initializing_route = SimpleNamespace(
            node_instance_id="node-1",
            service_id="svc-1",
            status=pb2.SERVICE_STATUS_STARTING,
            readiness="initializing",
            resource_health="running",
        )

        class _FakeInfoCenter:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return None

            def list_service_routes(self, **_kwargs):
                return [initializing_route]

        monkeypatch.setattr(service_mod, "_infocenter_client", lambda *_args, **_kwargs: _FakeInfoCenter())
        submitted = []
        group._submit_compensation_attempt = lambda **kwargs: submitted.append(kwargs) or True  # type: ignore[method-assign]  # noqa: SLF001
        group._last_compensation_attempt_at = 0.0  # noqa: SLF001

        group._after_keepalive_tick()  # noqa: SLF001

        assert "node-1" in group._active_replica_snapshot()  # noqa: SLF001
        assert "node-1" in group.sessions
        assert submitted == []

    def test_owner_keepalive_failed_replica_does_not_count_as_active_while_retrying(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _RecoveringReplica:
            kind = "service"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            service_id = "svc-recovering"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def __init__(self):
                self.calls = 0
                self.fail_first = True
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def heartbeat(self, **_kwargs):
                self.calls += 1
                if self.fail_first:
                    self.fail_first = False
                    raise RuntimeError("temporary server unavailable")
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replica = _RecoveringReplica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )

        group._record_heartbeat_failure("node-1", replica, RuntimeError("temporary server unavailable"))  # noqa: SLF001
        group._disconnect_last_failure_at["node-1"] = time.monotonic() - 3700.0  # noqa: SLF001

        assert "node-1" not in group._active_replica_ids  # noqa: SLF001
        assert group.failed is False

        group._start_keepalive(interval_sec=0.05)  # noqa: SLF001
        try:
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and (
                replica.calls < 2 or "node-1" not in group._active_replica_ids  # noqa: SLF001
            ):
                time.sleep(0.02)
            assert replica.calls >= 2
            assert "node-1" in group._active_replica_ids  # noqa: SLF001
            assert replica.failed is False
            assert "node-1" not in group.failures
        finally:
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_keepalive_ignores_stale_pending_replica_after_redeploy(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            service_id = "svc"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def __init__(self, *, block: bool):
                self.block = bool(block)
                self.calls = 0
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def heartbeat(self, **_kwargs):
                self.calls += 1
                if self.block:
                    time.sleep(1.5)
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        stale = _Replica(block=True)
        fresh = _Replica(block=False)
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": stale},
            nodes={},
        )

        group._start_keepalive(interval_sec=0.05)  # noqa: SLF001
        try:
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and stale.calls < 1:
                time.sleep(0.02)
            group.sessions["node-1"] = fresh
            group._active_replica_ids.add("node-1")  # noqa: SLF001

            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and fresh.calls < 1:
                time.sleep(0.02)
            assert fresh.calls >= 1
            assert fresh.failed is False
        finally:
            group._stop_keepalive()  # noqa: SLF001

    def test_owner_keepalive_late_success_does_not_reactivate_removed_service_replica(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            service_id = "svc-old"
            service_token = "token"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            failed = True
            last_error = "timeout"
            status = pb2.SERVICE_STATUS_RUNNING

            def heartbeat(self, **_kwargs):
                return SimpleNamespace(ok=True, accepted=True, status=pb2.SERVICE_STATUS_RUNNING)

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replica = _Replica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )
        group._discard_active_replica("node-1")  # noqa: SLF001
        group._discard_retry_probe_replica("node-1")  # noqa: SLF001

        group._mark_replica_heartbeat_success("node-1", replica)  # noqa: SLF001

        assert "node-1" not in group._active_replica_ids  # noqa: SLF001
        assert replica.failed is True
        assert replica.last_error == "timeout"

    def test_owner_keepalive_late_failure_does_not_probe_removed_service_replica(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            service_id = "svc-old"
            service_token = "token"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replica = _Replica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )
        group._discard_active_replica("node-1")  # noqa: SLF001
        group._discard_retry_probe_replica("node-1")  # noqa: SLF001

        group._record_heartbeat_failure("node-1", replica, TimeoutError("late timeout"))  # noqa: SLF001

        assert "node-1" not in group._retry_probe_replica_ids  # noqa: SLF001
        assert "node-1" not in group._active_replica_ids  # noqa: SLF001
        assert replica.failed is False
        assert replica.last_error == ""

    def test_owner_calls_skip_failed_inactive_replica(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            service_id = "svc"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING
            worker_count = 1

            def __init__(self, node_id: str):
                self.node_id = node_id
                self.calls = 0
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def get_status(self):
                return SimpleNamespace(status=pb2.SERVICE_STATUS_RUNNING, in_flight=0, alive_workers=1)

            def call(self, _method, _payload, **_kwargs):
                self.calls += 1
                return {"ok": True, "data": self.node_id}

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        failed = _Replica("node-failed")
        healthy = _Replica("node-healthy")
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-failed": failed, "node-healthy": healthy},
            nodes={},
        )
        group._record_heartbeat_failure("node-failed", failed, RuntimeError("heartbeat timeout"))  # noqa: SLF001

        node_id, resp = group.call_balanced("run", {}, refresh_status=True)

        assert node_id == "node-healthy"
        assert resp["data"] == "node-healthy"
        assert failed.calls == 0
        assert healthy.calls == 1

    def test_owner_calls_fail_fast_when_all_replicas_inactive(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            service_id = "svc"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING
            worker_count = 1

            def __init__(self):
                self.calls = 0
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def call(self, _method, _payload, **_kwargs):
                self.calls += 1
                return {"ok": True}

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        replica = _Replica()
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": replica},
            nodes={},
        )
        group._record_heartbeat_failure("node-1", replica, RuntimeError("heartbeat timeout"))  # noqa: SLF001

        with pytest.raises(RuntimeError, match="no available service node"):
            group.call_balanced("run", {}, refresh_status=False)
        assert replica.calls == 0

    def test_owner_broadcast_skips_failed_inactive_replica(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            service_id = "svc"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING
            worker_count = 1

            def __init__(self, node_id: str):
                self.node_id = node_id
                self.calls = 0
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def call(self, _method, _payload, **_kwargs):
                self.calls += 1
                return {"ok": True, "data": self.node_id}

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        failed = _Replica("node-failed")
        healthy = _Replica("node-healthy")
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-failed": failed, "node-healthy": healthy},
            nodes={},
        )
        group._record_heartbeat_failure("node-failed", failed, RuntimeError("heartbeat timeout"))  # noqa: SLF001

        results = asyncio.run(group.acall_all("run", {}))

        assert results == [("node-healthy", {"ok": True, "data": "node-healthy"}, None)]
        assert failed.calls == 0
        assert healthy.calls == 1

    def test_owner_broadcast_list_payloads_follow_active_replica_filter(self):
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2
        from pycloud_parallel.execution.service_session import Service

        class _Replica:
            kind = "service"
            heartbeat_timeout_sec = 1
            heartbeat_failure_threshold = 1
            service_id = "svc"
            service_token = "token"
            failed = False
            last_error = ""
            status = pb2.SERVICE_STATUS_RUNNING
            worker_count = 1

            def __init__(self, node_id: str):
                self.node_id = node_id
                self.payloads = []
                self._hb_lock = threading.Lock()
                self._hb_thread = None

            def call(self, _method, payload, **_kwargs):
                self.payloads.append(dict(payload))
                return {"ok": True, "data": {"node": self.node_id, **dict(payload)}}

            def snapshot(self, **kwargs):
                return SimpleNamespace(**kwargs, alive=not self.failed)

            def lease(self):
                return None

            def identity(self):
                return SimpleNamespace()

            def binding(self):
                return SimpleNamespace()

        failed = _Replica("node-failed")
        healthy = _Replica("node-healthy")
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-failed": failed, "node-healthy": healthy},
            nodes={},
        )
        group._record_heartbeat_failure("node-failed", failed, RuntimeError("heartbeat timeout"))  # noqa: SLF001

        results = asyncio.run(group.acall_all("run", [{"x": 1}, {"x": 2}]))

        assert results == [("node-healthy", {"ok": True, "data": {"node": "node-healthy", "x": 2}}, None)]
        assert failed.payloads == []
        assert healthy.payloads == [{"x": 2}]

    def test_join_keyboard_interrupt_closes_services_with_reason(self, monkeypatch):
        from pycloud_parallel.execution.service_session import Service

        session = SimpleNamespace(
            failed=False,
            last_error="",
            _hb_lock=threading.Lock(),
            _hb_thread=None,
        )
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": session},
            nodes={},
        )
        calls = []

        class _InterruptThread:
            def is_alive(self):
                return True

            def join(self, timeout=None):
                del timeout
                raise KeyboardInterrupt

        group._hb_thread = _InterruptThread()  # noqa: SLF001
        monkeypatch.setattr(group, "close", lambda **kwargs: calls.append(kwargs))

        assert group.join(timeout=1.0, poll_interval_sec=0.01, end_reason="test interrupt") is None
        assert calls == [{"end_services": True, "reason": "test interrupt"}]

    def test_join_sigterm_closes_services_when_enabled(self, monkeypatch):
        from pycloud_parallel.execution import service_session as service_mod
        from pycloud_parallel.execution.service_session import Service

        session = SimpleNamespace(
            failed=False,
            last_error="",
            _hb_lock=threading.Lock(),
            _hb_thread=None,
        )
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": session},
            nodes={},
        )
        calls = []
        handlers = {}

        class _Thread:
            def __init__(self):
                self._first = True

            def is_alive(self):
                if self._first:
                    self._first = False
                    handler = handlers.get(service_mod.signal.SIGTERM)
                    assert handler is not None
                    handler(service_mod.signal.SIGTERM, None)
                    return True
                return True

            def join(self, timeout=None):
                del timeout

        group._hb_thread = _Thread()  # noqa: SLF001
        monkeypatch.setattr(group, "close", lambda **kwargs: calls.append(kwargs))
        monkeypatch.setattr(service_mod.signal, "getsignal", lambda sig: handlers.get(sig))
        monkeypatch.setattr(service_mod.signal, "signal", lambda sig, handler: handlers.__setitem__(sig, handler))

        assert group.join(timeout=1.0, poll_interval_sec=0.01, end_reason="term stop", handle_sigterm=True) is None
        assert calls == [{"end_services": True, "reason": "term stop"}]

    def test_join_graceful_timeout_stops_keepalive_when_close_hangs(self, monkeypatch):
        from pycloud_parallel.execution.service_session import Service

        session = SimpleNamespace(
            failed=False,
            last_error="",
            _hb_lock=threading.Lock(),
            _hb_thread=None,
        )
        group = Service(
            owner_client_id="owner-demo",
            service_name="demo-service",
            sessions={"node-1": session},
            nodes={},
        )
        stopped = []

        class _InterruptThread:
            def is_alive(self):
                return True

            def join(self, timeout=None):
                del timeout
                raise KeyboardInterrupt

        def _hang_close(**kwargs):
            del kwargs
            threading.Event().wait(1.0)

        group._hb_thread = _InterruptThread()  # noqa: SLF001
        monkeypatch.setattr(group, "close", _hang_close)
        monkeypatch.setattr(group, "_stop_keepalive", lambda: stopped.append(True))

        started = time.monotonic()
        assert group.join(timeout=1.0, poll_interval_sec=0.01, graceful_timeout_sec=0.01) is None
        elapsed = time.monotonic() - started

        assert stopped == [True]
        assert elapsed < 0.5

    def test_service_group_update_globals_prepares_values_once_for_all_nodes(self):
        from pycloud_parallel.execution.service_session import Service

        session_a = SimpleNamespace(failed=False, last_error="")
        session_a.update_globals_prepared = MagicMock(return_value=SimpleNamespace(globals_digest="sha256:same"))
        session_b = SimpleNamespace(failed=False, last_error="")
        session_b.update_globals_prepared = MagicMock(return_value=SimpleNamespace(globals_digest="sha256:same"))

        client_a = MagicMock()
        client_b = MagicMock()
        group = Service(
            owner_client_id="owner-demo",
            service_name="svc-demo",
            sessions={"node-a": session_a, "node-b": session_b},
            nodes={},
            _clients={"node-a": client_a, "node-b": client_b},
        )

        with patch(
            "pycloud_parallel.execution.managed_globals._prepare_managed_globals_batches_for_upload",
            return_value=(
                [{"cfg": {"k": "v"}}],
                {
                    "globals_batch_count": 1,
                    "batch_keys": [["cfg"]],
                    "batch_bytes": [1],
                    "staged_keys": [],
                    "inline_keys": ["cfg"],
                },
            ),
        ) as mocked_prepare:
            digest = group.update_globals({"cfg": {"k": "v"}})

        assert digest == "sha256:same"
        assert group.globals_digests == {"node-a": "sha256:same", "node-b": "sha256:same"}
        mocked_prepare.assert_called_once()
        prepare_args, prepare_kwargs = mocked_prepare.call_args
        assert prepare_args == ([client_a, client_b], {"cfg": {"k": "v"}})
        assert prepare_kwargs["effective_policy"] == group.effective_policy
        session_a.update_globals_prepared.assert_called_once_with(
            {"cfg": {"k": "v"}},
            serialization_mode=group.serialization_mode,
            effective_policy=group.effective_policy,
        )
        session_b.update_globals_prepared.assert_called_once_with(
            {"cfg": {"k": "v"}},
            serialization_mode=group.serialization_mode,
            effective_policy=group.effective_policy,
        )

    def test_service_group_update_globals_prunes_failed_nodes(self):
        from pycloud_parallel.execution.service_session import Service

        session_a = SimpleNamespace(failed=False, last_error="")
        session_a.update_globals_prepared = MagicMock(return_value=SimpleNamespace(globals_digest="sha256:same"))
        session_b = SimpleNamespace(failed=False, last_error="")
        session_b.update_globals_prepared = MagicMock(side_effect=RuntimeError("node-b unavailable"))

        client_a = MagicMock()
        client_b = MagicMock()
        group = Service(
            owner_client_id="owner-demo",
            service_name="svc-demo",
            sessions={"node-a": session_a, "node-b": session_b},
            nodes={"node-a": MagicMock(), "node-b": MagicMock()},
            _clients={"node-a": client_a, "node-b": client_b},
        )

        with patch(
            "pycloud_parallel.execution.managed_globals._prepare_managed_globals_batches_for_upload",
            return_value=(
                [{"cfg": {"k": "v"}}],
                {
                    "globals_batch_count": 1,
                    "batch_keys": [["cfg"]],
                    "batch_bytes": [1],
                    "staged_keys": [],
                    "inline_keys": ["cfg"],
                },
            ),
        ):
            digest = group.update_globals({"cfg": {"k": "v"}})

        assert digest == "sha256:same"
        assert set(group.sessions.keys()) == {"node-a"}
        assert set(group._clients.keys()) == {"node-a"}  # noqa: SLF001
        assert "node-b" in group.failures
        assert group.globals_digests == {"node-a": "sha256:same"}
        client_b.close.assert_called_once()

    def test_service_group_update_globals_skips_initializing_nodes(self):
        from pycloud_parallel.execution.service_session import Service

        session = SimpleNamespace(failed=False, last_error="", readiness="initializing")
        session.update_globals_prepared = MagicMock(side_effect=AssertionError("initializing replica must not update globals"))
        client = MagicMock()
        group = Service(
            owner_client_id="owner-demo",
            service_name="svc-demo",
            sessions={"node-init": session},
            nodes={},
            _clients={"node-init": client},
        )

        digest = group.update_globals({"cfg": {"k": "v"}})

        assert digest == ""
        assert group._last_managed_globals == {"cfg": {"k": "v"}}  # noqa: SLF001
        assert set(group.sessions) == {"node-init"}
        session.update_globals_prepared.assert_not_called()
        client.close.assert_not_called()

    def test_service_group_update_globals_allows_per_node_digests(self):
        from pycloud_parallel.execution.service_session import Service

        session_a = SimpleNamespace(failed=False, last_error="")
        session_a.update_globals_prepared = MagicMock(return_value=SimpleNamespace(globals_digest="sha256:a"))
        session_b = SimpleNamespace(failed=False, last_error="")
        session_b.update_globals_prepared = MagicMock(return_value=SimpleNamespace(globals_digest="sha256:b"))
        client_a = MagicMock()
        client_b = MagicMock()
        group = Service(
            owner_client_id="owner-demo",
            service_name="svc-demo",
            sessions={"node-a": session_a, "node-b": session_b},
            nodes={},
            _clients={"node-a": client_a, "node-b": client_b},
        )

        with patch(
            "pycloud_parallel.execution.managed_globals._prepare_managed_globals_batches_for_upload",
            return_value=(
                [{"cfg": {"k": "v"}}],
                {
                    "globals_batch_count": 1,
                    "batch_keys": [["cfg"]],
                    "batch_bytes": [1],
                    "staged_keys": [],
                    "inline_keys": ["cfg"],
                },
            ),
        ):
            digest = group.update_globals({"cfg": {"k": "v"}})

        assert digest in {"sha256:a", "sha256:b"}
        assert group.globals_digests == {"node-a": "sha256:a", "node-b": "sha256:b"}

    def test_service_group_update_globals_fails_when_all_nodes_fail(self):
        from pycloud_parallel.execution.service_session import Service

        session_a = SimpleNamespace(failed=False, last_error="")
        session_a.update_globals_prepared = MagicMock(side_effect=RuntimeError("node-a unavailable"))
        client_a = MagicMock()
        group = Service(
            owner_client_id="owner-demo",
            service_name="svc-demo",
            sessions={"node-a": session_a},
            nodes={"node-a": MagicMock()},
            _clients={"node-a": client_a},
        )

        with patch(
            "pycloud_parallel.execution.managed_globals._prepare_managed_globals_batches_for_upload",
            return_value=(
                [{"cfg": {"k": "v"}}],
                {
                    "globals_batch_count": 1,
                    "batch_keys": [["cfg"]],
                    "batch_bytes": [1],
                    "staged_keys": [],
                    "inline_keys": ["cfg"],
                },
            ),
        ):
            with pytest.raises(RuntimeError, match="update_globals failed on all nodes"):
                group.update_globals({"cfg": {"k": "v"}})

    def test_deploy_from_infocenter_clamps_worker_count_per_node_capacity(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        node_a = SimpleNamespace(
            node_id="node-a",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=10,
            capacity=10,
            queued=0,
            python_version="py3.11",
        )
        node_b = SimpleNamespace(
            node_id="node-b",
            control_addr="127.0.0.1:50062",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=7,
            capacity=7,
            queued=0,
            python_version="py3.11",
        )
        create_calls = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **kwargs):
                create_calls.append((self.target, dict(kwargs)))
                return SimpleNamespace(
                    service_id=f"svc-{self.target.rsplit(':', 1)[-1]}",
                    service_token="token",
                    http_base_url=f"http://{self.target}/svc/demo",
                    heartbeat_timeout_sec=30,
                    worker_count=int(kwargs["worker_count"]),
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=((), [node_a, node_b]),
        ), patch(
            "pycloud_parallel.controlplane.node_control_client.NodeControlClient",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_persist_session_cache",
            lambda self: None,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="svc-clamp",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                entry_module="svc_clamp",
                entry_callable="run",
                worker_count=8,
                node_count=2,
                min_success_nodes=2,
                allow_partial=False,
                session_cache_dir=str(tmp_path),
            )

        try:
            assert len(create_calls) == 2
            call_map = {target: kwargs for target, kwargs in create_calls}
            assert call_map["127.0.0.1:50061"]["worker_count"] == 8
            assert call_map["127.0.0.1:50062"]["worker_count"] == 7
        finally:
            for client in group._clients.values():  # noqa: SLF001
                client.close()

    def test_deploy_from_infocenter_ignores_inspected_stopped_routes(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        fake_node = SimpleNamespace(
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        fake_route = SimpleNamespace(
            service_name="demo-stopped-service",
            service_id="svc-old",
            status=pb2.SERVICE_STATUS_RUNNING,
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            http_base_url="http://127.0.0.1:18081/svc/svc-old",
        )
        stopped_info = SimpleNamespace(
            owner_client_id="owner-demo",
            code_version="sha256:old",
            status=pb2.SERVICE_STATUS_STOPPED,
            service_name="demo-stopped-service",
            http_base_url=fake_route.http_base_url,
            worker_count=1,
            created_at=None,
            last_heartbeat_at=None,
            lease_expire_at=None,
        )
        create_calls = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def create_service_from_bytes(self, **kwargs):
                create_calls.append(dict(kwargs))
                return SimpleNamespace(
                    service_id="svc-new",
                    service_token="token-new",
                    http_base_url="http://127.0.0.1:18081/svc/svc-new",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return SimpleNamespace(
                    ok=True,
                    accepted=True,
                    status=pb2.SERVICE_STATUS_RUNNING,
                    next_heartbeat_in_sec=15,
                    service_id=kwargs.get("service_id", ""),
                )

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=([fake_route], [fake_node]),
        ), patch.object(
            Service,
            "_inspect_existing_routes",
            return_value=([(fake_route, stopped_info)], []),
        ), patch(
            "pycloud_parallel.execution.service_session._node_control_client",
            _FakeNodeControlClient,
        ), patch(
            "pycloud_parallel.execution.service_session._new_node_control_client",
            _FakeNodeControlClient,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-stopped-service",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                runtime="py3",
                entry_module="demo_service",
                entry_callable="run",
                session_cache_dir=str(tmp_path),
            )

        try:
            assert len(create_calls) == 1
            assert create_calls[0]["service_name"] == "demo-stopped-service"
        finally:
            group.close(end_services=False)

    def test_deploy_from_infocenter_redeploys_when_reuse_heartbeat_hits_stopped_service(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.execution.support import _artifact_code_version
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        blob = b"def run(**_kwargs):\n    return {'ok': True}\n"
        effective_code_version = _artifact_code_version(
            blob=blob,
            runtime="py3",
            entry_module="demo_service",
            entry_callable="run",
            package_format="py",
            export_mode="all",
        )
        fake_node = SimpleNamespace(
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        fake_route = SimpleNamespace(
            service_name="demo-race-service",
            service_id="svc-old",
            status=pb2.SERVICE_STATUS_RUNNING,
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            http_base_url="http://127.0.0.1:18081/svc/svc-old",
        )
        running_info = SimpleNamespace(
            owner_client_id="owner-demo",
            code_version=effective_code_version,
            status=pb2.SERVICE_STATUS_RUNNING,
            service_name="demo-race-service",
            http_base_url=fake_route.http_base_url,
            worker_count=1,
            created_at=None,
            last_heartbeat_at=None,
            lease_expire_at=None,
        )
        create_calls = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def heartbeat_service(self, **kwargs):
                if kwargs.get("service_id") == "svc-old":
                    raise RuntimeError("service is stopped")
                return SimpleNamespace(
                    ok=True,
                    accepted=True,
                    status=pb2.SERVICE_STATUS_RUNNING,
                    next_heartbeat_in_sec=15,
                    service_id=kwargs.get("service_id", ""),
                )

            def create_service_from_bytes(self, **kwargs):
                create_calls.append(dict(kwargs))
                return SimpleNamespace(
                    service_id="svc-new",
                    service_token="token-new",
                    http_base_url="http://127.0.0.1:18081/svc/svc-new",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=([fake_route], [fake_node]),
        ), patch.object(
            Service,
            "_inspect_existing_routes",
            return_value=([(fake_route, running_info)], []),
        ), patch(
            "pycloud_parallel.execution.service_session._node_control_client",
            _FakeNodeControlClient,
        ), patch(
            "pycloud_parallel.execution.service_session._new_node_control_client",
            _FakeNodeControlClient,
        ), patch(
            "pycloud_parallel.execution.service_session._load_service_session_cache",
            return_value={
                "artifact_code_version": effective_code_version,
                "nodes": {
                    "node-1-inst": {
                        "service_id": "svc-old",
                        "service_token": "token-old",
                        "http_base_url": fake_route.http_base_url,
                        "worker_count": 1,
                        "heartbeat_timeout_sec": 30,
                    }
                },
            },
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-race-service",
                source=blob,
                runtime="py3",
                entry_module="demo_service",
                entry_callable="run",
                session_cache_dir=str(tmp_path),
            )

        try:
            assert len(create_calls) == 1
            assert create_calls[0]["service_name"] == "demo-race-service"
        finally:
            group.close(end_services=False)

    def test_deploy_from_infocenter_keeps_partially_reused_service_group(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.execution.support import _artifact_code_version
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        blob = b"def run(**_kwargs):\n    return {'ok': True}\n"
        effective_code_version = _artifact_code_version(
            blob=blob,
            runtime="py3",
            entry_module="demo_service",
            entry_callable="run",
            package_format="py",
            export_mode="all",
        )
        fake_nodes = [
            SimpleNamespace(
                node_id="node-1",
                node_instance_id="node-1-inst",
                control_addr="127.0.0.1:50061",
                healthy=True,
                schedulable=True,
                drain=False,
                service_worker_available=2,
                capacity=2,
                queued=0,
                python_version="py3.11",
            ),
            SimpleNamespace(
                node_id="node-2",
                node_instance_id="node-2-inst",
                control_addr="127.0.0.1:50062",
                healthy=True,
                schedulable=True,
                drain=False,
                service_worker_available=2,
                capacity=2,
                queued=0,
                python_version="py3.11",
            ),
        ]
        fake_routes = [
            SimpleNamespace(
                service_name="demo-partial-reuse-service",
                service_id="svc-node-1",
                status=pb2.SERVICE_STATUS_RUNNING,
                node_id="node-1",
                node_instance_id="node-1-inst",
                control_addr="127.0.0.1:50061",
                http_base_url="http://127.0.0.1:18081/svc/svc-node-1",
                worker_count=1,
            ),
            SimpleNamespace(
                service_name="demo-partial-reuse-service",
                service_id="svc-node-2",
                status=pb2.SERVICE_STATUS_RUNNING,
                node_id="node-2",
                node_instance_id="node-2-inst",
                control_addr="127.0.0.1:50062",
                http_base_url="http://127.0.0.1:18082/svc/svc-node-2",
                worker_count=1,
            ),
        ]
        running_infos = [
            SimpleNamespace(
                owner_client_id="owner-demo",
                code_version=effective_code_version,
                status=pb2.SERVICE_STATUS_RUNNING,
                service_name="demo-partial-reuse-service",
                http_base_url=route.http_base_url,
                worker_count=1,
                created_at=None,
                last_heartbeat_at=None,
                lease_expire_at=None,
            )
            for route in fake_routes
        ]
        create_calls = []
        heartbeat_calls = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def heartbeat_service(self, **kwargs):
                heartbeat_calls.append((self.target, dict(kwargs)))
                if self.target.endswith("50062"):
                    raise RuntimeError("service is stopped")
                return SimpleNamespace(
                    status=pb2.SERVICE_STATUS_RUNNING,
                    next_heartbeat_in_sec=15,
                )

            def create_service_from_bytes(self, **kwargs):
                create_calls.append(dict(kwargs))
                return SimpleNamespace(
                    service_id="svc-new",
                    service_token="token-new",
                    http_base_url="http://127.0.0.1:18083/svc/svc-new",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=(fake_routes, fake_nodes),
        ), patch.object(
            Service,
            "_inspect_existing_routes",
            return_value=(list(zip(fake_routes, running_infos)), []),
        ), patch(
            "pycloud_parallel.execution.service_session._node_control_client",
            _FakeNodeControlClient,
        ), patch(
            "pycloud_parallel.execution.service_session._new_node_control_client",
            _FakeNodeControlClient,
        ), patch(
            "pycloud_parallel.execution.service_session._load_service_session_cache",
            return_value={
                "artifact_code_version": effective_code_version,
                "nodes": {
                    "node-1-inst": {
                        "service_id": "svc-node-1",
                        "service_token": "token-node-1",
                        "http_base_url": fake_routes[0].http_base_url,
                        "worker_count": 1,
                        "heartbeat_timeout_sec": 30,
                    },
                    "node-2-inst": {
                        "service_id": "svc-node-2",
                        "service_token": "token-node-2",
                        "http_base_url": fake_routes[1].http_base_url,
                        "worker_count": 1,
                        "heartbeat_timeout_sec": 30,
                    },
                },
            },
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-partial-reuse-service",
                source=blob,
                runtime="py3",
                entry_module="demo_service",
                entry_callable="run",
                node_count=2,
                min_success_nodes=1,
                session_cache_dir=str(tmp_path),
            )

        try:
            assert len(create_calls) == 0
            assert [target for target, _kwargs in heartbeat_calls] == ["127.0.0.1:50061", "127.0.0.1:50062"]
            assert list(group.sessions.keys()) == ["node-1-inst"]
            assert "node-2-inst" in group.failures
            assert group._compensation_spec is not None  # noqa: SLF001
            assert group._compensation_spec["node_count"] == 2  # noqa: SLF001
        finally:
            group.close(end_services=False)

    def test_deploy_from_infocenter_replaces_different_code_using_cached_token(self, tmp_path):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        fake_node = SimpleNamespace(
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )
        fake_route = SimpleNamespace(
            service_name="demo-replace-service",
            service_id="svc-old",
            status=pb2.SERVICE_STATUS_RUNNING,
            node_id="node-1",
            node_instance_id="node-1-inst",
            control_addr="127.0.0.1:50061",
            http_base_url="http://127.0.0.1:18081/svc/svc-old",
        )
        running_info = SimpleNamespace(
            owner_client_id="owner-demo",
            code_version="sha256:old-code",
            status=pb2.SERVICE_STATUS_RUNNING,
            service_name="demo-replace-service",
            http_base_url=fake_route.http_base_url,
            worker_count=1,
            created_at=None,
            last_heartbeat_at=None,
            lease_expire_at=None,
        )
        operations = []

        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def end_service(self, **kwargs):
                operations.append(("end", self.target, dict(kwargs)))

            def create_service_from_bytes(self, **kwargs):
                operations.append(("create", self.target, dict(kwargs)))
                return SimpleNamespace(
                    service_id="svc-new",
                    service_token="token-new",
                    http_base_url="http://127.0.0.1:18081/svc/svc-new",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        with patch(
            "pycloud_parallel.execution.service_session._retry_infocenter_request",
            return_value=([fake_route], [fake_node]),
        ), patch.object(
            Service,
            "_inspect_existing_routes",
            return_value=([(fake_route, running_info)], []),
        ), patch(
            "pycloud_parallel.execution.service_session._node_control_client",
            _FakeNodeControlClient,
        ), patch(
            "pycloud_parallel.execution.service_session._new_node_control_client",
            _FakeNodeControlClient,
        ), patch(
            "pycloud_parallel.execution.service_session._load_service_session_cache",
            return_value={
                "artifact_code_version": "sha256:old-code",
                "nodes": {
                    "node-1-inst": {
                        "service_id": "svc-old",
                        "service_token": "token-old",
                        "http_base_url": fake_route.http_base_url,
                        "worker_count": 1,
                        "heartbeat_timeout_sec": 30,
                    }
                },
            },
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ):
            group = Service._deploy_from_infocenter(
                infocenter_target="127.0.0.1:50051",
                owner_client_id="owner-demo",
                service_name="demo-replace-service",
                source=b"def run(**_kwargs):\n    return {'ok': True}\n",
                runtime="py3",
                entry_module="demo_service",
                entry_callable="run",
                session_cache_dir=str(tmp_path),
            )

        try:
            assert [item[0] for item in operations] == ["end", "create"]
            assert operations[0][2]["service_id"] == "svc-old"
            assert operations[0][2]["service_token"] == "token-old"
            assert operations[1][2]["service_name"] == "demo-replace-service"
        finally:
            group.close(end_services=False)

    @staticmethod
    def _fake_deploy_node(node_instance_id: str) -> SimpleNamespace:
        return SimpleNamespace(
            node_id="node-1",
            node_instance_id=node_instance_id,
            control_addr="127.0.0.1:50061",
            healthy=True,
            schedulable=True,
            drain=False,
            service_worker_available=2,
            capacity=2,
            queued=0,
            python_version="py3.11",
        )

    @staticmethod
    def _fake_active_route(service_name: str, node_instance_id: str) -> SimpleNamespace:
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        return SimpleNamespace(
            service_name=service_name,
            service_id="svc-old",
            status=pb2.SERVICE_STATUS_RUNNING,
            node_id="node-1",
            node_instance_id=node_instance_id,
            control_addr="127.0.0.1:50061",
            http_base_url="http://127.0.0.1:18081/svc/svc-old",
        )

    @staticmethod
    def _inspect_redeploy_client(status_error: str, create_calls):
        class _FakeNodeControlClient:
            def __init__(self, target: str, *, timeout_sec: float = 10.0) -> None:
                self.target = target
                self.timeout_sec = timeout_sec

            def get_service_status(self, *, service_id: str):
                del service_id
                raise RuntimeError(status_error)

            def create_service_from_bytes(self, **kwargs):
                create_calls.append(dict(kwargs))
                from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

                return SimpleNamespace(
                    service_id="svc-new",
                    service_token="token-new",
                    http_base_url="http://127.0.0.1:18081/svc/svc-new",
                    heartbeat_timeout_sec=30,
                    worker_count=1,
                    status=pb2.SERVICE_STATUS_RUNNING,
                )

            def heartbeat_service(self, **kwargs):
                return _fake_service_heartbeat_response(kwargs.get("service_id", ""))

            def close(self) -> None:
                return None

        return _FakeNodeControlClient

    @staticmethod
    def _deploy_inspect_reconnect_case(tmp_path, *, service_name: str, timeout_sec: float = 10.0):
        return Service._deploy_from_infocenter(
            infocenter_target="127.0.0.1:50051",
            owner_client_id="owner-demo",
            service_name=service_name,
            source=b"def run(**_kwargs):\n    return {'ok': True}\n",
            runtime="py3",
            entry_module="demo_service",
            entry_callable="run",
            timeout_sec=timeout_sec,
            session_cache_dir=str(tmp_path),
        )

    def _run_inspect_redeploy_case(
        self,
        tmp_path,
        *,
        service_name: str,
        status_error: str,
        old_instance_id: str,
        new_instance_id: str,
    ):
        old_route = self._fake_active_route(service_name, old_instance_id)
        new_node = self._fake_deploy_node(new_instance_id)
        create_calls = []
        lost_calls = []
        client_cls = self._inspect_redeploy_client(status_error, create_calls)
        discovery_results = [
            ([old_route], [new_node], [new_node]),
            ([], [new_node], [new_node]),
        ]

        def _fake_retry(*args, **kwargs):
            del args, kwargs
            return discovery_results.pop(0)

        retry_patch = (
            patch(
                "pycloud_parallel.execution.service_session._retry_infocenter_request",
                side_effect=_fake_retry,
            )
            if old_instance_id != new_instance_id
            else patch(
                "pycloud_parallel.execution.service_session._retry_infocenter_request",
                return_value=discovery_results[0],
            )
        )

        with retry_patch, patch(
            "pycloud_parallel.execution.service_session._node_control_client",
            client_cls,
        ), patch(
            "pycloud_parallel.execution.service_session._new_node_control_client",
            client_cls,
        ), patch.object(
            Service,
            "_start_keepalive",
            lambda self, interval_sec=None: None,
        ), patch(
            "pycloud_parallel.execution.service_session._mark_infocenter_node_lost_on_identity_mismatch",
            side_effect=lambda **kwargs: (lost_calls.append(dict(kwargs)), True)[1],
        ):
            group = self._deploy_inspect_reconnect_case(tmp_path, service_name=service_name)

        try:
            return create_calls, lost_calls
        finally:
            group.close(end_services=False)

    def test_deploy_from_infocenter_redeploys_when_inspected_route_is_service_not_found(self, tmp_path):
        create_calls, lost_calls = self._run_inspect_redeploy_case(
            tmp_path,
            service_name="demo-stale-route-service",
            status_error="service not found",
            old_instance_id="node-1-inst",
            new_instance_id="node-1-inst",
        )
        assert len(create_calls) == 1
        assert create_calls[0]["service_name"] == "demo-stale-route-service"
        assert lost_calls == []

    def test_deploy_from_infocenter_marks_old_instance_lost_after_inspect_identity_mismatch(self, tmp_path):
        create_calls, lost_calls = self._run_inspect_redeploy_case(
            tmp_path,
            service_name="demo-identity-redeploy",
            status_error="node control_addr instance mismatch",
            old_instance_id="node-1-old",
            new_instance_id="node-1-new",
        )
        assert len(lost_calls) == 1
        assert lost_calls[0]["node_instance_id"] == "node-1-old"
        assert len(create_calls) == 1
        assert create_calls[0]["expected_node_instance_id"] == "node-1-new"

    def test_deploy_from_infocenter_retries_stale_connection_refused_route_and_redeploys(self, tmp_path):
        create_calls, lost_calls = self._run_inspect_redeploy_case(
            tmp_path,
            service_name="demo-conn-refused-redeploy",
            status_error="connection refused",
            old_instance_id="node-1-old",
            new_instance_id="node-1-new",
        )
        assert len(create_calls) == 1
        assert create_calls[0]["expected_node_instance_id"] == "node-1-new"
        assert lost_calls == []

    def test_inspect_existing_routes_rejects_startup_http_only_route(self):
        from pycloud_parallel.execution.service_session import Service
        from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2

        route = SimpleNamespace(
            service_name="calc_asset_ratio",
            service_id="calc-asset-ratio-startup-1",
            status=pb2.SERVICE_STATUS_RUNNING,
            node_id="startup-node",
            node_instance_id="startup-node-inst",
            control_addr="",
            http_base_url="http://127.0.0.1:18080/svc/calc-asset-ratio-startup-1",
        )

        with patch("pycloud_parallel.execution.service_session._node_control_client") as mocked_client:
            with pytest.raises(RuntimeError, match="startup/http-only service route"):
                Service._inspect_existing_routes(active_routes=[route], timeout_sec=1.0)

        mocked_client.assert_not_called()

    def test_async_call_all_interface(self):
        """测试异步 call_all 接口。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="test-service",
            sessions={},
            nodes={},
        )
        mock_results = [("node1", {"result": 49}, None)]
        group.acall_all = AsyncMock(return_value=mock_results)

        async def test():
            results = await group.call_all("square", x=7)
            assert len(results) == 1
            assert results[0][1] == {"result": 49}

        asyncio.run(test())


class TestIntegration:
    """集成测试，测试完整的调用流程。"""

    def test_full_async_flow(self):
        """测试完整的异步调用流程。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        # 模拟 session
        mock_session = MagicMock()
        mock_method_info = MagicMock()
        mock_method_info.method = "square"
        mock_session.list_methods.return_value = [mock_method_info]

        # 模拟 group
        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="compute-service",
            sessions={"node1": mock_session, "node2": MagicMock()},
            nodes={"node1": MagicMock(), "node2": MagicMock()},
        )

        # 模拟 acall_balanced
        async def mock_acall(method, payload, **kwargs):
            if method == "square":
                x = payload.get("x", 0)
                return ("node1", {"data": {"x": x, "y": x * x}})
            raise ValueError(f"Unknown method: {method}")

        group.acall_balanced = mock_acall

        async def run_test():
            # 调用远程方法，就像本地函数一样
            result1 = await group.square(x=7)
            assert result1 == {"x": 7, "y": 49}

            result2 = await group.square(x=10)
            assert result2 == {"x": 10, "y": 100}

        asyncio.run(run_test())

    def test_full_sync_flow(self):
        """测试完整的同步调用流程。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        # 模拟 session
        mock_session = MagicMock()
        mock_method_info = MagicMock()
        mock_method_info.method = "square"
        mock_session.list_methods.return_value = [mock_method_info]

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="compute-service",
            sessions={"node1": mock_session},
            nodes={"node1": MagicMock()},
        )

        def mock_call(method, payload, **kwargs):
            if method == "square":
                x = payload.get("x", 0)
                return ("node1", {"data": {"x": x, "y": x * x}})
            raise ValueError(f"Unknown method: {method}")

        group.call_balanced = mock_call

        # 同步调用
        result = group.square.sync(x=5)
        assert result == {"x": 5, "y": 25}

    def test_full_broadcast_flow(self):
        """测试完整的广播调用流程。"""
        from pycloud_parallel import Service as OwnerServiceFacade

        # 模拟 session
        mock_session = MagicMock()
        mock_method_info = MagicMock()
        mock_method_info.method = "square"
        mock_session.list_methods.return_value = [mock_method_info]

        group = OwnerServiceFacade(
            owner_client_id="test",
            service_name="compute-service",
            sessions={"node1": mock_session, "node2": MagicMock()},
            nodes={"node1": MagicMock(), "node2": MagicMock()},
        )

        async def mock_acall_all(method, payload, **kwargs):
            return [
                ("node1", {"data": {"x": 7, "y": 49}}, None),
                ("node2", {"data": {"x": 7, "y": 49}}, None),
            ]

        group.acall_all = mock_acall_all

        async def run_test():
            results = await group.square.broadcast(x=7)

            assert len(results) == 2
            for node_id, result, error in results:
                assert error is None
                assert result == {"x": 7, "y": 49}

        asyncio.run(run_test())


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


def test_local_ipc_slow_call_uses_call_timeout_and_preserves_registry(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.local_ipc import LocalServiceClient, start_local_service_ipc

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "ipc"))

    class Node:
        node_id = node_instance_id = "slow-test"
        methods = ["run"]
        object_dir = tmp_path / "objects"

        def call_balanced(self, method, payload, **kwargs):
            time.sleep(payload["delay"])
            return self.node_id, {"ok": True, "data": 42}

    server = start_local_service_ipc(node=Node(), service_name="slow-test")
    client = LocalServiceClient(service_name="slow-test", timeout_sec=0.1)
    try:
        assert client.call(method="run", payload={"delay": 0.2}, timeout_sec=2)["data"] == 42
        with pytest.raises(TimeoutError):
            client.call(method="run", payload={"delay": 0.2}, timeout_sec=0.1)
        other = LocalServiceClient(service_name="slow-test", timeout_sec=1)
        try:
            assert other.call(method="run", payload={"delay": 0})["data"] == 42
        finally:
            other.close()
    finally:
        client.close()
        server.close()

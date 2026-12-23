"""Owner recovery while a batch is running and registry recovery after state loss."""
from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import pytest

from pycloud_parallel import TaskPool
from pycloud_parallel.controlplane.hooks import InMemoryResultHook
from pycloud_parallel.execution import task_pool
from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb


class Peer:
    kind = "task_pool"
    owner_client_id = "owner"
    pool_name = "calc"
    pool_token = "token"
    worker_count = alive_workers = 1
    heartbeat_timeout_sec = 30
    heartbeat_failure_threshold = 1
    code_version = "test"

    def __init__(self, name):
        self.pool_id = name
        self.online = True
        self.submitted = []
        self.hook = InMemoryResultHook()
        self._client = SimpleNamespace(close=lambda: None, fetch_result_data=lambda result: name)

    def submit_tasks(self, tasks, **kw):
        if not self.online:
            raise ConnectionRefusedError("unreachable")
        for task in tasks:
            self.submitted.append(task.task_id)
            self.hook.push(self.pool_id, pb.TaskResult(task_id=task.task_id, status=pb.TASK_STATUS_SUCCEEDED))
        return pb.SubmitTasksResponse(ok=True, accepted=[pb.TaskAccepted(task_id=t.task_id) for t in tasks])

    def pull_results(self, **kw):
        if not self.online:
            raise ConnectionRefusedError("unreachable")
        batch, cursor = self.hook.pull(self.pool_id, **kw)
        return pb.PullResultsResponse(ok=True, results=batch, next_cursor=cursor)

    def heartbeat(self, **kw):
        if not self.online:
            raise ConnectionRefusedError("unreachable")
        return pb.HeartbeatTaskPoolResponse(ok=True, accepted=True)

    def close(self, **kw):
        pass

    def cancel_job(self, **kw):
        return pb.CancelJobResponse(ok=True)


def _node(instance, name="worker"):
    return SimpleNamespace(node_instance_id=instance, node_id=name, control_addr="127.0.0.1:12345",
                           healthy=True, schedulable=True, capacity=1, inflight=0, credit=50)


def _discovery(monkeypatch, session, nodes, desired=1):
    class Registry:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def select_task_nodes(self, **kw):
            return nodes

    requests = []

    def create(**kw):
        requests.append(kw)
        return Peer("replacement-" + str(len(requests)))

    monkeypatch.setattr(task_pool, "_infocenter_client", lambda *a, **kw: Registry())
    monkeypatch.setattr(task_pool, "_new_node_control_client",
                        lambda *a, **kw: SimpleNamespace(create_task_pool_from_bytes=create, close=lambda: None))
    session._configure_dynamic_compensation(dict(infocenter_target="registry", node_count=desired, pool_name="calc",
                                                   blob=b"def run(): pass", entry_module="calc", owner_client_id="owner"))
    return requests


def _batch(session, count=6):
    return session.imap_unordered([{"x": i} for i in range(count)], max_in_flight=1,
                                  wait_ms=5, timeout_sec=2, retry_backoff_ms=0)


@pytest.mark.parametrize("new_key", ["new-instance", "old-instance"])
def test_running_batch_replays_old_pending_task_and_uses_replacement(monkeypatch, new_key):
    old = Peer("original")
    session = TaskPool(pools={"old-instance": old}, nodes={"old-instance": _node("old-instance")}, job_id="job", task_method="run")
    requests = _discovery(monkeypatch, session, [_node(new_key)])
    stream = _batch(session)
    try:
        assert next(stream) == (0, "original")
        assert len(old.submitted) == 2  # task 1 is already in flight
        session._record_terminal_heartbeat_failure("old-instance", old, RuntimeError("task pool not found"))
        assert session.try_compensate_replicas() == 1
        assert requests[0]["expected_node_instance_id"] == new_key
        assert list(stream) == [(i, "replacement-1") for i in range(1, 6)]
        assert session.node_lost_replayed_tasks == 1
        assert not session._pending_task_ids
    finally:
        stream.close()
        session.close()


def test_running_batch_accepts_new_capacity_without_losing_original(monkeypatch):
    peer = Peer("first")
    session = TaskPool(pools={"a": peer}, nodes={"a": _node("a", "one")}, job_id="job", task_method="run")
    _discovery(monkeypatch, session, [_node("a", "one"), _node("b", "two")], desired=2)
    stream = session.imap_unordered([{"x": i} for i in range(18)], max_in_flight=4, timeout_sec=2, wait_ms=5)
    try:
        results = [next(stream)]
        assert session.try_compensate_replicas() == 1
        results.extend(stream)
        assert sorted(i for i, _ in results) == list(range(18))
        assert {name for _, name in results} == {"first", "replacement-1"}
    finally:
        stream.close()
        session.close()


def test_single_node_short_disconnect_keeps_receipts_and_resumes():
    peer = Peer("one")
    session = TaskPool(pools={"a": peer}, nodes={}, job_id="job", task_method="run")
    session._start_keepalive(interval_sec=0.05)
    stream = _batch(session)
    try:
        assert next(stream) == (0, "one")
        peer.online = False
        restored = threading.Timer(0.35, lambda: setattr(peer, "online", True))
        restored.start()
        assert list(stream) == [(i, "one") for i in range(1, 6)]
        assert len(peer.submitted) == 6
        assert not session._owner_node_blacklist
        assert not peer.hook._unacked
    finally:
        peer.online = True
        stream.close()
        session.close()


def test_repeated_pool_loss_gets_distinct_create_ids(monkeypatch):
    session = TaskPool(pools={}, nodes={}, job_id="job", task_method="run")
    requests = _discovery(monkeypatch, session, [_node("a")])
    try:
        for _ in range(2):
            assert session.try_compensate_replicas() == 1
            session._record_terminal_heartbeat_failure("a", session._pools["a"], RuntimeError("task pool not found"))
        assert requests[0]["create_request_id"] != requests[1]["create_request_id"]
        assert all(request["wait_ready"] for request in requests)
    finally:
        session.close()


def test_registrar_wakes_after_background_failure_and_restores_inventory(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.infocenter_http import InfoCenterHttpServer
    from pycloud_parallel.controlplane.infocenter_state import InfoCenterState
    from pycloud_parallel.controlplane.nodecontrol_state import NodeControlState
    from pycloud_parallel.controlplane.registrar import NodeInfoCenterRegistrar

    registry = InfoCenterState(lease_ttl_sec=90, heartbeat_interval_sec=30)
    server = InfoCenterHttpServer(bind="127.0.0.1:0", state=registry)
    server.start()
    node = NodeControlState(node_id="worker", worker_capacity=1, artifact_dir=str(tmp_path),
                            enable_service_session=False, enable_internal_executor=False)
    registrar = NodeInfoCenterRegistrar(infocenter_addr=server.base_url, node_id="worker", state=node,
                                       control_addr="127.0.0.1:50061", capacity=1, queue_capacity=2,
                                       fallback_heartbeat_sec=30)
    try:
        assert registrar.sync_now()
        with registry._lock:
            registry._nodes.clear()
        registrar.start()
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            with registry._lock:
                if node.node_instance_id in registry._nodes:
                    break
            time.sleep(0.02)
        with registry._lock:
            assert node.node_instance_id in registry._nodes
        assert registrar._registered
    finally:
        registrar.close(mark_lost=False)
        node.close()
        server.stop()


def test_manual_collector_preserves_receipt_during_outage():
    peer = Peer("one")
    session = TaskPool(pools={"a": peer}, nodes={}, task_method="run", job_id="job")
    try:
        submitted = session.submit_payloads([{"x": 1}])
        peer.online = False
        assert session.collect_data(timeout_sec=0.1, wait_ms=5) == []
        assert session._pending_result_count() == 1
        peer.online = True
        assert session.collect_data(timeout_sec=1) == [(submitted.accepted[0].task_id, "one")]
        assert len(peer.submitted) == 1
    finally:
        session.close()


def test_unavailable_globals_do_not_expose_unprepared_pool(monkeypatch):
    session = TaskPool(pools={}, nodes={}, job_id="job", task_method="run")
    _discovery(monkeypatch, session, [_node("a")])
    session._last_managed_globals = {"value": 1}

    def fail(*args):
        raise ConnectionRefusedError("connection refused")

    monkeypatch.setattr(session, "_update_globals_targets", fail)
    try:
        assert session.try_compensate_replicas() == 0
        assert not session._available_pool_node_ids()
        monkeypatch.setattr(session, "_update_globals_targets", lambda *a: {"a": "fresh"})
        assert session.try_compensate_replicas() == 1
        assert session._available_pool_node_ids() == ["a"]
    finally:
        session.close()


def test_live_http_batch_switches_to_reregistered_worker(tmp_path, monkeypatch):
    from test_task_pool_integration import _start_nodecontrol_server, _register_node
    from pycloud_parallel.controlplane.infocenter_http import InfoCenterHttpServer

    monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")
    monkeypatch.setenv("no_proxy", "localhost,127.0.0.1")
    info = InfoCenterHttpServer(bind="127.0.0.1:0")
    info.start()
    first, address, original = _start_nodecontrol_server("worker", str(tmp_path / "one"))
    second, new_address, replacement = _start_nodecontrol_server("worker", str(tmp_path / "two"))
    try:
        _register_node(info.base_url, node_id="worker", control_addr=address, state=original)
        with TaskPool._from_infocenter(
            infocenter_target=info.base_url, job_id="rejoin", entry_module="rejoin_demo", entry_callable="run",
            source=b"factor=1\ndef run(x): return x*factor\n", worker_count=1, node_count=1, tags=["compute"],
            managed_global_names=["factor"], timeout_sec=10,
        ) as session:
            session.update_globals({"factor": 7})
            stream = session.imap_unordered([{"x": value} for value in range(1, 7)], max_in_flight=1,
                                             wait_ms=50, result_timeout_sec=16)
            assert next(stream) == (0, 7)
            info.state.mark_node_lost(original.node_instance_id, reason="worker restart")
            _register_node(info.base_url, node_id="worker", control_addr=new_address, state=replacement)
            session._pools[original.node_instance_id].close(reason="worker restart")
            session._wake_keepalive()
            deadline = time.monotonic() + 15
            while replacement.node_instance_id not in session._active_replica_snapshot() and time.monotonic() < deadline:
                time.sleep(0.05)
            assert replacement.node_instance_id in session._active_replica_snapshot(), session.failures
            assert list(stream) == [(i, (i + 1) * 7) for i in range(1, 6)]
            assert session.node_lost_replayed_tasks == 1
    finally:
        first.stop()
        original.close()
        second.stop()
        replacement.close()
        info.stop()


def test_manual_receipts_report_confirmed_loss_once_and_keep_buffered_data():
    peer = Peer("one")
    session = TaskPool(pools={"a": peer}, nodes={}, task_method="run", job_id="job")
    try:
        first, second = session.submit_payloads([{"x": 1}, {"x": 2}]).accepted
        batch = session._pull_result_batch("a", limit=1, wait_ms=0)
        session._buffered_result_items.append(("a", batch.results[0]))
        session._record_terminal_heartbeat_failure("a", peer, RuntimeError("task pool not found"))
        session._remove_owner_replica("a", reason="confirmed replacement")
        results = session.collect_results(timeout_sec=1)
        assert [(item.task_id, item.status) for item in results] == [
            (first.task_id, pb.TASK_STATUS_SUCCEEDED), (second.task_id, pb.TASK_STATUS_FAILED_INFRA),
        ]
        assert session.node_lost_failed_tasks == 1
        assert not session._pending_task_ids
    finally:
        session.close()


def test_ack_poll_timeout_is_independent_of_long_execution_rpc(monkeypatch):
    from pycloud_parallel.controlplane.node_control_http import HttpNodeControlClient

    client = HttpNodeControlClient("127.0.0.1:5055", timeout_sec=600)
    observed = []

    def receive(*args, timeout_sec):
        observed.append(timeout_sec)
        return {"ok": True}, b""

    monkeypatch.setattr(client, "_json_to_binary_sidecar", receive)
    try:
        for cursor in ("ack:0", "finish:ack:1", ""):
            client.pull_pool_results(pool_id="p", pool_token="t", wait_ms=500, cursor=cursor)
        assert observed == [5.5, 5.5, 600]
    finally:
        client.close()


def test_unavailable_inventory_does_not_drop_healthy_probe():
    peer = Peer("one")
    session = TaskPool(pools={"a": peer}, nodes={}, task_method="run", job_id="job")
    try:
        session._record_heartbeat_failure("a", peer, TimeoutError("offline"))
        session._compensation_deferred_by_retry_probe(active=set(), desired=1,
                                                       current_node_instance_ids=set(), candidate_node_instance_ids=set())
        session._mark_replica_heartbeat_success("a", peer)
        assert session._available_pool_node_ids() == ["a"]
    finally:
        session.close()


def test_job_status_and_progress_show_outage_then_recovery(monkeypatch):
    from pycloud_parallel.controlplane.job_queue import JobQueueManager

    peer = Peer("one")
    session = TaskPool(pools={"a": peer}, nodes={}, task_method="run", job_id="job")
    q = JobQueueManager(state_dir="")
    job = q.submit_job({"job_mode": "hooks", "job_id": "job"})
    job.status = "RUNNING"
    job.checkpoint["phase"] = "running_tasks"
    q._current_executor = session
    q._running_job_id = "job"
    phases = []

    def progress(event):
        phases.append(event.phase)
        if event.phase == "reconnecting":
            checkpoint = q.get_job("job").checkpoint
            assert checkpoint["phase"] == "reconnecting"
            assert (checkpoint["active_nodes"], checkpoint["target_nodes"]) == (0, 1)
            peer.online = True
            session._mark_replica_heartbeat_success("a", peer)

    try:
        stream = session.imap_unordered([{"x": i} for i in range(4)], progress=progress, max_in_flight=1,
                                         wait_ms=5, timeout_sec=2)
        assert next(stream) == (0, "one")
        peer.online = False
        assert list(stream) == [(i, "one") for i in range(1, 4)]
        assert "running" in phases[phases.index("reconnecting") + 1:]
        assert q.get_job("job").checkpoint["active_nodes"] == 1
        assert job.checkpoint["phase"] == "running_tasks"
    finally:
        q.close()


def test_retry_probe_restart_does_not_reset_lease_age(monkeypatch):
    peer = Peer("one")
    session = TaskPool(pools={"a": peer}, nodes={}, task_method="run", job_id="job")
    try:
        session._record_heartbeat_failure("a", peer, TimeoutError("offline"))
        session._retry_probe_entered_at["a"] -= 40
        session._record_heartbeat_failure("a", peer, TimeoutError("offline"))
        assert session._expire_retry_probe_replicas() == {"a"}
    finally:
        session.close()


def test_running_batch_reuses_same_worker_after_failover(monkeypatch):
    primary, backup = Peer("primary"), Peer("backup")
    session = TaskPool(pools={"a": primary, "b": backup}, nodes={}, task_method="run", job_id="job")

    def prefer_primary(candidates, *, state, **kwargs):
        allowed = [c for c in candidates if c.healthy and c.id not in state.disabled_candidates]
        return min(allowed, key=lambda c: c.id)

    monkeypatch.setattr(task_pool, "select_one_candidate", prefer_primary)
    stream = _batch(session)
    try:
        assert next(stream) == (0, "primary")
        primary.online = False
        assert next(stream) == (1, "backup")
        primary.online = True
        session._mark_replica_heartbeat_success("a", primary)
        rest = list(stream)
        assert [index for index, _ in rest] == [2, 3, 4, 5]
        assert rest[-1] == (5, "primary")
        assert session.node_lost_replayed_tasks == 1
    finally:
        stream.close()
        session.close()

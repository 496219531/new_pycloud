from __future__ import annotations

import base64
import threading
import time
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from pycloud_parallel import TaskPool
from pycloud_parallel.controlplane import job_queue, local_ipc
from pycloud_parallel.controlplane.hooks import InMemoryResultHook
from pycloud_parallel.controlplane.job_queue import JobQueueManager
from pycloud_parallel.controlplane.result_container import load_result_bundle, write_result_container
from pycloud_parallel.controlplane.state_time import utc_now
from pycloud_parallel.data.ref import DataRef
from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb


def payload(job_id, **kwargs):
    code = b"def run(**kwargs): return 1\ndef task_generator(**kwargs): return [{'x':1}]\n"
    return dict(job_id=job_id, entry_module="test_job_recovery_module",
                task_generator_callable="task_generator", blob_b64=base64.b64encode(code).decode(), **kwargs)


def wait_terminal(state):
    deadline = time.monotonic() + 8
    while state.status in ("WAITING", "RUNNING") and time.monotonic() < deadline:
        time.sleep(0.01)
    assert state.status not in ("WAITING", "RUNNING"), state.error


def make_session(**kwargs):
    node = SimpleNamespace(owner_client_id="test", worker_count=1, code_version="test", heartbeat_timeout_sec=30,
                           _client=SimpleNamespace(fetch_result_data=lambda *args, **kw: 42), **kwargs)
    return TaskPool(pools={"node": node}, nodes={}, job_id="j", task_method="run")


def test_failed_code_download_does_not_block_next_job():
    queue = JobQueueManager()
    bad = queue.submit_job(dict(job_id="bad", job_mode="hooks", blob_b64="a"))
    following = queue.submit_job(dict(job_id="next", job_mode="hooks"))
    try:
        queue.start(controlplane_target="local")
        wait_terminal(following)
        assert bad.status == "FAILED" and bad.finished_at and bad.error
        assert "requires blob" in following.error
        assert queue._thread.is_alive()
    finally:
        queue.close()


def test_duplicate_submit_cannot_replace_running_job():
    queue = JobQueueManager()
    first = queue.submit_job(payload("j", client_id="a"), auth_token="owner")
    first.status = "RUNNING"
    assert queue.submit_job(payload("j", client_id="a"), auth_token="owner") is first
    with pytest.raises(ValueError, match="job_id"):
        queue.submit_job(payload("j", client_id="a"), auth_token="other")
    with pytest.raises(ValueError, match="job_id"):
        queue.submit_job(payload("j", client_id="b"), auth_token="owner")
    with pytest.raises(ValueError, match="job_id"):
        queue.submit_job(payload("j", client_id="a", priority=9), auth_token="owner")
    assert queue.get_job("j") is first
    queue.close()


def test_running_job_cancellation_reaches_node_without_waiting_for_result(monkeypatch):
    ready = threading.Event()
    cancel = Mock(return_value=pb.CancelJobResponse(ok=True))

    def submit(tasks, **kwargs):
        ready.set()
        return pb.SubmitTasksResponse(ok=True, accepted=[pb.TaskAccepted(task_id=t.task_id) for t in tasks])

    pool = make_session(submit_tasks=submit, pull_results=lambda **kw: pb.PullResultsResponse(ok=True), cancel_job=cancel)
    monkeypatch.setattr(pool, "close", lambda **kw: None)
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: pool)
    queue = JobQueueManager()
    state = queue.submit_job(payload("j", result_timeout_sec=60, wait_ms=1))
    try:
        queue.start(controlplane_target="local")
        assert ready.wait(8)
        assert queue.cancel_job("j").cancel_requested
        wait_terminal(state)
        assert state.status == "CANCELLED"
        cancel.assert_called_once_with(job_id="j", reason="job queue cancel")
    finally:
        queue.close()


def test_result_replay_after_lost_response_and_early_iterator_close():
    hook = InMemoryResultHook()
    for key in ("a", "b", "c"):
        hook.push("pool", pb.TaskResult(task_id=key, status=pb.TASK_STATUS_SUCCEEDED))
    calls = []

    def pull(**kwargs):
        items, cursor = hook.pull("pool", **kwargs)
        calls.append([item.task_id for item in items])
        if len(calls) == 1:
            raise TimeoutError("lost reply after dequeue")
        return pb.PullResultsResponse(ok=True, results=items, next_cursor=cursor)

    pool = make_session(pull_results=pull)
    pool._pending_task_ids = {"a", "b", "c"}
    it = pool.iter_results(timeout_sec=1, wait_ms=1)
    assert next(it).task_id == "a"
    it.close()
    assert calls[:2] == [["a", "b", "c"], ["a", "b", "c"]]
    assert [item.task_id for item in pool.collect_results(timeout_sec=1)] == ["b", "c"]
    assert not hook._unacked
    assert pool._pending_result_count() == 0


def test_lost_ipc_reply_is_not_replayed(monkeypatch):
    client = local_ipc.LocalServiceClient.__new__(local_ipc.LocalServiceClient)
    client.service_name = "ipc"
    client.timeout_sec = 1
    client._meta = {"ipc_token": "live"}
    conn = Mock()
    conn.recv.side_effect = [EOFError(), {"ok": True}]
    client._get_thread_conn = Mock(return_value=conn)
    client._close_thread_conn = Mock()
    monkeypatch.setattr(local_ipc, "_read_metadata", lambda name: client._meta)
    with pytest.raises(RuntimeError, match="outcome unknown"):
        client._request("call", method="run")
    assert conn.send_bytes.call_count == 1


def test_shared_input_and_release_failure(monkeypatch):
    manager = JobQueueManager()
    manager._controlplane_target = "http://test.invalid"
    ref = DataRef(ref_id="shared", storage_id="sha256:" + "f" * 64, locator_token=manager._controlplane_target)
    release = Mock(side_effect=[TimeoutError(), {"ok": True}])
    monkeypatch.setattr(job_queue.DataRegistryClient, "release", release)
    for name in ("a", "b"):
        manager.submit_job(payload(name, job_payload={"input": ref}))
    manager.cancel_job("a")
    release.assert_not_called()
    manager.cancel_job("b")
    assert manager._pending_releases == {"shared"}
    with pytest.raises(job_queue.JobConflictError, match="being released"):
        manager.submit_job(payload("after-timeout", job_payload={"input": ref}))
    manager._retry_releases()
    assert not manager._pending_releases
    assert release.call_count == 2
    manager.close()


def test_partial_result_publication_rolled_back(tmp_path, monkeypatch):
    manager = JobQueueManager()
    manager.result_object_dir = tmp_path
    state = manager.submit_job(payload("failed"))
    state.status = "RUNNING"
    real_publish = manager._publish_result_file
    first = []

    def fail_second(*args, **kwargs):
        if first:
            raise OSError("storage unavailable")
        ref = real_publish(*args, **kwargs)
        first.append(ref)
        return ref

    monkeypatch.setattr(manager, "_publish_result_file", fail_second)
    monkeypatch.setattr(job_queue, "estimate_payload_inline_size", lambda _: 2**30)
    pool = SimpleNamespace(imap_unordered=lambda *a, **kw: iter([(0, "aa"), (1, "bb")]), close=lambda: None)
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: pool)
    manager._run_job(state.job_id)
    assert state.status == "FAILED" and "storage unavailable" in state.error
    assert len(first) == 1 and not list(tmp_path.iterdir())
    assert not manager._local_results
    manager.close()


def test_nested_binary_limit_applies_to_combined_size(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane import config

    monkeypatch.setattr(config, "BYTES_MATERIALIZE_THRESHOLD_BYTES", 10)
    path = tmp_path / "result"
    write_result_container({"data": [b"123456", b"abcdef"]}, tmp_path, path)
    with pytest.raises(ValueError, match="too large"):
        load_result_bundle(path)
    assert path.exists()


def test_separate_job_leases_and_expiry_release_node_pins(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.infocenter_http import InfoCenterHttpServer
    from pycloud_parallel.controlplane.nodecontrol_state import NodeControlState
    from pycloud_parallel.controlplane.node_control_client import NodeControlClient
    from pycloud_parallel.controlplane.node_control_http import NodeControlHttpServer
    from pycloud_parallel.execution import support

    monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")
    monkeypatch.setenv("no_proxy", "localhost,127.0.0.1")
    info = InfoCenterHttpServer(bind="127.0.0.1:0")
    node = NodeControlState(node_id="tests", artifact_dir=str(tmp_path / "node"),
                            enable_internal_executor=False, enable_service_session=False)
    server = NodeControlHttpServer(bind="127.0.0.1:0", state=node)
    queue = JobQueueManager()
    info.start()
    server.start()
    queue._controlplane_target = info.base_url

    def staging(**kwargs):
        replica = dict(control_addr=server.base_url, node_id=node.node_id, node_instance_id=node.node_instance_id)
        return [NodeControlClient(server.base_url)], [replica]

    monkeypatch.setattr(support, "_select_job_staging_clients", staging)
    try:
        file = tmp_path / "shared.json"
        file.write_text('{"ok":1}')
        refs = [
            support._stage_job_value_as_data_ref(target=info.base_url, value=file, runtime="py3",
                                                 timeout_sec=3, replica_count=1, ttl_sec=60)
            for _ in range(2)
        ]
        assert refs[0].ref_id != refs[1].ref_id
        assert refs[0].object_id == refs[1].object_id
        for index, ref in enumerate(refs):
            queue.submit_job(payload(str(index), job_payload={"source": ref}))
        queue.cancel_job("0")
        assert info.state.resolve_data_ref_record(refs[1].ref_id)
        assert node.get_object_artifact(refs[1].object_id).size_bytes == file.stat().st_size
        queue.cancel_job("1")
        with pytest.raises(KeyError):
            node.get_object_artifact(refs[1].object_id)

        published = queue._publish_result_file(file, "json", timeout_sec=3)
        with info.state._lock:
            info.state._prune_expired_data_refs_locked(now=utc_now() + timedelta(days=7))
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            try:
                node.get_object_artifact(published.object_id)
            except KeyError:
                break
            time.sleep(0.05)
        else:
            pytest.fail("expired file is still pinned")
    finally:
        queue.close()
        info.stop()
        server.stop()
        node.close()


def test_local_retention_only_removes_expired_copy(tmp_path):
    from pycloud_parallel.controlplane.node.results import _resolve_single_data_ref

    queue = JobQueueManager()
    queue.result_object_dir = tmp_path
    path = tmp_path / "data.json"
    path.write_text('{"a":1}')
    jobs = [queue.submit_job(payload(name)) for name in ("early", "late")]
    for job in jobs:
        job.status = "SUCCEEDED"
        job.finished_at = utc_now()
        job.final_result_ref = queue._publish_result_file(path, "json", timeout_sec=1)
    jobs[0].finished_at -= timedelta(seconds=queue._retention_sec + 1)
    with queue._lock:
        expired, = queue._cleanup_jobs_locked()
    queue._release_expired_job(expired)
    assert not (tmp_path / jobs[0].final_result_ref.ref_id).exists()
    assert _resolve_single_data_ref(jobs[1].final_result_ref, object_dir=str(tmp_path)) == {"a": 1}
    queue.close()
    assert list(tmp_path.iterdir()) == [path]


def test_batch_ack_is_idempotent_and_legacy_consumers_still_drain():
    hook = InMemoryResultHook()
    for key in ("a", "b", "c"):
        hook.push("pool", pb.TaskResult(task_id=key))

    def pull(cursor):
        batch, next_cursor = hook.pull("pool", cursor=cursor, limit=1, wait_ms=0)
        return [item.task_id for item in batch], next_cursor

    first, cursor = pull("ack:0")
    assert first == ["a"]
    second, second_cursor = pull(cursor)
    assert second == ["b"]
    assert pull(cursor) == (second, second_cursor)
    assert pull("finish:" + cursor)[0] == []
    assert pull(cursor) == (second, second_cursor)
    assert pull("finish:" + second_cursor)[0] == []
    assert pull("finish:" + second_cursor)[0] == []
    assert pull("")[0] == ["c"]
    assert pull("")[0] == []


def test_lost_imap_response_replays_result_without_resubmitting():
    hook = InMemoryResultHook()
    accepted = []
    dropped = False

    def submit(tasks, **kwargs):
        for task in tasks:
            accepted.append(task.task_id)
            hook.push("pool", pb.TaskResult(task_id=task.task_id, status=pb.TASK_STATUS_SUCCEEDED))
        return pb.SubmitTasksResponse(ok=True, accepted=[pb.TaskAccepted(task_id=t.task_id) for t in tasks])

    def pull(**kwargs):
        nonlocal dropped
        items, cursor = hook.pull("pool", **kwargs)
        if not dropped:
            dropped = True
            raise ConnectionResetError("lost response")
        return pb.PullResultsResponse(ok=True, results=items, next_cursor=cursor)

    pool = make_session(submit_tasks=submit, pull_results=pull)
    assert list(pool.imap_unordered([{"x": 1}], result_timeout_sec=1)) == [(0, 42)]
    assert len(accepted) == 1
    assert not hook._unacked


def test_unpin_retry_after_connection_failure(monkeypatch):
    from pycloud_parallel.controlplane.infocenter_http import InfoCenterHttpServer
    from pycloud_parallel.controlplane import infocenter_http

    with patch.object(infocenter_http, "NodeControlClient") as node:
        release = node.return_value.__enter__.return_value.release_object_ref
        release.side_effect = [ConnectionError("offline"), True]
        server = InfoCenterHttpServer(bind="127.0.0.1:0")
        server._unpin("local", "a", "r")
        assert server._pending_unpins == {("local", "a", "r")}
        monkeypatch.setattr(server._cleanup_stop, "wait", Mock(side_effect=[False, True]))
        server._clean_job_refs()
        assert not server._pending_unpins
        assert release.call_count == 2


def test_real_node_recovers_dropped_batch_and_partial_consumption(tmp_path, monkeypatch):
    from test_task_pool_integration import _start_nodecontrol_server, _register_node
    from pycloud_parallel.controlplane.server import build_infocenter_server

    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    info = build_infocenter_server("127.0.0.1:0")
    info.start()
    server, address, state = _start_nodecontrol_server("fault-test", str(tmp_path))
    try:
        _register_node(info.base_url, node_id="fault-test", control_addr=address, state=state)
        with TaskPool._from_infocenter(
            infocenter_target=info.base_url, source=b'def run(x): return {"value": x}\n',
            entry_module="result_recovery", entry_callable="run", worker_count=2,
            node_count=1, tags=["compute"], job_id="check", timeout_sec=10,
        ) as session:
            replica = next(iter(session._pools.values()))
            pull = replica._client.pull_pool_results
            dropped = []

            def lose_first_reply(**kwargs):
                response = pull(**kwargs)
                if response.results and not dropped:
                    dropped.extend(item.task_id for item in response.results)
                    raise TimeoutError("lost response after node dequeue")
                return response

            monkeypatch.setattr(replica._client, "pull_pool_results", lose_first_reply)
            submitted = session.submit_payloads([{"x": i} for i in range(12)])
            it = session.iter_results(timeout_sec=8, limit=5, wait_ms=30)
            first = next(it)
            it.close()
            remaining = session.wait_for_results(expected_count=11, timeout_sec=8, limit=3, wait_ms=30)
            ids = [item.task_id for item in [first, *remaining]]
            assert dropped and len(ids) == len(set(ids)) == 12
            assert set(ids) == {item.task_id for item in submitted.accepted}
            assert not state._pool_result_hook._unacked
            assert session._pending_result_count() == 0
    finally:
        server.stop()
        state.close()
        info.stop()


def test_cancel_live_local_job_and_run_next_job(tmp_path, monkeypatch):
    from pycloud_parallel import JobQueue
    from pycloud_parallel.controlplane.server import build_job_orchestrator_server

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "ipc"))
    monkeypatch.setenv("PYCLOUD_HOME", str(tmp_path / "home"))
    server = build_job_orchestrator_server("127.0.0.1:0", infocenter_addr="local", node_id="local-cancel")
    server.start()
    marker = tmp_path / "worker-started"
    code = (
        "import time\n"
        "from pathlib import Path\n"
        "def task_generator(delay=0, **kwargs): return [{'delay':delay}]\n"
        "def run(delay=0, **kwargs):\n"
        f"    Path({str(marker)!r}).touch()\n"
        "    time.sleep(delay)\n"
        "    return {'answer': 42}\n"
    ).encode()
    try:
        with JobQueue.connect("local", timeout_sec=10) as client:
            params = dict(job_id="live-cancel", source=code, entry_module="cancel_integration", job_payload={"delay": 4})
            first = client.submit(**params)
            assert first["job"]["job_id"] == "live-cancel"
            assert client.submit(**params)["job"]["enqueue_seq"] == first["job"]["enqueue_seq"]
            job_id = first["job"]["job_id"]
            deadline = time.monotonic() + 12
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.025)
            assert marker.exists()
            client.cancel_job(job_id)
            terminal = client.wait_for_terminal(job_id, timeout_sec=3, poll_interval_sec=0.1)["job"]
            assert terminal["status"] == "CANCELLED"
            second = client.submit(source=code, entry_module="cancel_integration", job_payload={"delay": 0})
            result = client.wait_for_terminal(second["job"]["job_id"], timeout_sec=15)["job"]
            assert result["status"] == "SUCCEEDED", result["error"]
            assert result["results"][0]["result"] == {"answer": 42}
    finally:
        server.stop()


def test_plain_worker_results_do_not_import_dataframe_libraries(tmp_path, monkeypatch):
    import builtins
    from pycloud_parallel.controlplane.node.results import _normalize_result_value

    original = builtins.__import__
    imports = []

    def track(name, *args, **kwargs):
        if name in {"numpy", "pandas"}:
            imports.append(name)
        return original(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", track)
    for mode in ("legacy_v1", "pickle_stable_v1", "structured_v1"):
        value = {"rows": [1, 2, 3]}
        assert _normalize_result_value(value, object_dir=str(tmp_path), serialization_mode=mode) == value
    from pycloud_parallel.controlplane.node import results

    store = results._data_store_for_object_dir(str(tmp_path))
    stored = results._commit_result_segment(b"data", object_dir=str(tmp_path), fmt="bin", materialize_as="path")
    path = store.resolve_data_ref(store.data_ref_from_stored_artifact(stored))
    path.unlink()
    assert not imports


def test_pressure_reserves_results_and_preserves_oldest(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.artifact import Artifact

    monkeypatch.chdir(tmp_path)
    artifact = Artifact.from_bytes(b"def run(x): return {'x': x}\n", package_format="py", entry_callable="run")
    with TaskPool.open(target="local", artifact=artifact, worker_count=1) as session:
        replica = next(iter(session._pools.values()))
        state = replica._client._state
        state._pool_result_hook = InMemoryResultHook(per_client_limit=2)
        submitted = session.submit_payloads([{"x": 1}, {"x": 2}, {"x": 3}])
        assert len(submitted.accepted) == 2
        assert len(submitted.rejected) == 1
        assert submitted.rejected[0].code == pb.ERROR_CODE_QUEUE_FULL
        assert [item["x"] for item in session.wait_for_data(expected_count=2, timeout_sec=10)] == [1, 2]
        assert len(session.submit_payloads([{"x": 3}]).accepted) == 1
        assert session.wait_for_data(expected_count=1, timeout_sec=10) == [{"x": 3}]


def test_result_reservation_survives_other_producers():
    hook = InMemoryResultHook(per_client_limit=2)
    assert hook.reserve("pool", "a")
    hook.push("pool", pb.TaskResult(task_id="b"))
    with pytest.raises(BufferError):
        hook.push("pool", pb.TaskResult(task_id="c"))
    hook.push("pool", pb.TaskResult(task_id="a"))
    rows, _ = hook.pull("pool", limit=5, wait_ms=0, cursor="")
    assert [r.task_id for r in rows] == ["b", "a"]
    assert hook.reserve("pool", "cancelled")
    hook.discard_reservation("pool", "cancelled")
    assert hook.reserve("pool", "d") and hook.reserve("pool", "e")


def test_split_submit_keeps_confirmed_prefix_and_requeues_only_unsent():
    from pycloud_parallel.execution.task_pool import _IndexedPayloadBuffer

    calls = []

    def submit(batch, **kwargs):
        calls.append(batch[0].task_id)
        if len(calls) == 2:
            raise ConnectionRefusedError("offline")
        return pb.SubmitTasksResponse(ok=True, accepted=[pb.TaskAccepted(task_id=calls[0])])

    pool = make_session(submit_tasks=submit, capability={"max_http_body_bytes": 1024})
    entries = [(i, {"x": i}, pb.TaskSubmitItem(task_id=key)) for i, key in enumerate("abc")]
    buf = _IndexedPayloadBuffer([])
    counts = {"node": 0}
    accepted = pool._submit_imap_entries_to_nodes(
        {"node": entries}, node_order=["node"], job_id="j", disabled_submit_nodes=set(),
        scheduler_failures={}, payload_buffer=buf, inflight_by_node=counts,
    )
    assert calls == ["a", "b"] and accepted == 1
    assert counts == {"node": 1}
    assert pool._pending_task_ids == {"a"}
    assert pool._replay_records["a"].logical_index == 0
    assert buf.next() == (1, {"x": 1})
    assert buf.next() == (2, {"x": 2})
    assert buf.next() is None


def test_interrupted_submit_does_not_replay_unknown_work():
    def submit(batch, **kwargs):
        try:
            raise ConnectionResetError("response lost")
        except ConnectionResetError as exc:
            raise RuntimeError("http failed") from exc

    send = Mock(side_effect=submit)
    session = make_session(submit_tasks=send)
    with pytest.raises(RuntimeError, match="acceptance unknown"):
        list(session.imap_unordered([{"x": 1}], result_timeout_sec=1))
    assert send.call_count == 1


def test_unconfirmed_job_ref_is_invisible_and_rolls_back_all_attempted_pins(monkeypatch):
    from pycloud_parallel.controlplane import infocenter_http
    from pycloud_parallel.controlplane.data_registry import DataRegistryClient

    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    server = infocenter_http.InfoCenterHttpServer(bind="127.0.0.1:0")
    server.start()
    registry = DataRegistryClient(server.base_url)
    ref = DataRef(ref_id="job-result-publish", storage_id="sha256:" + "c" * 64)
    released = []
    visible = []

    class Replica:
        def __init__(self, address, **kwargs):
            self.address = address

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def pin_object(self, **kwargs):
            visible.append(bool(server.state.list_data_ref_records()))
            if self.address == "second":
                raise TimeoutError("lost acknowledgement")
            return True

        def release_object_ref(self, **kwargs):
            released.append(self.address)
            return True

    monkeypatch.setattr(infocenter_http, "NodeControlClient", Replica)
    try:
        with pytest.raises(RuntimeError, match="could not pin"):
            registry.register(ref, replicas=[{"control_addr": "first"}, {"control_addr": "second"}])
        assert visible == [False, False]
        assert released == ["first", "second"]
        assert not server.state.list_data_ref_records()
        assert registry.register(ref, control_addr="first")["ok"]
        assert registry.release(ref.ref_id)["released"]
    finally:
        server.stop()


def test_slow_file_release_does_not_block_dispatch(monkeypatch):
    queue = JobQueueManager()
    started = threading.Event()
    finish = threading.Event()
    following = threading.Event()

    def slow_release(*args):
        started.set()
        finish.wait(5)

    def run(job_id):
        if job_id == "next":
            following.set()
        with queue._lock:
            queue._jobs[job_id].status = "SUCCEEDED"
            queue._jobs[job_id].finished_at = utc_now()

    monkeypatch.setattr(job_queue.DataRegistryClient, "release", slow_release)
    monkeypatch.setattr(queue, "_run_job", run)
    ref = DataRef(ref_id="job-input-test", storage_id="sha256:" + "c" * 64, locator_token="http://test.invalid")
    queue.submit_job(payload("first", job_payload={"data": ref}))
    queue.submit_job(payload("next"))
    try:
        queue.start(controlplane_target="http://test.invalid")
        assert started.wait(2)
        assert following.wait(2)
    finally:
        finish.set()
        queue.close()


def test_job_code_relocated_between_submissions():
    manager = JobQueueManager()

    def request(address, digest, value=1):
        return {
            "job_id": "code-retry", "client_id": "same-client", "job_mode": "hooks",
            "job_payload": {"value": value}, "entry_module": "calc",
            "blob_ref": DataRef(ref_id="upload-" + address, storage_id="sha256:" + digest * 64,
                                format="py", locator_kind="node_control", locator_token=address),
            "blob_control_addr": address,
        }

    try:
        first = manager.submit_job(request("node-a", "a"), auth_token="owner")
        assert manager.submit_job(request("node-b", "a"), auth_token="owner") is first
        assert manager._waiting_order == ["code-retry"]
        assert first.payload["blob_control_addr"] == "node-b"
        assert first.payload["blob_ref"].control_addr == "node-b"
        first.status = "RUNNING"
        assert manager.submit_job(request("node-c", "a"), auth_token="owner") is first
        assert first.payload["blob_control_addr"] == "node-b"
        with pytest.raises(job_queue.JobConflictError):
            manager.submit_job(request("node-b", "b"), auth_token="owner")
        with pytest.raises(job_queue.JobConflictError):
            manager.submit_job(request("node-b", "a", value=2), auth_token="owner")
        with pytest.raises(job_queue.JobConflictError):
            manager.submit_job(request("node-b", "a"), auth_token="other")
    finally:
        manager.close()


def test_download_retry_is_separate_from_computation():
    hook = InMemoryResultHook()
    submissions = []

    def submit(tasks, **kwargs):
        submissions.extend(task.task_id for task in tasks)
        for task in tasks:
            hook.push("pool", pb.TaskResult(task_id=task.task_id, status=pb.TASK_STATUS_SUCCEEDED))
        return pb.SubmitTasksResponse(ok=True, accepted=[pb.TaskAccepted(task_id=t.task_id) for t in tasks])

    def pull(**kwargs):
        results, cursor = hook.pull("pool", **kwargs)
        return pb.PullResultsResponse(ok=True, results=results, next_cursor=cursor)

    session = make_session(submit_tasks=submit, pull_results=pull, cancel_job=lambda **kw: pb.CancelJobResponse(ok=True))
    fetch = Mock(side_effect=[TimeoutError(), 7, TimeoutError(), TimeoutError("offline"), 8])
    session._pools["node"]._client.fetch_result_data = fetch
    assert list(session.imap_unordered([{"x": 1}])) == [(0, 7)]
    with pytest.raises(RuntimeError, match="offline"):
        list(session.imap_unordered([{"x": 2}]))
    assert session._pending_result_count() == 1 and hook._unacked
    assert session.wait_for_data(expected_count=1, timeout_sec=1) == [8]
    assert not hook._unacked and session._pending_result_count() == 0
    assert len(submissions) == 2
    assert [call.args[0].task_id for call in fetch.call_args_list] == [submissions[0]] * 2 + [submissions[1]] * 3


def test_failed_download_does_not_starve_other_results():
    hook = InMemoryResultHook()
    for task_id in ("a", "b"):
        hook.push("pool", pb.TaskResult(task_id=task_id, status=pb.TASK_STATUS_SUCCEEDED))

    def pull(**kwargs):
        results, cursor = hook.pull("pool", **kwargs)
        return pb.PullResultsResponse(ok=True, results=results, next_cursor=cursor)

    session = make_session(pull_results=pull)
    session._pending_task_ids = {"a", "b"}
    session._pending_task_node_ids = {"a": "node", "b": "node"}
    session._pools["node"]._client.fetch_result_data = Mock(side_effect=[ValueError("checksum"), 2])
    assert session.collect_data(max_count=5, timeout_sec=1) == [("a", None), ("b", 2)]
    assert session._pending_task_ids == {"a"}
    assert [item.task_id for item in session.collect_results(timeout_sec=1)] == ["a"]
    assert not hook._unacked


def _publish_and_pin_identical_content(root, source, ref_id):
    from pycloud_parallel.controlplane.node.results import _store_result_path
    from pycloud_parallel.controlplane.nodecontrol_state import NodeControlState

    node = NodeControlState(node_id=ref_id, artifact_dir=str(root), enable_internal_executor=False,
                            enable_service_session=False)
    try:
        result = _store_result_path(source, object_dir=str(node.object_dir))
        assert node.pin_object(result.object_id, ref_id=ref_id)
        return result.object_id
    finally:
        node.close()


def test_duplicate_result_preserves_pins_across_processes(tmp_path):
    import multiprocessing
    from concurrent.futures import ProcessPoolExecutor
    from pycloud_parallel.controlplane.node.results import _store_result_path
    from pycloud_parallel.controlplane.node.object_meta import _load_object_meta
    from pycloud_parallel.controlplane.nodecontrol_state import NodeControlState

    root = tmp_path / "cache"
    source = tmp_path / "identical.bin"
    source.write_bytes(b"original file")
    node = NodeControlState(node_id="main", artifact_dir=str(root), enable_internal_executor=False,
                            enable_service_session=False)
    try:
        original = _store_result_path(source, object_dir=str(node.object_dir))
        assert node.pin_object(original.object_id, ref_id="first")
        with ProcessPoolExecutor(max_workers=3, mp_context=multiprocessing.get_context("spawn")) as workers:
            refs = [f"worker-{i}" for i in range(8)]
            futures = [workers.submit(_publish_and_pin_identical_content, root, source, ref) for ref in refs]
            assert all(future.result(timeout=30) == original.object_id for future in futures)
        meta = _load_object_meta(node.object_dir, object_id=original.object_id)
        assert set(meta["pinned_ref_ids"]) == {"first", *refs}
        for ref in refs:
            assert node.release_object(original.object_id, ref_id=ref)
        assert node.get_object_artifact(original.object_id).size_bytes == source.stat().st_size
        assert node.release_object(original.object_id, ref_id="first")
        with pytest.raises(KeyError):
            node.get_object_artifact(original.object_id)
        assert source.read_bytes() == b"original file"
    finally:
        node.close()


def test_segment_result_reuse_preserves_original_pin(tmp_path):
    from pycloud_parallel.controlplane.node.results import _store_result_json
    from pycloud_parallel.controlplane.nodecontrol_state import NodeControlState

    node = NodeControlState(node_id="test", artifact_dir=str(tmp_path), enable_internal_executor=False,
                            enable_service_session=False)
    try:
        first = _store_result_json({"x": 1}, object_dir=str(node.object_dir))
        assert first.storage_backend == "segment"
        assert node.pin_object(first.object_id, ref_id="original")
        repeated = _store_result_json({"x": 1}, object_dir=str(node.object_dir))
        assert repeated == first
        assert node.pin_object(first.object_id, ref_id="repeat")
        assert node.release_object(first.object_id, ref_id="repeat")
        assert node.get_object_artifact(first.object_id).segment_length == first.size_bytes
        assert node.release_object(first.object_id, ref_id="original")
    finally:
        node.close()


def test_real_file_can_be_fetched_again_after_download_timeout(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.node.models import TaskState
    from pycloud_parallel.controlplane.node_control_client import NodeControlClient
    from pycloud_parallel.controlplane.node_control_http import NodeControlHttpServer
    from pycloud_parallel.controlplane.nodecontrol_state import NodeControlState

    monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")
    monkeypatch.setenv("no_proxy", "localhost,127.0.0.1")
    node = NodeControlState(node_id="retry-file", artifact_dir=str(tmp_path / "cache"),
                            enable_internal_executor=False, enable_service_session=False)
    server = NodeControlHttpServer(bind="127.0.0.1:0", state=node)
    server.start()
    hook = InMemoryResultHook()

    def pull(**kwargs):
        batch, cursor = hook.pull("pool", **kwargs)
        return pb.PullResultsResponse(ok=True, results=batch, next_cursor=cursor)

    try:
        with NodeControlClient(server.base_url) as client:
            ref = client.upload_object_from_bytes(blob=b"complete-result", format="bin")
            receipt = TaskState(
                task_id="file", client_id="pool", job_id="j", code_version="v", runtime_key="",
                execution_mode=pb.EXECUTION_MODE_PERSISTENT, payload={}, timeout_hint_sec=0, priority=1,
                status=pb.TASK_STATUS_SUCCEEDED, result=ref, serialization_mode="legacy_v1",
            ).as_result()
            hook.push("pool", receipt)
            session = make_session(pull_results=pull)
            session._pools["node"]._client = client
            session._pending_task_ids = {"file"}
            session._pending_task_node_ids = {"file": "node"}
            with patch("pycloud_parallel.controlplane.node_object_http.urlopen", side_effect=TimeoutError("offline")) as get:
                with pytest.raises(RuntimeError, match="offline"):
                    session.wait_for_data(expected_count=1, timeout_sec=1)
                assert get.call_count == 2
            assert hook._unacked and session._pending_result_count() == 1
            path, = session.wait_for_data(expected_count=1, timeout_sec=2)
            try:
                assert path.read_bytes() == b"complete-result"
            finally:
                path.unlink(missing_ok=True)
            assert session._pending_result_count() == 0 and not hook._unacked
    finally:
        server.stop()
        node.close()


def test_download_failure_exposes_already_collected_data_and_unread_tail():
    hook = InMemoryResultHook()
    for task_id in ("a", "b", "c"):
        hook.push("pool", pb.TaskResult(task_id=task_id, status=pb.TASK_STATUS_SUCCEEDED))

    def pull(**kwargs):
        results, cursor = hook.pull("pool", **kwargs)
        return pb.PullResultsResponse(ok=True, results=results, next_cursor=cursor)

    session = make_session(pull_results=pull)
    session._pending_task_ids = {"a", "b", "c"}
    session._pending_task_node_ids = dict.fromkeys(session._pending_task_ids, "node")
    fetch = Mock(side_effect=[1, TimeoutError(), TimeoutError("offline")])
    session._pools["node"]._client.fetch_result_data = fetch
    with pytest.raises(RuntimeError, match="offline") as failure:
        session.wait_for_data(expected_count=3, timeout_sec=1)
    assert failure.value.partial_results == [1]
    assert session._pending_task_ids == {"b", "c"}
    fetch.side_effect = lambda item: item.task_id
    assert sorted(session.wait_for_data(expected_count=2, timeout_sec=1)) == ["b", "c"]
    assert not hook._unacked


@pytest.mark.parametrize("stop", ["close", "timeout", "continue"])
def test_imap_retains_only_undelivered_successes(stop):
    hook = InMemoryResultHook()
    submitted, fetched = [], []

    def submit(tasks, **kwargs):
        for task in tasks:
            submitted.append(task.task_id)
            hook.push("pool", pb.TaskResult(task_id=task.task_id, status=pb.TASK_STATUS_SUCCEEDED))
        return pb.SubmitTasksResponse(ok=True, accepted=[pb.TaskAccepted(task_id=t.task_id) for t in tasks])

    def pull(**kwargs):
        batch, cursor = hook.pull("pool", **kwargs)
        return pb.PullResultsResponse(ok=True, results=batch, next_cursor=cursor)

    def fetch(result):
        fetched.append(result.task_id)
        if stop != "close" and result.task_id == submitted[1] and fetched.count(result.task_id) <= 2:
            raise TimeoutError("offline")
        return result.task_id

    session = make_session(submit_tasks=submit, pull_results=pull, cancel_job=lambda **kw: pb.CancelJobResponse(ok=True))
    session._pools["node"]._client.fetch_result_data = fetch
    iterator = session.imap_unordered([{"x": i} for i in range(3)], max_in_flight=3,
                                      timeout_sec=2, raise_on_error=stop != "continue")
    assert next(iterator) == (0, submitted[0])
    assert len(submitted) == 3 and fetched == submitted[:1]
    if stop == "close":
        iterator.close()
    elif stop == "timeout":
        with pytest.raises(RuntimeError, match="offline"):
            next(iterator)
        assert submitted[2] not in fetched
    else:
        assert list(iterator) == [(1, None), (2, submitted[2])]
    remaining = submitted[1:2] if stop == "continue" else submitted[1:]
    assert session._pending_task_ids == set(remaining)
    assert session.collect_data(timeout_sec=1) == [(task, task) for task in remaining]
    assert not hook._unacked and session._pending_result_count() == 0
    assert len(submitted) == 3 and fetched.count(submitted[0]) == fetched.count(submitted[2]) == 1


def test_segment_cleanup_waits_for_publication(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from pycloud_parallel.controlplane import nodecontrol_state
    from pycloud_parallel.controlplane.node import results

    node = nodecontrol_state.NodeControlState(node_id="test", artifact_dir=str(tmp_path),
                                              enable_internal_executor=False, enable_service_session=False)
    root = str(node.object_dir)
    publishing, releasing, resume = threading.Event(), threading.Event(), threading.Event()
    publish = results._write_object_meta_with_retry
    cleanup = nodecontrol_state._cleanup_orphan_segment_file

    def pause_before_publish(*args, **kwargs):
        publishing.set()
        assert resume.wait(5)
        publish(*args, **kwargs)

    def signal_cleanup(*args, **kwargs):
        releasing.set()
        cleanup(*args, **kwargs)

    try:
        first = results._store_result_json({"value": 1}, object_dir=root)
        assert node.pin_object(first.object_id, ref_id="first")
        monkeypatch.setattr(results, "_write_object_meta_with_retry", pause_before_publish)
        monkeypatch.setattr(nodecontrol_state, "_cleanup_orphan_segment_file", signal_cleanup)
        with ThreadPoolExecutor(max_workers=2) as pool:
            writing = pool.submit(results._store_result_json, {"value": 2}, object_dir=root)
            try:
                assert publishing.wait(3)
                removing = pool.submit(node.release_object, first.object_id, ref_id="first")
                assert releasing.wait(3)
                with pytest.raises(TimeoutError):
                    removing.result(timeout=0.1)
            finally:
                resume.set()
            second = writing.result(timeout=3)
            assert removing.result(timeout=3)
        assert first.segment_relpath == second.segment_relpath
        store = results._data_store_for_object_dir(root)
        assert store.resolve_data_ref(store.data_ref_from_stored_artifact(second)) == {"value": 2}
        assert node.release_object(second.object_id)
        assert not (node.object_dir / second.segment_relpath).exists()
    finally:
        node.close()


@pytest.mark.parametrize("segment", [True, False])
def test_path_delivery_is_private_and_corrupt_content_is_repaired(tmp_path, segment, monkeypatch):
    from contextlib import ExitStack
    from pathlib import Path
    from pycloud_parallel.controlplane.node import results
    from pycloud_parallel.data.ref import object_storage_path

    root = tmp_path / "objects"
    source = tmp_path / "input.bin"
    source.write_bytes(b"GOOD")
    store = results._data_store_for_object_dir(str(root))

    def publish(blob=b"GOOD"):
        if segment:
            return results._commit_result_segment(blob, object_dir=str(root), fmt="bin", materialize_as="path")
        return results._store_result_path(source, object_dir=str(root))

    if segment:
        publish(b"prefix")
    stored = publish()
    ref = store.data_ref_from_stored_artifact(stored)
    if segment:
        suffix = store.data_ref_from_stored_artifact(publish(b"suffix"))
        backing = root / stored.segment_relpath
    else:
        backing = object_storage_path(root, object_id=stored.object_id, fmt=stored.format)
    monkeypatch.setattr(results, "FILE_HASH_CHUNK_SIZE_BYTES", 2)
    with ExitStack() as files:
        first = store.resolve_data_ref(ref)
        files.callback(first.unlink, missing_ok=True)
        assert not first.samefile(backing)
        first.write_bytes(b"EDIT")
        second = store.resolve_data_ref(ref)
        files.callback(second.unlink, missing_ok=True)
        assert second != first and first.read_bytes() == b"EDIT" and second.read_bytes() == b"GOOD"
        assert publish() == stored

    destination = tmp_path / "download.bin"
    client = SimpleNamespace(_meta={"object_dir": str(root)})
    download = local_ipc.LocalServiceClient.download_result_to_file
    assert download(client, ref, target_path=str(destination)).read_bytes() == b"GOOD"
    with backing.open("r+b") as stream:
        stream.seek(stored.segment_offset)
        stream.write(b"BAD!")
    with pytest.raises(results.ObjectResolutionError, match="SHA-256"):
        download(client, ref, target_path=str(destination))
    assert destination.read_bytes() == b"GOOD"
    assert not list(tmp_path.glob("pycloud-result-*"))
    assert publish().object_id == stored.object_id
    with ExitStack() as files:
        paths = results._resolve_object_refs_in_payload([ref, suffix] if segment else [ref],
                                                       object_dir=str(root), cleanup=files)
        assert [Path(path).read_bytes() for path in paths] == ([b"GOOD", b"suffix"] if segment else [b"GOOD"])
    assert all(not path.exists() for path in paths)


def test_job_retry_ignores_python_aliases_but_detects_value_changes():
    manager = JobQueueManager()
    value = "same-long-account"
    copy = bytearray(value.encode()).decode()
    assert copy == value and copy is not value
    request = dict(job_id="same", client_id="owner", job_mode="hooks")
    try:
        first = manager.submit_job(dict(request, job_payload={"a": value, "b": [value, b"bytes"]}))
        retry = dict(request, job_payload={"b": [copy, bytes(bytearray(b"bytes"))], "a": value})
        assert manager.submit_job(retry) is first
        assert manager._waiting_order == ["same"]
        for changed in ([copy, b"other"], [copy, "bytes"], (copy, b"bytes")):
            with pytest.raises(job_queue.JobConflictError):
                manager.submit_job(dict(request, job_payload={"a": value, "b": changed}))
    finally:
        manager.close()


@pytest.mark.parametrize("repair", ["worker", "upload-segment", "upload-file"])
def test_repair_refreshes_live_node_and_preserves_pin(tmp_path, repair):
    import hashlib
    from pathlib import Path
    from pycloud_parallel.controlplane.node import results
    from pycloud_parallel.controlplane.nodecontrol_state import NodeControlState

    node = NodeControlState(node_id="test", artifact_dir=str(tmp_path / "cache"),
                            enable_internal_executor=False, enable_service_session=False)
    node._object_segment_max_bytes = 0 if repair == "upload-file" else 1024
    digest = hashlib.sha256(b"GOOD").hexdigest()
    object_id = "sha256:" + digest

    def upload():
        path = tmp_path / "upload.bin"
        path.write_bytes(b"GOOD")
        return node.put_object_from_uploaded_file(
            object_id=object_id, format="bin", uploaded_path=str(path), actual_sha256=digest, size_bytes=4,
        )

    try:
        original, cached = upload()
        assert not cached and node.pin_object(object_id, ref_id="original")
        original = node.get_object_artifact(object_id)
        with Path(original.path or original.segment_path).open("r+b") as fp:
            fp.seek(original.segment_offset)
            fp.write(b"BAD!")
        if repair == "worker":
            results._commit_result_segment(b"GOOD", object_dir=str(node.object_dir), fmt="bin", materialize_as="path")
        else:
            assert not upload()[1]
        assert results._read_object_artifact_bytes(node.get_object_artifact(object_id)) == b"GOOD"
        assert upload()[1]
        assert node.release_object(object_id, ref_id="original")
        with pytest.raises(KeyError):
            node.get_object_artifact(object_id)
    finally:
        node.close()


def test_global_path_copy_survives_cache_hit_and_is_removed_on_replacement(tmp_path):
    from pycloud_parallel.controlplane.node import execution, filesystem, results
    from pycloud_parallel.controlplane.node.models import ManagedGlobalsState

    root = str(tmp_path / "objects")
    store = results._data_store_for_object_dir(root)
    stored = results._commit_result_segment(b"input", object_dir=root, fmt="bin", materialize_as="path")
    ref = store.data_ref_from_stored_artifact(stored)
    state = ManagedGlobalsState(scope_kind="service", scope_key="test", scope_dir=str(tmp_path / "scope"),
                                allowed_names=("file",), globals_digest="")
    module = SimpleNamespace(apply_managed_globals=lambda values, **kw: values)

    def apply(value):
        digest = filesystem._write_managed_globals_snapshot(state, values_serialized={"file": value})
        return execution._apply_managed_globals_to_router(
            module, {}, scope_dir=state.scope_dir, globals_digest=digest, object_dir=root,
            entry_module="test", method_name="run", session_kind="service",
        )

    assert not apply(ref.to_payload())["managed_globals_cache_hit"]
    first = module.file
    assert apply(ref.to_payload())["managed_globals_cache_hit"]
    assert module.file == first and first.read_bytes() == b"input"
    assert not apply("new")["managed_globals_cache_hit"]
    assert module.file == "new" and not first.exists()


def test_collect_data_reports_committed_pairs_and_retries_only_missing_results():
    hook = InMemoryResultHook()
    for task_id in ("a", "b", "c"):
        hook.push("pool", pb.TaskResult(task_id=task_id, status=pb.TASK_STATUS_SUCCEEDED))

    def pull(**kwargs):
        results, cursor = hook.pull("pool", **kwargs)
        return pb.PullResultsResponse(ok=True, results=results, next_cursor=cursor)

    session = make_session(pull_results=pull)
    session._pending_task_ids = set("abc")
    session._pending_task_node_ids = dict.fromkeys("abc", "node")
    fetch = Mock(side_effect=["A", TimeoutError(), TimeoutError("offline")])
    session._pools["node"]._client.fetch_result_data = fetch
    with pytest.raises(RuntimeError, match="offline") as failure:
        session.collect_data(raise_on_error=True, timeout_sec=1)
    assert failure.value.partial_results == [("a", "A")]
    fetch.side_effect = lambda item: item.task_id.upper()
    assert sorted(session.collect_data(timeout_sec=1)) == [("b", "B"), ("c", "C")]
    assert not hook._unacked


def test_download_and_consumer_time_do_not_trigger_result_timeout(monkeypatch):
    from pycloud_parallel.execution import task_pool

    hook = InMemoryResultHook()
    submitted = []
    polls = 0
    elapsed = 0.0
    clock = Mock(wraps=time)
    clock.monotonic.side_effect = lambda: time.monotonic() + elapsed
    monkeypatch.setattr(task_pool, "time", clock)

    def submit(tasks, **kwargs):
        submitted.extend(task.task_id for task in tasks)
        return pb.SubmitTasksResponse(ok=True, accepted=[pb.TaskAccepted(task_id=t.task_id) for t in tasks])

    def pull(**kwargs):
        nonlocal polls
        polls += 1
        if polls in (1, 3):
            task_id = submitted[0 if polls == 1 else 1]
            hook.push("pool", pb.TaskResult(task_id=task_id, status=pb.TASK_STATUS_SUCCEEDED))
        results, cursor = hook.pull("pool", **kwargs)
        return pb.PullResultsResponse(ok=True, results=results, next_cursor=cursor)

    def fetch(item):
        nonlocal elapsed
        elapsed += 10.0
        return item.task_id

    session = make_session(submit_tasks=submit, pull_results=pull)
    session._pools["node"]._client.fetch_result_data = fetch
    iterator = session.imap_unordered([{"x": 0}, {"x": 1}], max_in_flight=2, result_timeout_sec=1, wait_ms=0)
    assert next(iterator) == (0, submitted[0])
    elapsed += 10.0
    assert list(iterator) == [(1, submitted[1])]
    assert len(submitted) == 2


def test_shared_input_release_blocks_only_same_lease(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    manager = JobQueueManager()
    manager._controlplane_target = "http://test.invalid"
    ref = DataRef(ref_id="shared", storage_id="sha256:" + "1" * 64, locator_token=manager._controlplane_target)
    started, resume = threading.Event(), threading.Event()

    def release(client, ref_id):
        assert ref_id == "shared"
        started.set()
        assert resume.wait(5)
        return {"ok": True}

    monkeypatch.setattr(job_queue.DataRegistryClient, "release", release)
    try:
        manager.submit_job(payload("a", job_payload={"input": ref}))
        with ThreadPoolExecutor(max_workers=1) as executor:
            cancel = executor.submit(manager.cancel_job, "a")
            try:
                assert started.wait(2)
                with pytest.raises(job_queue.JobConflictError, match="being released"):
                    manager.submit_job(payload("b", job_payload={"input": ref}))
                assert "b" not in manager._jobs
                assert manager.submit_job(payload("independent")).status == "WAITING"
            finally:
                resume.set()
            assert cancel.result(timeout=2).status == "CANCELLED"
        assert not manager._releasing_refs
    finally:
        manager.close()


def test_delayed_release_skips_reacquired_input(monkeypatch):
    manager = JobQueueManager()
    manager._controlplane_target = "http://test.invalid"
    ref = DataRef(ref_id="shared", storage_id="sha256:" + "1" * 64, locator_token=manager._controlplane_target)
    release = Mock()
    monkeypatch.setattr(job_queue.DataRegistryClient, "release", release)
    try:
        manager.submit_job(payload("a", job_payload={"input": ref}))
        manager._release_ids(["shared"])
        release.assert_not_called()
        manager.cancel_job("a")
        release.assert_called_once_with("shared")
    finally:
        manager.close()


@pytest.mark.parametrize("kind", ["ndarray", "dataframe", "series", "resultbundle"])
def test_file_decoders_reject_changed_content_before_decode(tmp_path, kind):
    from pycloud_parallel.controlplane.node import results
    from pycloud_parallel.data.ref import object_storage_path

    store = results._data_store_for_object_dir(str(tmp_path))
    if kind == "ndarray":
        np = pytest.importorskip("numpy")
        stored = results._store_result_ndarray(np.array([1, 2, 3], dtype="<i8"), object_dir=str(tmp_path))
    elif kind == "resultbundle":
        stored = results._store_result_json({"part": b"content"}, object_dir=str(tmp_path))
        assert stored.format == "resultbundle"
    else:
        pd = pytest.importorskip("pandas")
        if kind == "series":
            stored = results._store_result_series(pd.Series([1, 2]), object_dir=str(tmp_path))
        else:
            stored = results._store_result_dataframe(pd.DataFrame({"x": [1]}), object_dir=str(tmp_path))
    assert stored.storage_backend == "file"
    path = object_storage_path(tmp_path, object_id=stored.object_id, fmt=stored.format)
    with path.open("r+b") as stream:
        stream.seek(-8, 2)
        stream.write((42).to_bytes(8, "little"))
    with pytest.raises(results.ObjectResolutionError, match="SHA-256"):
        store.resolve_data_ref(store.data_ref_from_stored_artifact(stored))


def test_corrupt_cached_array_refetches_one_verified_replica(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from dataclasses import replace
    from pathlib import Path
    from pycloud_parallel.controlplane import node_object_http
    from pycloud_parallel.controlplane.node import results
    from pycloud_parallel.data.ref import object_storage_path

    np = pytest.importorskip("numpy")
    expected = np.array([1, 2, 3], dtype="<i8")
    stored = results._store_result_ndarray(expected, object_dir=str(tmp_path))
    store = results._data_store_for_object_dir(str(tmp_path))
    ref = replace(store.data_ref_from_stored_artifact(stored), locator_kind="node_control", locator_token="replica")
    path = object_storage_path(tmp_path, object_id=stored.object_id, fmt=stored.format)
    original = path.read_bytes()
    path.write_bytes(original[:-8] + (42).to_bytes(8, "little"))
    download = Mock(side_effect=lambda **kw: Path(kw["target_path"]).write_bytes(original))

    @contextmanager
    def remote(target):
        assert target == "replica"
        yield SimpleNamespace(download_object_to_file=download)

    monkeypatch.setattr(results, "get_dataref_resolution", lambda: "remote_fetch")
    monkeypatch.setattr(node_object_http, "make_node_object_client", remote)
    for _ in range(2):
        np.testing.assert_array_equal(store.resolve_data_ref(ref), expected)
    assert download.call_count == 1


def test_segment_bytes_limit_checked_before_read_but_file_copy_works(tmp_path, monkeypatch):
    from dataclasses import replace
    from pycloud_parallel.controlplane import config
    from pycloud_parallel.controlplane.node import results

    monkeypatch.setattr(config, "get_bytes_materialize_threshold_bytes", lambda: 1024)
    store = results._data_store_for_object_dir(str(tmp_path))
    stored = results._commit_result_segment(b"x" * 2048, object_dir=str(tmp_path), fmt="bin", materialize_as="bytes")
    ref = store.data_ref_from_stored_artifact(stored)
    with patch.object(results, "_read_object_artifact_bytes", side_effect=AssertionError("read before limit check")):
        with pytest.raises(ValueError, match="limit_bytes=1024"):
            store.resolve_data_ref(ref)
        copy = store.resolve_data_ref(replace(ref, materialize_as="path"))
        try:
            assert copy.stat().st_size == 2048
        finally:
            copy.unlink()

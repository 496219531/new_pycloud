from __future__ import annotations

import time
from typing import Tuple


from pycloud_parallel import JobQueue, TaskPool
from pycloud_parallel.controlplane.infocenter_client import InfoCenterClient
from pycloud_parallel.controlplane.node_control_client import NodeControlClient
from pycloud_parallel.controlplane.server import (
    build_gateway_server,
    build_infocenter_server,
    build_job_orchestrator_server,
)
from pycloud_parallel.controlplane.node_control_http import NodeControlHttpServer
from pycloud_parallel.controlplane.nodecontrol_state import NodeControlState


def _wait_until(predicate, timeout_sec: float = 5.0, interval_sec: float = 0.1) -> bool:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval_sec)
    return False


def _start_nodecontrol_server(node_id: str, artifact_dir: str) -> Tuple[NodeControlHttpServer, str, NodeControlState]:
    state = NodeControlState(
        node_id=node_id,
        queue_capacity=32,
        worker_capacity=4,
        artifact_dir=artifact_dir,
        enable_internal_executor=True,
        enable_service_session=True,
        service_http_bind="127.0.0.1:0",
        monitor_interval_sec=1,
        executor_poll_interval_sec=0.02,
    )
    server = NodeControlHttpServer(bind="127.0.0.1:0", state=state)
    server.start()
    return server, server.base_url, state


def _register_node(info_target: str, *, node_id: str, control_addr: str, state: NodeControlState) -> None:
    with InfoCenterClient(info_target, timeout_sec=10.0) as infocenter:
        infocenter.register_node(
            node_id=node_id,
            node_instance_id=state.node_instance_id,
            control_addr=control_addr,
            capacity=8,
            queue_capacity=64,
            tags=["compute"],
            services=state.service_reports(),
            service_worker_capacity=state.service_worker_capacity,
            service_worker_used=state.service_worker_used(),
        )


def test_native_task_pool_end_to_end(tmp_path):
    infocenter = build_infocenter_server("127.0.0.1:0")
    infocenter.start()
    node_server, node_target, node_state = _start_nodecontrol_server("node-pool-01", str(tmp_path / "node_pool_01"))

    try:
        _register_node(infocenter.base_url, node_id="node-pool-01", control_addr=node_target, state=node_state)
        assert _wait_until(lambda: len(InfoCenterClient(infocenter.base_url, timeout_sec=5.0).list_nodes(limit=10)) == 1)

        blob = (
            b"def run(value=0, sleep_ms=0, **_kwargs):\n"
            b"    import time\n"
            b"    if _kwargs.get('large'): return {'text': 'x' * (5 * 1024 * 1024)}\n"
            b"    sleep_ms = int(sleep_ms)\n"
            b"    if sleep_ms > 0:\n"
            b"        time.sleep(sleep_ms / 1000.0)\n"
            b"    value = int(value)\n"
            b"    return {'value': value, 'square': value * value}\n"
        )

        with TaskPool._from_infocenter(
            infocenter_target=infocenter.base_url,
            job_id="job-pool-e2e",
            policy_id="default_safe",
            source=blob,
            runtime="py3",
            entry_module="task_pool_demo",
            entry_callable="run",
            worker_count=2,
            node_count=1,
            tags=["compute"],
        ) as pool:
            status_map = pool.status_map()
            assert node_state.node_instance_id in status_map
            assert status_map[node_state.node_instance_id].status == "RUNNING"

            submit = pool.submit_payloads([{"value": 2}, {"value": 3}, {"value": 4}])
            assert len(submit.accepted) == 3

            results = pool.wait_for_data(expected_count=3, timeout_sec=10.0)
            assert sorted(item["square"] for item in results) == [4, 9, 16]

            pool.submit_payloads([{"large": True}])
            raw, = pool.wait_for_results(expected_count=1, timeout_sec=10.0)
            assert raw.ByteSize() < 2048
            with NodeControlClient(node_target) as client:
                assert len(client.fetch_result_data(raw)["text"]) == 5 * 1024 * 1024

            cancel_resp = pool.cancel_job(job_id="job-pool-e2e", reason="post-finish-cancel")
            assert cancel_resp.already_done >= 0
    finally:
        node_server.stop()
        node_state.close()
        infocenter.stop()


def test_job_queue_uses_native_task_pool_end_to_end(tmp_path, monkeypatch, request):
    from pycloud_parallel.controlplane import config
    import pandas as pd

    monkeypatch.setenv("PYCLOUD_INLINE_RESULT_THRESHOLD_BYTES", "32768")
    config.reload_config()
    request.addfinalizer(config.reload_config)
    request.addfinalizer(monkeypatch.undo)  # Restore the environment before reloading limits.
    infocenter = build_infocenter_server("127.0.0.1:0")
    infocenter.start()
    gateway = build_gateway_server("127.0.0.1:0", infocenter_addr=infocenter.base_url)
    gateway.start()
    job_orchestrator = build_job_orchestrator_server(
        "127.0.0.1:0",
        infocenter_addr=infocenter.base_url,
        node_id="job-orchestrator-01",
    )
    job_orchestrator.start()
    node_server, node_target, node_state = _start_nodecontrol_server("node-jobq-01", str(tmp_path / "node_jobq_01"))

    try:
        _register_node(infocenter.base_url, node_id="node-jobq-01", control_addr=node_target, state=node_state)
        assert _wait_until(lambda: len(InfoCenterClient(infocenter.base_url, timeout_sec=5.0).list_nodes(limit=10)) >= 2)
        assert _wait_until(
            lambda: len(
                InfoCenterClient(infocenter.base_url, timeout_sec=5.0).list_service_routes(
                    service_name="job-orchestrator",
                    healthy_only=True,
                    limit=10,
                )
            )
            == 1
        )

        job_blob = (
            b"def run(value=0, **_kwargs):\n"
            b"    value = int(value)\n"
            b"    return {'value': value, 'square': value * value}\n\n"
            b"def task_generator(value=0, count=3, **_kwargs):\n"
            b"    return [{'value': value + i} for i in range(count)]\n\n"
            b"def handle_result(task_id, result, state=None, **_kwargs):\n"
            b"    state.setdefault('items', []).append(result)\n\n"
            b"def finalize(state=None, **_kwargs):\n"
            b"    return {'count': len(state.get('items', []))}\n"
        )
        client = JobQueue(infocenter.base_url, client_id="jobq-client", timeout_sec=10.0)
        try:
            submit = client.submit(
                source=job_blob,
                entry_module="job_hooks_demo",
                job_payload={"value": 5, "count": 3},
                runtime="py3",
            )
            job_id = submit["job"]["job_id"]

            deadline = time.time() + 15.0
            final = None
            while time.time() < deadline:
                status = client.get_job_status(job_id)
                if status["job"]["status"] in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                    final = client.get_job_status(job_id, include_details=True)["job"]
                    break
                time.sleep(0.2)

            assert final is not None
            assert final["status"] == "SUCCEEDED"
            assert len(final["results"]) == 3
            assert final["final_result"] == {"count": 3}

            table_job = client.submit(
                source=(
                    b"import pandas as pd\n"
                    b"def run(**kwargs): return {'data': pd.DataFrame({'nav': range(50000)})}\n"
                    b"def task_generator(**kwargs): return [{}]\n"
                    b"def finalize(state, **kwargs): return state['results'][0]['result']\n"
                ),
                entry_module="table_result_job",
            )["job"]["job_id"]
            raw = client.wait_for_terminal(table_job, timeout_sec=30, materialize_results=False)["job"]
            assert raw["status"] == "SUCCEEDED", raw["error"]
            assert raw["result_count"] == 1 and raw["results"] == []
            assert raw["result_chunks"] and raw["final_result_ref"]
            assert raw["final_result"] is None
            restored = client.get_job_status(table_job, include_details=True)["job"]
            expected = pd.DataFrame({"nav": range(50000)})
            pd.testing.assert_frame_equal(restored["results"][0]["result"]["data"], expected)
            pd.testing.assert_frame_equal(restored["final_result"]["data"], expected)
            raw_file = client.fetch_job_result(raw["final_result_ref"], target_path=str(tmp_path / "final.bundle"))
            assert raw_file.stat().st_size == raw["final_result_ref"].size_bytes
        finally:
            client.close()
    finally:
        node_server.stop()
        node_state.close()
        job_orchestrator.stop()
        gateway.stop()
        infocenter.stop()


def test_local_job_queue_reads_spilled_default_result(tmp_path, monkeypatch, request):
    from pycloud_parallel.controlplane import config
    import pandas as pd

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "ipc"))
    monkeypatch.setenv("PYCLOUD_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("PYCLOUD_INLINE_RESULT_THRESHOLD_BYTES", "32768")
    config.reload_config()
    request.addfinalizer(config.reload_config)
    request.addfinalizer(monkeypatch.undo)  # Restore the environment before reloading limits.
    orchestrator = build_job_orchestrator_server("127.0.0.1:0", infocenter_addr="local", node_id="local-file-test")
    orchestrator.start()
    try:
        with JobQueue.connect("local", timeout_sec=10) as client:
            submission = client.submit(
                source=(b"import pandas as pd\n"
                        b"def task_generator(**kwargs): return [{}]\n"
                        b"def run(**kwargs): return {'table': pd.DataFrame({'x': range(10000)})}\n"),
                entry_module="nested_local",
            )
            job_id = submission["job"]["job_id"]
            raw = client.wait_for_terminal(job_id, timeout_sec=30, materialize_results=False)["job"]
            assert raw["status"] == "SUCCEEDED", raw["error"]
            assert raw["final_result_from_rows"] and raw["result_chunks"]
            restored = client.get_job_status(job_id, include_details=True)["job"]
            pd.testing.assert_frame_equal(restored["final_result"]["results"][0]["result"]["table"],
                                          pd.DataFrame({"x": range(10000)}))
            path = client.fetch_job_result(raw["result_chunks"][0], target_path=str(tmp_path / "download"))
            assert path.stat().st_size == raw["result_chunks"][0].size_bytes
    finally:
        orchestrator.stop()

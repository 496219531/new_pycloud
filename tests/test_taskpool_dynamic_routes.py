from collections import Counter
from types import SimpleNamespace

import pytest

from pycloud_parallel import TaskPool
from pycloud_parallel.controlplane.serialization import dict_to_struct, struct_to_python
from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2


@pytest.mark.parametrize("failure_mode", [
    "new_node", "submit_failed", "pending_tasks", "pending_no_retry", "single_pool_pending",
])
def test_imap_schedules_compensated_pool_during_current_stream(monkeypatch, failure_mode):
    replace_failed = failure_mode != "new_node"
    submitted = {"good": [], "old": [], "replacement": []}
    compensated = False

    class Pool:
        owner_client_id = "owner"
        pool_name = "dynamic-pool"
        code_version = "sha256:test"
        heartbeat_timeout_sec = 30
        worker_count = 1

        def __init__(self, name):
            self.pool_id = name
            self.ready = []
            self._client = SimpleNamespace(
                close=lambda: None,
                fetch_result_data=lambda result, target_path="": struct_to_python(result.result),
            )

        def submit_tasks(self, tasks, job_id=""):
            if self.pool_id == "old" and failure_mode == "submit_failed":
                raise RuntimeError("task pool not running")
            for task in tasks:
                submitted[self.pool_id].append(task.task_id)
                self.ready.append(pb2.TaskResult(
                    task_id=task.task_id,
                    status=pb2.TASK_STATUS_SUCCEEDED,
                    result=dict_to_struct({"task_id": task.task_id}),
                ))
            return pb2.SubmitTasksResponse(
                ok=True,
                accepted=[pb2.TaskAccepted(task_id=task.task_id) for task in tasks],
            )

        def pull_results(self, limit=100, wait_ms=0, cursor=""):
            nonlocal compensated
            if (self.pool_id == "good" or failure_mode == "single_pool_pending") and not compensated:
                compensated = True
                if replace_failed:
                    session._discard_active_replica("recovering")
                    session.failures["recovering"] = "task pool not running"
                assert session.try_compensate_replicas() == 1
                if self.pool_id == "old":
                    return pb2.PullResultsResponse(ok=True)
            results, self.ready = self.ready[:limit], self.ready[limit:]
            return pb2.PullResultsResponse(ok=True, results=results)

        def get_status(self):
            return SimpleNamespace(status="STOPPED" if self.pool_id == "old" else "RUNNING")

        def heartbeat(self, seq=0):
            return pb2.HeartbeatTaskPoolResponse(ok=True, accepted=True, next_heartbeat_in_sec=15)

        def close(self, reason=""):
            pass

    recovering_node = SimpleNamespace(
        node_id="recovering", node_instance_id="recovering", control_addr="127.0.0.1:50062",
    )
    replacement = Pool("replacement")

    class InfoCenter:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def select_task_nodes(self, **kwargs):
            return [recovering_node]

    class NodeClient:
        def __init__(self, *args, **kwargs):
            pass

        def create_task_pool_from_bytes(self, **kwargs):
            return replacement

        def close(self):
            pass

    monkeypatch.setattr("pycloud_parallel.execution.task_pool._infocenter_client", lambda *a, **k: InfoCenter())
    monkeypatch.setattr("pycloud_parallel.execution.task_pool._new_node_control_client", NodeClient)
    pools = {} if failure_mode == "single_pool_pending" else {"good": Pool("good")}
    if replace_failed:
        pools["recovering"] = Pool("old")
    session = TaskPool(pools=pools, nodes={}, task_method="run", job_id="dynamic-stream")
    session._configure_dynamic_compensation({
        "infocenter_target": "127.0.0.1:50051",
        "owner_client_id": "owner",
        "pool_name": "dynamic-pool",
        "blob": b"def run(**kwargs): return kwargs",
        "node_count": 1 if failure_mode == "single_pool_pending" else 2,
        "worker_count": 1,
        "timeout_sec": 1,
    })
    try:
        results = list(session.imap_unordered(
            [{"value": value} for value in range(16)],
            strategy="round_robin",
            max_in_flight=4,
            wait_ms=1,
            result_timeout_sec=1,
            max_infra_retries=0 if failure_mode == "pending_no_retry" else 1,
            raise_on_error=failure_mode != "pending_no_retry",
        ))
        assert compensated
        assert submitted["replacement"], "compensated pool never received tasks in the active stream"
        assert Counter(index for index, _ in results) == Counter(range(16))
        assert Counter(data["task_id"] for _, data in results if data is not None) == Counter(
            submitted["good"] + submitted["replacement"]
        )
        assert session._pending_task_ids == set()
        assert "recovering" not in session._scheduler_state.disabled_candidates
        if failure_mode in {"pending_tasks", "single_pool_pending"}:
            assert submitted["old"]
            assert session.task_retry_count == len(submitted["old"])
        if failure_mode == "pending_no_retry":
            assert session.task_retry_count == 0
            assert sum(data is None for _, data in results) == len(submitted["old"]) > 0
    finally:
        session.close()

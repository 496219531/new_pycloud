from collections import Counter
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from pycloud_parallel import TaskPool
from pycloud_parallel.controlplane.serialization import dict_to_struct, struct_to_python
from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2


@pytest.mark.parametrize("accepted_before_failure", [1, 33])
def test_imap_collects_partial_submit_results_without_reexecuting(accepted_before_failure):
    executed = []
    pools = {}

    class Pool:
        owner_client_id = "owner"
        code_version = "sha256:test"
        heartbeat_timeout_sec = 30
        worker_count = 1

        def __init__(self, node_id):
            self.node_id = node_id
            self.calls = 0
            self.ready = []
            self._client = SimpleNamespace(
                fetch_result_data=lambda result, target_path="": struct_to_python(result.result)
            )

        def get_status(self):
            return SimpleNamespace(status="RUNNING", task_count=len(self.ready), worker_count=1)

        def submit_tasks(self, tasks, job_id=""):
            self.calls += 1
            if self.node_id == "node-partial" and self.calls > accepted_before_failure:
                raise RuntimeError("second HTTP batch submission failed")
            for item in tasks:
                value = int(struct_to_python(item.payload)["value"])
                executed.append(value)
                self.ready.append(pb2.TaskResult(
                    task_id=item.task_id,
                    status=pb2.TASK_STATUS_SUCCEEDED,
                    result=dict_to_struct({"value": value}),
                ))
            return pb2.SubmitTasksResponse(
                ok=True,
                accepted=[pb2.TaskAccepted(task_id=item.task_id, status=pb2.TASK_STATUS_QUEUED) for item in tasks],
            )

        def pull_results(self, limit=100, wait_ms=0, cursor=""):
            results = self.ready[:limit]
            del self.ready[:limit]
            return pb2.PullResultsResponse(ok=True, results=results)

    pools.update({node_id: Pool(node_id) for node_id in ("node-partial", "node-good")})
    session = TaskPool(pools=pools, nodes={}, task_method="run", job_id="partial-submit-test")
    count = accepted_before_failure + 2

    def build_item(*, payload, **kwargs):
        return pb2.TaskSubmitItem(task_id=session._next_task_id(), payload=dict_to_struct(payload))

    def choose(candidates, *, profile, state, round_robin_counter=0):
        available = [candidate for candidate in candidates if candidate.id not in state.disabled_candidates]
        return next((candidate for candidate in available if candidate.id == "node-partial"), available[0])

    with patch.object(session, "_build_task_submit_item_for_node", side_effect=build_item), patch(
        "pycloud_parallel.execution.task_pool._node_submit_http_body_limit", return_value=1024
    ), patch("pycloud_parallel.execution.task_pool.select_one_candidate", side_effect=choose):
        out = list(session.imap_unordered(
            ({"value": value} for value in range(count)),
            max_in_flight=count,
            result_timeout_sec=0.05,
            wait_ms=1,
        ))

    assert sorted((index, int(value["value"])) for index, value in out) == [(i, i) for i in range(count)]
    assert Counter(executed) == Counter(range(count))
    assert session._pending_result_count() == 0
    assert not pools["node-partial"].ready

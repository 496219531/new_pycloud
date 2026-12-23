from datetime import timedelta
import json
import re
from types import SimpleNamespace

from pycloud_parallel.controlplane.infocenter_http import _render_ops_page, _render_ops_snapshot
from pycloud_parallel.controlplane.infocenter_state import InfoCenterState
from pycloud_parallel.controlplane.job_orchestrator import JobOrchestratorServer
from pycloud_parallel.controlplane.job_queue import JobQueueManager
from pycloud_parallel.controlplane.registrar import NodeInfoCenterRegistrar


def register(state, instance="worker-a", metadata=None):
    return state.register_node_record(
        node_id="node", node_instance_id=instance, control_addr="127.0.0.1:5050",
        capacity=8, queue_capacity=16, metadata=metadata or {},
    )


def test_ops_conditional_refresh_includes_heartbeat_and_invalidates_on_node_change():
    state = InfoCenterState(lease_ttl_sec=60)
    register(state)
    initial = _render_ops_snapshot(state)
    with state._lock:
        state._nodes["worker-a"].last_seen_at -= timedelta(seconds=9)
    pulse = _render_ops_snapshot(state, since=initial["content_key"])
    assert pulse["unchanged"] and "fragments" not in pulse
    assert pulse["heartbeat_ages"]["worker-a"] >= 9
    state.mark_node_lost("worker-a", reason="heartbeat timeout")
    changed = _render_ops_snapshot(state, since=initial["content_key"])
    assert changed["metrics"]["nodes"] == "0/1"
    assert "heartbeat timeout" in changed["fragments"]["ops-nodes-body"]


def test_ops_counts_all_jobs_without_using_truncated_list_and_exposes_progress():
    summary = dict(waiting=97, running=1, terminal=12, current_job_id="funds",
                   current_job_status="RUNNING", current_job_phase="reconnecting",
                   current_checkpoint={"active_nodes": 0, "target_nodes": 4, "completed_tasks": 8200,
                                       "task_count": 10000, "reused_tasks": 8000},
                   waiting_jobs=[{"job_id": "a/b", "position": 1}],
                   recent_jobs=[{"job_id": "funds", "final_result_preview": "private-data"}])
    server = SimpleNamespace(job_queue=SimpleNamespace(summary=lambda: summary))
    registrar = SimpleNamespace(metadata={"component": "job-orchestrator"},
                                ops_metadata_provider=lambda: JobOrchestratorServer._ops_metadata(server))
    report = NodeInfoCenterRegistrar._report_metadata(registrar, {})
    assert "private-data" not in json.dumps(report)
    state = InfoCenterState()
    register(state, metadata=report)
    snapshot = _render_ops_snapshot(state)
    assert snapshot["metrics"]["jobs"] == "97"
    assert snapshot["metrics"]["reconnecting"] == 1
    assert "/jobs/a%2Fb/move-up" in snapshot["fragments"]["ops-waiting-jobs-body"]
    queue = snapshot["fragments"]["ops-job-queue-body"]
    assert all(value in queue for value in ("reconnecting", "0 / 4", "8200 / 10000", "8000"))
    state.mark_node_lost("worker-a", reason="test")
    assert _render_ops_snapshot(state)["metrics"]["jobs"] == "0"


def test_embedded_job_progress_in_snapshot():
    q = JobQueueManager(state_dir="")
    try:
        job = q.submit_job({"job_id": "active", "job_mode": "hooks"})
        job.status = "RUNNING"
        job.checkpoint.update(phase="running_tasks", completed_tasks=40, task_count=42, reused_tasks=37)
        q._running_job_id = job.job_id
        snapshot = _render_ops_snapshot(InfoCenterState(), q)
        assert "40 / 42" in snapshot["fragments"]["ops-job-queue-body"]
        assert snapshot["metrics"]["running_jobs"] == 1
    finally:
        q.close()


def test_dashboard_initial_data_escapes_html_and_offers_mobile_controls():
    state = InfoCenterState()
    name = "a</script><b>data</b>"
    register(state, instance=name)
    raw = _render_ops_page(state)
    payload = re.search(r'id="initial">(.*?)</script>', raw).group(1)
    assert name in json.loads(payload)["heartbeat_ages"]
    assert name not in raw
    assert 'id="search-box"' in raw and 'id="drawer"' in raw and "暂停刷新" in raw
    assert 'data-queue="0 / 16"' in raw or "data-queue='0 / 16'" in raw

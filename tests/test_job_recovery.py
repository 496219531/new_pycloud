"""JobQueue recovery against a real file store, with an instrumented worker pool."""
from __future__ import annotations

import base64
from datetime import timedelta
import multiprocessing
import os
from pathlib import Path
import sqlite3
import threading
import time

import pytest

from pycloud_parallel.controlplane import job_queue
from pycloud_parallel.controlplane.job_queue import JobQueueManager, JobConflictError

_CODE = b"""
from pathlib import Path

def task_generator(source, **kwargs):
    for line in Path(source).read_text().splitlines():
        yield {"fund": int(line)}

def run(fund):
    return fund * 2

def handle_data(index, result, state, **kwargs):
    state.setdefault("pairs", []).append((index, result))

def finalize(state, **kwargs):
    return sorted(state["pairs"])
"""


def _request(directory, name="funds"):
    return dict(job_id=name, client_id="client", entry_module="fund_recovery_job",
                blob_b64=base64.b64encode(_CODE).decode(), job_mode="hooks",
                task_generator_callable="task_generator", handle_result_callable="handle_data",
                finalize_callable="finalize", job_payload={"source": str(directory / "funds.txt")})


def _wait(job, timeout=15):
    deadline = time.monotonic() + timeout
    while job.status in ("WAITING", "RUNNING") and time.monotonic() < deadline:
        time.sleep(0.01)
    assert job.status == "SUCCEEDED", (job.status, job.error)


class _Pool:
    def __init__(self, seen, crash_at=None):
        self.seen = seen
        self.crash_at = crash_at

    def imap_unordered(self, tasks, **kwargs):
        for i, task in enumerate(tasks):
            if i == self.crash_at:
                os._exit(73)
            self.seen.append(task["fund"])
            yield i, task["fund"] * 2

    def close(self):
        pass


def _crash(directory, count):
    # Exit the whole interpreter without cleanup while the WAL is live.
    job_queue._create_job_task_pool = lambda **kw: _Pool([], count)
    q = JobQueueManager(state_dir=directory / "state")
    job = q.submit_job(_request(directory))
    q.start(controlplane_target="local")
    _wait(job, 40)


def _interrupt(directory, count):
    process = multiprocessing.get_context("spawn").Process(target=_crash, args=(directory, count))
    process.start()
    process.join(50)
    if process.is_alive():
        process.kill()
        process.join()
    assert process.exitcode == 73


def test_restart_reuses_8000_and_restores_original_fund_indices(tmp_path, monkeypatch):
    original = tmp_path / "funds.txt"
    original.write_text("\n".join(map(str, range(10000))))
    _interrupt(tmp_path, 8000)
    original.unlink()  # the generator cannot run a second time
    seen = []
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: _Pool(seen))
    q = JobQueueManager(state_dir=tmp_path / "state")
    q.result_object_dir = tmp_path / "objects"
    try:
        job = q.get_job("funds")
        assert job.status == "WAITING"
        assert q.submit_job(_request(tmp_path)) is job
        q.start(controlplane_target="local")
        _wait(job, 40)
        assert seen == list(range(8000, 10000))
        assert job.checkpoint["reused_tasks"] == 8000
        assert job.checkpoint["completed_tasks"] == 10000
        expected = [(i, i * 2) for i in range(10000)]
        if job.final_result_ref:
            from pycloud_parallel.controlplane.node.results import _resolve_single_data_ref
            values = _resolve_single_data_ref(job.final_result_ref, object_dir=str(q.result_object_dir))
            assert [tuple(pair) for pair in values] == expected
        else:
            assert job.final_result == expected
    finally:
        q.close()
    q = JobQueueManager(state_dir=tmp_path / "state")
    q.result_object_dir = tmp_path / "objects"
    try:
        q.start(controlplane_target="local")
        restored = q.get_job("funds")
        assert restored.status == "SUCCEEDED" and restored.result_chunks == job.result_chunks
        assert restored.final_result_ref == job.final_result_ref and restored.final_result == job.final_result
        assert q.submit_job(_request(tmp_path)) is restored
    finally:
        q.close()


def test_corrupt_record_recomputes_only_hole_and_tail(tmp_path, monkeypatch):
    (tmp_path / "funds.txt").write_text("10\n20\n30\n40\n50")
    _interrupt(tmp_path, 3)
    root = tmp_path / "state"
    with sqlite3.connect(root / "jobs.sqlite3") as db:
        folder, = db.execute("SELECT folder FROM jobs").fetchone()
        start, = db.execute("SELECT start FROM results WHERE idx=1").fetchone()
    db.close()
    with (root / folder / "results.bin").open("r+b") as stream:
        stream.seek(start)
        stream.write(b"!")
    seen = []
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: _Pool(seen))
    q = JobQueueManager(state_dir=root)
    try:
        q.start(controlplane_target="local")
        job = q.get_job("funds")
        _wait(job)
        assert seen == [20, 40, 50]
        assert job.final_result == [(0, 20), (1, 40), (2, 60), (3, 80), (4, 100)]
        assert job.checkpoint["reused_tasks"] == 2
    finally:
        q.close()


def test_queued_order_terminal_cancel_and_exclusive_owner(tmp_path):
    q = JobQueueManager(state_dir=tmp_path)
    try:
        with pytest.raises(RuntimeError, match="already in use"):
            JobQueueManager(state_dir=tmp_path)
        for name in ("first", "second", "third"):
            q.submit_job(_request(tmp_path, name), auth_token="owner")
        q.reorder_job("second", direction="up")
        q.cancel_job("third", auth_token="owner")
    finally:
        q.close()
    q = JobQueueManager(state_dir=tmp_path)
    try:
        assert q._waiting_order == ["second", "first"]
        assert q.get_job("third").status == "CANCELLED"
        assert q.submit_job(_request(tmp_path, "first"), auth_token="owner").enqueue_seq == 1
        with pytest.raises(JobConflictError):
            q.submit_job(_request(tmp_path, "first"), auth_token="other")
        with pytest.raises(PermissionError):
            q.cancel_job("second", auth_token="other")
        q.submit_job(_request(tmp_path, "fourth"))
        assert q._waiting_order == ["second", "first", "fourth"]
    finally:
        q.close()


def test_stop_after_last_result_only_replays_aggregation(tmp_path, monkeypatch):
    source = tmp_path / "funds.txt"
    source.write_text("5\n8")
    drained = threading.Event()

    class StopPool(_Pool):
        def imap_unordered(self, tasks, **kwargs):
            yield from super().imap_unordered(tasks, **kwargs)
            drained.set()
            assert kwargs["cancel_event"].wait(10)

    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: StopPool([]))
    q = JobQueueManager(state_dir=tmp_path / "state")
    q.submit_job(_request(tmp_path))
    try:
        q.start(controlplane_target="local")
        assert drained.wait(10)
    finally:
        q.close()
    source.unlink()
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: pytest.fail("unexpected pool creation"))
    q = JobQueueManager(state_dir=tmp_path / "state")
    try:
        q.start(controlplane_target="local")
        job = q.get_job("funds")
        _wait(job)
        assert job.final_result == [(0, 10), (1, 16)]
        assert job.checkpoint["reused_tasks"] == 2
    finally:
        q.close()


def test_local_orchestrator_restart_serves_spilled_results(tmp_path, monkeypatch):
    from pycloud_parallel import JobQueue
    from pycloud_parallel.controlplane.server import build_job_orchestrator_server

    monkeypatch.setenv("PYCLOUD_LOCAL_IPC_DIR", str(tmp_path / "ipc"))
    monkeypatch.setenv("PYCLOUD_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("PYCLOUD_JOB_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(job_queue, "estimate_payload_inline_size", lambda _: 10**9)
    source = b"def run(x): return x*3\ndef task_generator(**kw): return [{'x':7},{'x':9}]\n"
    for iteration in range(2):
        server = build_job_orchestrator_server("127.0.0.1:0", infocenter_addr="local", node_id="recovery-test")
        server.start()
        try:
            with JobQueue.connect("local", timeout_sec=10) as client:
                if not iteration:
                    client.submit(job_id="actual", source=source, entry_module="local_recovery_demo")
                result = client.wait_for_terminal("actual", timeout_sec=20, poll_interval_sec=0.05)["job"]
                assert result["status"] == "SUCCEEDED", result["error"]
                assert sorted(row["result"] for row in result["results"]) == [21, 27]
                assert result["result_chunks"]
                if not iteration:
                    refs = result["result_chunks"]
                else:
                    assert result["result_chunks"] == refs
        finally:
            server.stop()


def test_missing_request_does_not_block_other_jobs_and_expiry_removes_files(tmp_path, monkeypatch):
    root = tmp_path / "state"
    (tmp_path / "funds.txt").write_text("1")
    q = JobQueueManager(state_dir=root)
    try:
        q.submit_job(_request(tmp_path, "broken"))
        q.submit_job(_request(tmp_path, "healthy"))
        directory = q._store.directory("broken")
    finally:
        q.close()
    for path in directory.iterdir():
        path.unlink()
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: _Pool([]))
    q = JobQueueManager(state_dir=root)
    try:
        q.start(controlplane_target="local")
        broken = q.get_job("broken")
        assert broken.status == "FAILED" and "snapshot" in broken.error
        _wait(q.get_job("healthy"))
        with q._lock:
            broken.finished_at -= timedelta(days=5)
            assert q._cleanup_jobs_locked() == [broken]
    finally:
        q.close()
    assert not directory.exists()
    q = JobQueueManager(state_dir=root)
    try:
        assert q.get_job("broken") is None
        assert q.get_job("healthy").final_result == [(0, 2)]
    finally:
        q.close()


def test_repeated_out_of_order_receipt_only_aggregated_once(tmp_path, monkeypatch):
    (tmp_path / "funds.txt").write_text("2\n3\n4")

    class DuplicatePool(_Pool):
        def imap_unordered(self, tasks, **kwargs):
            assert len(list(tasks)) == 3
            yield from [(1, 6), (0, 4), (1, 999), (2, 8)]

    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: DuplicatePool([]))
    q = JobQueueManager(state_dir=tmp_path / "state")
    try:
        job = q.submit_job(_request(tmp_path))
        q.start(controlplane_target="local")
        _wait(job)
        assert job.final_result == [(0, 4), (1, 6), (2, 8)]
        assert len(job.results) == 3
    finally:
        q.close()


def test_path_input_and_result_snapshot_survive_source_removal(tmp_path):
    from pycloud_parallel.controlplane.job_recovery import JobStore

    path = tmp_path / "large.bin"
    path.write_bytes(b"x" * 2**20)
    state = job_queue.JobState(job_id="files", client_id="client", priority=1, status="RUNNING",
                               submitted_at=job_queue.utc_now())
    store = JobStore(tmp_path / "state")
    try:
        store.submit(state)
        store.prepare(state, {}, [{"data": path}])
        path.unlink()

        def dispatch(tasks):
            for index, task in enumerate(tasks):
                yield index, task["data"]

        [(idx, first)] = store.run(state, dispatch)
        assert idx == 0 and first.stat().st_size == 2**20
        first.unlink()
    finally:
        store.close()
    store = JobStore(tmp_path / "state")
    try:
        [(idx, second)] = store.run(state, lambda _: pytest.fail("valid file was recomputed"))
        assert idx == 0 and second.read_bytes() == b"x" * 2**20
    finally:
        store.close()


@pytest.mark.parametrize("status", ["RUNNING", "SUCCEEDED"])
def test_sqlite_write_failure_does_not_expose_uncommitted_status(tmp_path, monkeypatch, status):
    (tmp_path / "funds.txt").write_text("10\n20")
    seen = []
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: _Pool(seen))
    root = tmp_path / "state"
    q = JobQueueManager(state_dir=root)
    job = q.submit_job(_request(tmp_path))
    failed, recovered = threading.Event(), threading.Event()
    save = q._store.save

    def transient(candidate, **kw):
        if candidate.status == status and not recovered.is_set():
            failed.set()
            raise sqlite3.OperationalError("disk is full")
        return save(candidate, **kw)

    monkeypatch.setattr(q._store, "save", transient)
    try:
        q.start(controlplane_target="local")
        assert failed.wait(5)
        assert q.get_job("funds").status == ("WAITING" if status == "RUNNING" else "RUNNING")
        assert job.checkpoint["phase"] == "waiting_for_storage"
        assert q._thread.is_alive()
        assert not job.results and not job.final_result
        recovered.set()
        _wait(job)
        assert seen == [10, 20]
    finally:
        recovered.set()
        q.close()
    q = JobQueueManager(state_dir=root)
    try:
        assert q.get_job("funds").final_result == [(0, 20), (1, 40)]
    finally:
        q.close()


def test_uncommitted_cancel_and_reorder_do_not_change_memory(tmp_path, monkeypatch):
    q = JobQueueManager(state_dir=tmp_path / "state")
    try:
        one = q.submit_job(_request(tmp_path, "one"))
        q.submit_job(_request(tmp_path, "two"))

        def unavailable(*args, **kw):
            raise sqlite3.OperationalError("disk full")

        monkeypatch.setattr(q._store, "save", unavailable)
        monkeypatch.setattr(q._store, "reorder", unavailable)
        with pytest.raises(sqlite3.OperationalError):
            q.reorder_job("two", direction="up")
        with pytest.raises(sqlite3.OperationalError):
            q.cancel_job("one")
        assert q._waiting_order == ["one", "two"]
        assert one.status == "WAITING" and not one.cancel_requested
    finally:
        q.close()


def test_partial_result_write_retries_without_reexecuting(tmp_path, monkeypatch):
    import errno
    from pycloud_parallel.controlplane import job_recovery

    (tmp_path / "funds.txt").write_text("3\n5")
    seen = []
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: _Pool(seen))
    append = job_recovery._append
    failed = []

    def fail_once(fp, value):
        if Path(fp.name).name == "results.bin" and value == 10 and not failed:
            failed.append(fp.tell())
            fp.write(b"partial-record")
            raise OSError(errno.ENOSPC, "disk full")
        return append(fp, value)

    monkeypatch.setattr(job_recovery, "_append", fail_once)
    q = JobQueueManager(state_dir=tmp_path / "state")
    try:
        job = q.submit_job(_request(tmp_path))
        q.start(controlplane_target="local")
        _wait(job)
        assert seen == [3, 5]
        assert job.final_result == [(0, 6), (1, 10)]
        assert failed and b"partial-record" not in (q._store.directory(job.job_id) / "results.bin").read_bytes()
    finally:
        q.close()


@pytest.mark.parametrize("damage", ["delete", "truncate", "overwrite"])
def test_republish_damaged_local_file_from_verified_results(tmp_path, monkeypatch, damage):
    from pycloud_parallel.controlplane.node.results import _resolve_single_data_ref
    from pycloud_parallel.data.ref import object_storage_path

    source = tmp_path / "funds.txt"
    source.write_text("2\n3\n4")
    root, objects = tmp_path / "state", tmp_path / "objects"
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: _Pool([]))
    monkeypatch.setattr(job_queue, "estimate_payload_inline_size", lambda _: 10**9)
    q = JobQueueManager(state_dir=root)
    q.result_object_dir = objects
    try:
        job = q.submit_job(_request(tmp_path))
        q.start(controlplane_target="local")
        _wait(job)
        old = job.final_result_ref
    finally:
        q.close()
    source.unlink()
    path = object_storage_path(objects / old.ref_id, object_id=old.object_id, fmt=old.format)
    if damage == "delete":
        path.unlink()
    elif damage == "truncate":
        path.write_bytes(b"x")
    else:
        path.write_bytes(b"x" * old.size_bytes)
        later = time.time() + 1
        os.utime(path, (later, later))

    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: pytest.fail("unnecessary computation"))
    for attempt in range(2):
        q = JobQueueManager(state_dir=root)
        q.result_object_dir = objects
        try:
            q.start(controlplane_target="local")
            job = q.get_job("funds")
            _wait(job)
            assert job.checkpoint["reused_tasks"] == 3
            if attempt == 0:
                new = job.final_result_ref
                assert new.ref_id != old.ref_id
            assert job.final_result_ref == new
            assert _resolve_single_data_ref(new, object_dir=str(objects)) == [[0, 4], [1, 6], [2, 8]]
        finally:
            q.close()


def test_two_process_interruptions_use_original_indices(tmp_path, monkeypatch):
    source = tmp_path / "funds.txt"
    source.write_text("2\n3\n5\n7\n11\n13")
    _interrupt(tmp_path, 2)
    source.unlink()
    _interrupt(tmp_path, 3)
    seen = []
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: _Pool(seen))
    q = JobQueueManager(state_dir=tmp_path / "state")
    try:
        q.start(controlplane_target="local")
        job = q.get_job("funds")
        _wait(job)
        assert seen == [13]
        assert job.checkpoint["reused_tasks"] == 5
        assert job.final_result == [(0, 4), (1, 6), (2, 10), (3, 14), (4, 22), (5, 26)]
    finally:
        q.close()


def test_cancel_while_scheduler_waits_for_storage_does_not_dispatch(tmp_path, monkeypatch):
    (tmp_path / "funds.txt").write_text("1")
    seen = []
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: _Pool(seen))
    q = JobQueueManager(state_dir=tmp_path / "state")
    failed = threading.Event()
    save = q._store.save

    def hold_claim(candidate, **kwargs):
        if candidate.job_id == "first" and candidate.status == "RUNNING":
            failed.set()
            raise sqlite3.OperationalError("database is locked")
        return save(candidate, **kwargs)

    monkeypatch.setattr(q._store, "save", hold_claim)
    try:
        first = q.submit_job(_request(tmp_path, "first"))
        second = q.submit_job(_request(tmp_path, "second"))
        q.start(controlplane_target="local")
        assert failed.wait(5)
        assert q.cancel_job("first").status == "CANCELLED"
        _wait(second)
        assert first.status == "CANCELLED"
        assert first.started_at is None
        assert seen == [1]
    finally:
        q.close()


def test_local_publication_retries_disk_full_without_another_dispatch(tmp_path, monkeypatch):
    import errno

    (tmp_path / "funds.txt").write_text("3\n5")
    seen = []
    monkeypatch.setattr(job_queue, "_create_job_task_pool", lambda **kw: _Pool(seen))
    monkeypatch.setattr(job_queue, "estimate_payload_inline_size", lambda _: 10**9)
    q = JobQueueManager(state_dir=tmp_path / "state")
    q.result_object_dir = tmp_path / "objects"
    publish = q._publish_result_file
    failed = []

    def retry_once(*args, **kwargs):
        if not failed:
            failed.append(True)
            raise OSError(errno.ENOSPC, "temporary disk pressure")
        return publish(*args, **kwargs)

    monkeypatch.setattr(q, "_publish_result_file", retry_once)
    try:
        job = q.submit_job(_request(tmp_path))
        q.start(controlplane_target="local")
        _wait(job)
        assert failed and seen == [3, 5]
        assert job.final_result_ref and len(job.result_chunks) == 2
    finally:
        q.close()


def test_failed_attachment_copy_leaves_no_partial_file(tmp_path, monkeypatch):
    import errno
    from pycloud_parallel.controlplane import job_recovery

    path = tmp_path / "source.bin"
    path.write_bytes(b"data")
    output = tmp_path / "snapshots"
    output.mkdir()

    def partial(src, dst, **kwargs):
        dst.write(src.read(2))
        raise OSError(errno.ENOSPC, "disk full")

    monkeypatch.setattr(job_recovery.shutil, "copyfileobj", partial)
    with pytest.raises(OSError, match="disk full"):
        job_recovery._write_file(output, {"result": path})
    assert not list(output.iterdir())

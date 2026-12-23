"""Single-orchestrator recovery. Only open a trusted, private state directory."""
from __future__ import annotations

import contextlib
from dataclasses import fields
import errno
import hashlib
import logging
import os
import pickle
import shutil
import sqlite3
import threading
import uuid
from concurrent.futures import CancelledError
from pathlib import Path

_BLOCK = 1024 * 1024
logger = logging.getLogger(__name__)


def retry_checkpoint_write(job, write):
    """Wait for storage without repeating a completed computation."""
    delay = 0.25
    phase = job.checkpoint.get("phase", "running_tasks")
    while True:
        try:
            result = write()
        except (OSError, sqlite3.OperationalError) as exc:
            if isinstance(exc, OSError) and exc.errno not in {errno.ENOSPC, getattr(errno, "EDQUOT", -1), errno.EIO}:
                raise
            job.checkpoint["phase"] = "waiting_for_storage"
            logger.warning("job %s waiting for checkpoint storage: %s", job.job_id, exc)
            if job.cancel_event.wait(delay):
                raise CancelledError() from exc
            delay = min(5.0, delay * 2)
        else:
            if job.checkpoint.get("phase") == "waiting_for_storage":
                job.checkpoint["phase"] = phase
            return result


class InvalidRecord(IOError):
    """A file range or a referenced file failed integrity verification."""


def _verify(stream, size, expected):
    digest = hashlib.sha256()
    while size:
        chunk = stream.read(min(size, _BLOCK))
        if not chunk:
            raise InvalidRecord("incomplete recovery record")
        digest.update(chunk)
        size -= len(chunk)
    if digest.digest() != expected:
        raise InvalidRecord("recovery checksum mismatch")


class _Writer:
    def __init__(self, stream):
        self.stream = stream
        self.digest = hashlib.sha256()

    def write(self, data):
        self.digest.update(data)
        return self.stream.write(data)


class _Snapshot(pickle.Pickler):
    """A returned Path can be temporary. Preserve its contents outside pickle."""

    def persistent_id(self, value):
        if not isinstance(value, Path) or not value.is_file():
            return None
        name = uuid.uuid4().hex + value.suffix
        path = self.directory / name
        with value.open("rb") as source, path.open("xb") as dest:
            self.files.append(path)
            writer = _Writer(dest)
            shutil.copyfileobj(source, writer, length=_BLOCK)
            return name, dest.tell(), writer.digest.digest()


class _Restore(pickle.Unpickler):
    def persistent_load(self, item):
        name, size, digest = item
        path = self.directory / name
        with path.open("rb") as fp:
            _verify(fp, size, digest)
            if fp.read(1):
                raise InvalidRecord("unexpected recovery file length")
        return path


def _append(fp, value):
    offset = fp.tell()
    writer = _Writer(fp)
    encoder = _Snapshot(writer, protocol=pickle.HIGHEST_PROTOCOL)
    encoder.directory = Path(fp.name).parent
    encoder.files = []
    try:
        encoder.dump(value)
        fp.flush()
        return offset, fp.tell() - offset, writer.digest.digest()
    except BaseException:
        # Failed file copies should not use the space needed by the retry.
        for path in encoder.files:
            path.unlink(missing_ok=True)
        raise


def _append_checkpoint(job, fp, value):
    start = fp.tell()

    def write():
        if fp.tell() != start:
            fp.seek(start)
            fp.truncate()
        return _append(fp, value)

    return retry_checkpoint_write(job, write)


def _read(fp, record):
    offset, size, digest = record
    fp.seek(offset)
    _verify(fp, size, digest)
    fp.seek(offset)
    decoder = _Restore(fp)
    decoder.directory = Path(fp.name).parent
    return decoder.load()


def _write_file(directory, value):
    name = uuid.uuid4().hex
    path = directory / name
    try:
        with path.open("xb") as fp:
            record = _append(fp, value)
        return name, record
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def _read_file(directory, pointer):
    name, record = pointer
    with (directory / name).open("rb") as fp:
        return _read(fp, record)


class JobStore:
    """SQLite commits publish immutable file locations, never partial values."""

    def __init__(self, directory):
        self.root = Path(directory).expanduser().resolve()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.lease = (self.root / ".owner").open("a+b")
        try:
            if os.name == "nt":
                import msvcrt
                self.lease.seek(0)
                msvcrt.locking(self.lease.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self.lease.close()
            raise RuntimeError(f"job state directory is already in use: {self.root}") from exc
        try:
            self.db = sqlite3.connect(self.root / "jobs.sqlite3", check_same_thread=False)
            self.db.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=NORMAL;
                PRAGMA foreign_keys=ON;
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY, folder TEXT UNIQUE, state BLOB, request BLOB,
                    terminal BLOB, task_count INTEGER, position INTEGER
                );
                CREATE TABLE IF NOT EXISTS inputs (
                    job TEXT REFERENCES jobs(id) ON DELETE CASCADE, idx INTEGER,
                    start INTEGER, size INTEGER, digest BLOB, PRIMARY KEY(job, idx)
                );
                CREATE TABLE IF NOT EXISTS results (
                    job TEXT REFERENCES jobs(id) ON DELETE CASCADE, idx INTEGER,
                    start INTEGER, size INTEGER, digest BLOB, UNIQUE(job, idx)
                );
            """)
        except BaseException:
            self.close()
            raise

    def close(self):
        with self.lock:
            if hasattr(self, "db"):
                self.db.close()
            self.lease.close()

    @staticmethod
    def _state(job):
        excluded = {"payload", "cancel_event", "_timing_marks", "results", "final_result"}
        return pickle.dumps({f.name: getattr(job, f.name) for f in fields(job) if f.name not in excluded})

    def restore(self):
        with self.lock:
            rows = self.db.execute(
                "SELECT folder, state, request, terminal, position FROM jobs ORDER BY rowid"
            ).fetchall()
        for folder, state, request, terminal, position in rows:
            directory = self.root / folder
            record = pickle.loads(state)
            try:
                record["payload"] = _read_file(directory, pickle.loads(request))
                if terminal:
                    record["results"], record["final_result"] = _read_file(directory, pickle.loads(terminal))
            except (InvalidRecord, FileNotFoundError, ImportError, pickle.UnpicklingError) as exc:
                # Keep one missing request or terminal file from blocking other jobs.
                yield record, position, f"cannot restore job snapshot: {exc}"
            else:
                yield record, position, ""

    def submit(self, job):
        directory = self.root / uuid.uuid4().hex
        directory.mkdir()
        try:
            request = _write_file(directory, job.payload)
            with self.lock, self.db:
                self.db.execute("INSERT INTO jobs(id,folder,state,request) VALUES(?,?,?,?)",
                                (job.job_id, directory.name, self._state(job), pickle.dumps(request)))
        except BaseException:
            shutil.rmtree(directory, ignore_errors=True)
            raise

    def directory(self, job_id):
        with self.lock:
            folder, = self.db.execute("SELECT folder FROM jobs WHERE id=?", (job_id,)).fetchone()
        return self.root / folder

    def update_request(self, job):
        pointer = _write_file(self.directory(job.job_id), job.payload)
        with self.lock, self.db:
            self.db.execute("UPDATE jobs SET request=? WHERE id=?", (pickle.dumps(pointer), job.job_id))

    def save(self, job, *, terminal=None):
        with self.lock, self.db:
            self.db.execute("UPDATE jobs SET state=?,terminal=? WHERE id=?",
                            (self._state(job), terminal, job.job_id))

    def terminal(self, job_id, rows, final):
        return pickle.dumps(_write_file(self.directory(job_id), (rows, final)))

    def reorder(self, order):
        with self.lock, self.db:
            self.db.executemany("UPDATE jobs SET position=? WHERE id=?", enumerate(order))

    def delete(self, job_id):
        directory = self.directory(job_id)
        with self.lock, self.db:
            self.db.execute("DELETE FROM jobs WHERE id=?", (job_id,))
        return directory

    def snapshot(self, job_id):
        with self.lock:
            record = self.db.execute("SELECT start,size,digest FROM inputs WHERE job=? AND idx=-1",
                                     (job_id,)).fetchone()
        if record is not None:
            with (self.directory(job_id) / "inputs.bin").open("rb") as fp:
                return _read(fp, record)
        return None

    def prepare(self, job, context, tasks):
        # No work is dispatched before the full, ordered manifest is published.
        directory = self.directory(job.job_id)
        with retry_checkpoint_write(job, lambda: (directory / "inputs.tmp").open("wb")) as fp:
            records = [(job.job_id, -1, *_append_checkpoint(job, fp, context))]
            for index, item in enumerate(tasks):
                if job.cancel_event.is_set():
                    raise CancelledError()
                records.append((job.job_id, index, *_append_checkpoint(job, fp, item)))
        if job.cancel_event.is_set():
            raise CancelledError()
        retry_checkpoint_write(job, lambda: os.replace(directory / "inputs.tmp", directory / "inputs.bin"))

        def commit():
            with self.lock, self.db:
                self.db.executemany("INSERT INTO inputs VALUES(?,?,?,?,?)", records)
                self.db.execute("UPDATE jobs SET task_count=? WHERE id=?", (len(records) - 1, job.job_id))

        retry_checkpoint_write(job, commit)

    def _commit_result(self, job, output, index, value):
        # Publish the index only once all bytes have reached the file. Retrying
        # SQLite must not append another copy of a potentially large result.
        record = _append_checkpoint(job, output, value)

        def commit():
            with self.lock, self.db:
                self.db.execute("INSERT OR REPLACE INTO results VALUES(?,?,?,?,?)",
                                (job.job_id, index, *record))

        retry_checkpoint_write(job, commit)

    def run(self, job, dispatch):
        """Replay once in original arrival order, then map compacted indices back."""
        key = job.job_id
        directory = self.directory(key)
        with self.lock:
            count, = self.db.execute("SELECT task_count FROM jobs WHERE id=?", (key,)).fetchone()
            inputs = self.db.execute(
                "SELECT start,size,digest FROM inputs WHERE job=? AND idx>=0 ORDER BY idx", (key,)
            ).fetchall()
            saved = self.db.execute(
                "SELECT idx,start,size,digest FROM results WHERE job=? ORDER BY rowid", (key,)
            ).fetchall()
        if len(inputs) != count:
            raise InvalidRecord("incomplete task manifest")
        job.timing["task_count"] = count
        job.checkpoint.update(task_count=count, completed_tasks=0, reused_tasks=0)
        completed = set()
        with retry_checkpoint_write(job, lambda: (directory / "results.bin").open("a+b")) as output:
            for index, *record in saved:
                if job.cancel_event.is_set():
                    raise CancelledError()
                try:
                    value = _read(output, record)
                except (InvalidRecord, FileNotFoundError):
                    continue
                completed.add(index)
                job.checkpoint.update(completed_tasks=len(completed), reused_tasks=len(completed))
                yield index, value

            missing = [i for i in range(count) if i not in completed]
            if not missing:
                return
            output.seek(0, os.SEEK_END)
            with (directory / "inputs.bin").open("rb") as source:
                payloads = (_read(source, inputs[i]) for i in missing)
                stream = dispatch(payloads)
                with contextlib.ExitStack() as cleanup:
                    if hasattr(stream, "close"):
                        cleanup.callback(stream.close)
                    for relative, value in stream:
                        if job.cancel_event.is_set():
                            raise CancelledError()
                        if not 0 <= relative < len(missing):
                            raise InvalidRecord("unexpected task index")
                        index = missing[relative]
                        if index in completed:
                            continue
                        self._commit_result(job, output, index, value)
                        completed.add(index)
                        job.checkpoint["completed_tasks"] = len(completed)
                        yield index, value
        if len(completed) != count:
            raise InvalidRecord(f"incomplete delivery: received {len(completed)} of {count}")

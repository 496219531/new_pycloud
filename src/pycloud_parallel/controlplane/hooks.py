from __future__ import annotations

"""Result hook abstractions for NodeControl."""

import threading
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Deque, Dict, List, Tuple

from pycloud_parallel.proto.v1 import pycloud_v1_pb2 as pb2


@dataclass(frozen=True)
class QueuedResult:
    """队列结果项。

    Attributes:
        seq: 序列号
        result: 任务结果
    """
    seq: int
    result: pb2.TaskResult


class InMemoryResultHook:
    """默认的内存结果钩子。

    使用有界队列存储每个客户端的结果，避免无限内存增长。
    节点接受任务前先预留结果位置。已发送、待确认的批次单独保留。

    Attributes:
        _lock: 线程锁
        _cv: 条件变量
        _per_client_limit: 每个客户端的结果数量限制
        _queues: 客户端 ID 到结果队列的映射
        _seq: 全局序列号计数器
    """

    def __init__(self, per_client_limit: int = 20_000) -> None:
        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._per_client_limit = max(1, per_client_limit)
        self._queues: Dict[str, Deque[QueuedResult]] = defaultdict(deque)
        self._reserved: Dict[str, set[str]] = defaultdict(set)
        self._seq = 0
        # Retain one delivered batch per pool until its cursor is acknowledged.
        self._unacked: Dict[str, Tuple[List[pb2.TaskResult], str]] = {}

    def reserve(self, client_id: str, task_id: str) -> bool:
        """Reserve before dispatch, including tasks that have yet to start."""
        with self._lock:
            reserved = self._reserved[client_id]
            if len(self._queues[client_id]) + len(reserved) >= self._per_client_limit:
                return False
            reserved.add(task_id)
            return True

    def discard_reservation(self, client_id: str, task_id: str) -> None:
        with self._lock:
            if client_id in self._reserved:
                self._reserved[client_id].discard(task_id)

    def on_result(self, client_id: str, item: QueuedResult) -> None:
        self._enqueue(client_id, item.result, item.seq)

    def push(self, client_id: str, result: pb2.TaskResult) -> int:
        return self._enqueue(client_id, result, 0)

    def _enqueue(self, client_id: str, result: pb2.TaskResult, seq: int) -> int:
        with self._cv:
            q = self._queues[client_id]
            reserved = self._reserved[client_id]
            if result.task_id not in reserved and len(q) + len(reserved) >= self._per_client_limit:
                raise BufferError("result queue is full")
            reserved.discard(result.task_id)
            if not seq or seq <= 0:
                seq = self._seq + 1
            self._seq = max(self._seq, seq)
            q.append(QueuedResult(seq=seq, result=result))
            self._cv.notify_all()
            return seq

    def pull(
        self,
        client_id: str,
        *,
        limit: int,
        wait_ms: int,
        cursor: str,
    ) -> Tuple[List[pb2.TaskResult], str]:
        """拉取一批结果。

        Args:
            client_id: 客户端 ID
            limit: 批次大小限制
            wait_ms: 等待时间（毫秒）
            cursor: 当前游标

        Returns:
            Tuple[List[pb2.TaskResult], str]: (结果列表, 下一个游标)
        """
        timeout = max(0.0, wait_ms / 1000.0)
        cursor = str(cursor or "")
        reliable = cursor.startswith("ack:")
        with self._cv:
            previous = self._unacked.get(client_id)
            if cursor.startswith("finish:"):
                if previous and cursor == "finish:" + previous[1]:
                    del self._unacked[client_id]
                return [], ""
            if previous and reliable:
                if cursor != previous[1]:
                    return previous
                del self._unacked[client_id]

            if timeout:
                self._cv.wait_for(
                    lambda: bool(self._queues.get(client_id)) or client_id in self._unacked,
                    timeout=timeout,
                )
            # A second request can arrive while the first one is long polling.
            if reliable and client_id in self._unacked:
                return self._unacked[client_id]
            q = self._queues[client_id]
            out = []
            last_seq = 0
            max_items = max(1, limit)
            while q and len(out) < max_items:
                item = q.popleft()
                out.append(item.result)
                last_seq = item.seq
            if reliable and out:
                batch = (out, f"ack:{last_seq}")
                self._unacked[client_id] = batch
                return batch
            return out, str(last_seq)

    def clear_client(self, client_id: str) -> None:
        """清除客户端的结果队列。

        Args:
            client_id: 客户端 ID
        """
        with self._cv:
            self._queues.pop(client_id, None)
            self._reserved.pop(client_id, None)
            self._unacked.pop(client_id, None)
            self._cv.notify_all()

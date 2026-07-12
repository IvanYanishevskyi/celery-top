"""Aggregated cluster state built from the Celery event stream."""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field


@dataclass
class WorkerInfo:
    hostname: str
    online: bool = True
    last_heartbeat: float = 0.0
    active: int = 0
    processed: int = 0
    failed: int = 0
    concurrency: int | None = None


@dataclass
class TaskInfo:
    uuid: str
    name: str
    state: str
    worker: str
    started_at: float | None = None
    runtime: float | None = None
    retries: int = 0
    exception: str | None = None


HEARTBEAT_TIMEOUT = 60.0
TASK_HISTORY = 500


@dataclass
class ClusterState:
    """Thread-safe view of workers and tasks, updated by the event consumer."""

    workers: dict[str, WorkerInfo] = field(default_factory=dict)
    tasks: dict[str, TaskInfo] = field(default_factory=dict)
    events_seen: int = 0
    _order: deque[str] = field(default_factory=lambda: deque(maxlen=TASK_HISTORY))
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def handle_event(self, event: dict) -> None:
        with self._lock:
            self.events_seen += 1
            etype = event.get("type", "")
            if etype.startswith("worker-"):
                self._handle_worker(etype, event)
            elif etype.startswith("task-"):
                self._handle_task(etype, event)

    def _worker(self, event: dict) -> WorkerInfo:
        hostname = event.get("hostname", "?")
        if hostname not in self.workers:
            self.workers[hostname] = WorkerInfo(hostname=hostname)
        return self.workers[hostname]

    def _handle_worker(self, etype: str, event: dict) -> None:
        w = self._worker(event)
        w.last_heartbeat = event.get("timestamp", time.time())
        if etype == "worker-offline":
            w.online = False
        else:
            w.online = True
        if etype in ("worker-heartbeat", "worker-online"):
            w.active = event.get("active") or w.active
            w.processed = event.get("processed") or w.processed

    def _handle_task(self, etype: str, event: dict) -> None:
        uuid = event.get("uuid")
        if not uuid:
            return
        if uuid not in self.tasks:
            self.tasks[uuid] = TaskInfo(
                uuid=uuid,
                name=event.get("name", "?"),
                state="PENDING",
                worker=event.get("hostname", "?"),
            )
            self._order.append(uuid)
        t = self.tasks[uuid]
        if event.get("name"):
            t.name = event["name"]
        t.retries = event.get("retries", t.retries)
        if etype == "task-started":
            t.state = "STARTED"
            t.started_at = event.get("timestamp", time.time())
        elif etype == "task-succeeded":
            t.state = "SUCCESS"
            t.runtime = event.get("runtime")
            self._worker(event).processed += 1
        elif etype == "task-failed":
            t.state = "FAILURE"
            t.exception = event.get("exception")
            self._worker(event).failed += 1
        elif etype == "task-retried":
            t.state = "RETRY"
        elif etype == "task-revoked":
            t.state = "REVOKED"

    def snapshot(self) -> tuple[list[WorkerInfo], list[TaskInfo], int]:
        """Return copies safe to render from another thread."""
        with self._lock:
            now = time.time()
            for w in self.workers.values():
                if w.online and now - w.last_heartbeat > HEARTBEAT_TIMEOUT:
                    w.online = False
            workers = sorted(self.workers.values(), key=lambda w: w.hostname)
            recent = [self.tasks[u] for u in reversed(self._order) if u in self.tasks]
            return list(workers), recent, self.events_seen

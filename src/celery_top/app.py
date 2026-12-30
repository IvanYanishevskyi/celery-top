from __future__ import annotations

import time
from typing import ClassVar

from textual.app import App, ComposeResult
from textual.containers import Vertical
from textual.widgets import DataTable, Footer, Header, Static

from .events import EventConsumer
from .state import ClusterState


def _fmt_runtime(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    if seconds < 60:
        return f"{seconds:.1f}s"
    return f"{int(seconds // 60)}m {int(seconds % 60)}s"


class CeleryTopApp(App):
    TITLE = "celery-top"
    BINDINGS: ClassVar = [("q", "quit", "Quit")]
    CSS = """
    #status { height: 1; padding: 0 1; color: $text-muted; }
    DataTable { height: 1fr; }
    """

    def __init__(self, broker_url: str) -> None:
        super().__init__()
        self.broker_url = broker_url
        self.state = ClusterState()
        self.consumer = EventConsumer(broker_url, self.state)

    def compose(self) -> ComposeResult:
        yield Header()
        with Vertical():
            yield Static(id="status")
            yield DataTable(id="workers")
            yield DataTable(id="tasks")
        yield Footer()

    def on_mount(self) -> None:
        workers = self.query_one("#workers", DataTable)
        workers.add_columns("worker", "status", "active", "processed", "failed")
        tasks = self.query_one("#tasks", DataTable)
        tasks.add_columns("task", "state", "worker", "runtime", "retries")
        self.consumer.start()
        self.set_interval(1.0, self.refresh_tables)

    def refresh_tables(self) -> None:
        workers, tasks, events_seen = self.state.snapshot()

        status = self.query_one("#status", Static)
        online = sum(1 for w in workers if w.online)
        status.update(
            f"broker: {self.broker_url}  |  workers online: {online}/{len(workers)}"
            f"  |  events: {events_seen}"
        )

        wt = self.query_one("#workers", DataTable)
        wt.clear()
        for w in workers:
            mark = "online" if w.online else "OFFLINE"
            wt.add_row(w.hostname, mark, str(w.active), str(w.processed), str(w.failed))

        tt = self.query_one("#tasks", DataTable)
        tt.clear()
        now = time.time()
        for t in tasks[:50]:
            runtime = t.runtime
            if runtime is None and t.state == "STARTED" and t.started_at:
                runtime = now - t.started_at
            tt.add_row(t.name, t.state, t.worker, _fmt_runtime(runtime), str(t.retries))

    def on_unmount(self) -> None:
        self.consumer.stop()

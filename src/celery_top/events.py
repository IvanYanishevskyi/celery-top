"""Background consumer of the Celery event stream."""

from __future__ import annotations

import threading

from celery import Celery

from .state import ClusterState


class EventConsumer(threading.Thread):
    """Consumes celery events from the broker and feeds ClusterState."""

    def __init__(self, broker_url: str, state: ClusterState) -> None:
        super().__init__(daemon=True, name="celery-top-events")
        self.app = Celery(broker=broker_url)
        self.state = state
        self._stop = threading.Event()

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                with self.app.connection() as connection:
                    receiver = self.app.events.Receiver(
                        connection, handlers={"*": self.state.handle_event}
                    )
                    receiver.capture(limit=None, timeout=None, wakeup=True)
            except Exception:
                if self._stop.wait(2.0):
                    return

    def stop(self) -> None:
        self._stop.set()

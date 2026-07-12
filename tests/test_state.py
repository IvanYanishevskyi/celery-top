from celery_top.state import ClusterState


def _ev(etype: str, **kw) -> dict:
    return {"type": etype, "timestamp": 1000.0, **kw}


def test_worker_online_offline():
    s = ClusterState()
    s.handle_event(_ev("worker-online", hostname="w1"))
    workers, _, _ = s.snapshot()
    assert len(workers) == 1

    s.handle_event(_ev("worker-offline", hostname="w1"))
    workers, _, _ = s.snapshot()
    assert workers[0].online is False


def test_task_lifecycle():
    s = ClusterState()
    s.handle_event(_ev("task-received", uuid="t1", name="emails.send", hostname="w1"))
    s.handle_event(_ev("task-started", uuid="t1", hostname="w1"))
    s.handle_event(_ev("task-succeeded", uuid="t1", hostname="w1", runtime=1.5))

    _, tasks, _ = s.snapshot()
    assert tasks[0].state == "SUCCESS"
    assert tasks[0].runtime == 1.5
    assert tasks[0].name == "emails.send"


def test_task_failure_counts_on_worker():
    s = ClusterState()
    s.handle_event(_ev("task-received", uuid="t1", name="sync.rates", hostname="w1"))
    s.handle_event(_ev("task-failed", uuid="t1", hostname="w1", exception="TimeoutError"))

    workers, tasks, _ = s.snapshot()
    assert tasks[0].state == "FAILURE"
    assert workers[0].failed == 1


def test_task_history_is_bounded():
    s = ClusterState()
    for i in range(600):
        s.handle_event(_ev("task-received", uuid=f"t{i}", name="x", hostname="w1"))
    _, tasks, _ = s.snapshot()
    assert len(tasks) <= 500

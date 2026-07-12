# celery-top

htop for Celery. One command and you see what your cluster is doing right now — workers, tasks, failures, retries. No web server, nothing to deploy.

```
pip install celery-top
celery-top -b redis://localhost:6379/0
```

Early alpha. The live view works, the rest is on the way — see the roadmap below.

## Why

Every time our queues acted up, I had two options. Flower — which someone has to deploy, keep alive and hide behind a proxy. Or `celery inspect active`, which dumps a wall of JSON at the exact moment I have zero patience for reading JSON.

What I actually wanted at 3am was `top`, but for Celery. Couldn't find one, so I'm writing it.

## How it works

Celery workers already broadcast events to your broker — task started, task failed, heartbeats. celery-top just listens to that stream and draws it with [Textual](https://github.com/Textualize/textual). That's the whole trick: your workers don't know it exists, nothing gets installed on the cluster side.

The only requirement is that events are turned on. Run workers with `-E`, or flip it at runtime:

```
celery -A yourapp control enable_events
```

## What works / what's next

Works now:

- live worker table: online/offline, active tasks, processed and failed counts
- live task feed with state, runtime and retries

Next, roughly in order:

- [ ] queue depth (Redis `LLEN`, then RabbitMQ)
- [ ] task detail pane — args, traceback, timeline
- [ ] `r` to retry, `k` to revoke, right from the table
- [ ] p95 runtime per task type
- [ ] filtering and sorting

If one of these is the thing you're missing — open an issue, it moves up the list.

## Development

```
pip install -e ".[dev]"
pytest
ruff check .
```

MIT.

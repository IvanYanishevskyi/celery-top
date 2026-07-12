# celery-top

**htop for Celery.** A real-time terminal dashboard for your Celery cluster: workers, tasks, failures and retries — one command, no web server.

```
pip install celery-top
celery-top -b redis://localhost:6379/0
```

> ⚠️ Early alpha. The core event loop works; queues view, task details and actions (retry/revoke) are on the roadmap.

## Why

- **Flower** is a web app: you have to deploy it, expose a port, keep it running.
- **`celery inspect`** dumps raw JSON you can't read during an incident.
- **celery-top** is what you actually want at 3 AM: run one command, see what's happening.

## How it works

Celery workers publish events (`task-started`, `task-succeeded`, `worker-heartbeat`, ...) to the broker. celery-top consumes that stream and renders live state with [Textual](https://github.com/Textualize/textual).

Make sure events are enabled:

```
celery -A yourapp control enable_events
```

Or run workers with `-E`.

## Roadmap

- [ ] Queue depths (Redis `LLEN` / RabbitMQ)
- [ ] Task detail pane (args, traceback, timeline)
- [ ] Actions: retry, revoke from the UI
- [ ] p95 runtime per task type
- [ ] Filter and sort

## Development

```
pip install -e ".[dev]"
pytest
ruff check .
```

## License

MIT

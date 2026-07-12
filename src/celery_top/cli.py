"""Command-line entry point."""

from __future__ import annotations

import argparse
import os

from .app import CeleryTopApp


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="celery-top",
        description="htop for Celery: real-time terminal dashboard for queues, workers and tasks",
    )
    parser.add_argument(
        "-b",
        "--broker",
        default=os.environ.get("CELERY_BROKER_URL", "redis://localhost:6379/0"),
        help="broker URL (default: $CELERY_BROKER_URL or redis://localhost:6379/0)",
    )
    args = parser.parse_args()
    CeleryTopApp(broker_url=args.broker).run()


if __name__ == "__main__":
    main()

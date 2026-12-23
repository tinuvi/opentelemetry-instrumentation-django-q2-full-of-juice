"""What more than one test module needs."""

from __future__ import annotations

from typing import Any

from django_q.signals import post_enqueue


def send_post_enqueue(task: dict, exc_info: Any = None) -> list:
    """Send `post_enqueue` for `task` the way `async_task` does; return `send_robust`'s responses."""
    return post_enqueue.send_robust(sender="django_q", task=task, exc_info=exc_info)

"""Task fixtures used by integration tests. Must be importable by django-q2 worker."""

from __future__ import annotations

import time

import django_q.tasks
from django_q.tasks import async_task


def noop(*args, **kwargs):
    return args, kwargs


def add(x: int, y: int) -> int:
    return x + y


def boom():
    raise RuntimeError("boom!")


def cascade_two(payload: str) -> str:
    """Enqueues a deeper task while running, exercising cascading propagation."""
    async_task("tests.fixtures.noop", payload, sync=True)
    return payload


def cascade_three(payload: str) -> str:
    """Enqueues a middle task which itself enqueues a leaf — 3 levels deep."""
    async_task("tests.fixtures.cascade_two", payload, sync=True)
    return payload


def sleepy(seconds: float) -> float:
    time.sleep(seconds)
    return seconds


def enqueue_noop(payload: str) -> str:
    """
    Enqueue a leaf task while running, resolving `async_task` at call time.

    `cascade_two` above calls the reference this module bound when it was first
    imported — which may predate, or outlive, whatever is installed on
    `django_q.tasks` now. This one always goes through the current one.
    """
    django_q.tasks.async_task("tests.fixtures.noop", payload, sync=True)
    return payload


def enqueue_boom() -> None:
    """Enqueue a task that raises; in sync mode the failure comes back up through this call."""
    django_q.tasks.async_task("tests.fixtures.boom", sync=True)

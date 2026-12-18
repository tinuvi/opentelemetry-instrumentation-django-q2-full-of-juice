"""
No models — this module is here for *when* Django imports it.

`apps.populate()` imports every app's `models` module before it calls any
`AppConfig.ready()`, and `TasksAppConfig.ready()` is where the instrumentor is
installed. So the name bound below is what a module holds when it runs
`from django_q.tasks import async_task` too early for the instrumentor's
wrapper: the provider's own function. `views.enqueue_early_import` enqueues
through it.
"""

from __future__ import annotations

import contextvars
from collections.abc import Iterator
from contextlib import contextmanager

from django.db.models.signals import post_save
from django.dispatch import receiver
from django_q.models import OrmQ
from django_q.tasks import async_task as async_task_imported_before_instrument
from opentelemetry import trace

__all__ = ["async_task_imported_before_instrument", "marking_broker_insert"]

_tracer = trace.get_tracer("tasks_app")
_MARK_BROKER_INSERT: contextvars.ContextVar[bool] = contextvars.ContextVar("mark_broker_insert", default=False)

BROKER_INSERT_SPAN = "broker-insert"


@contextmanager
def marking_broker_insert() -> Iterator[None]:
    """Open a `broker-insert` span for every queue row saved inside the block."""
    token = _MARK_BROKER_INSERT.set(True)
    try:
        yield
    finally:
        _MARK_BROKER_INSERT.reset(token)


@receiver(post_save, sender=OrmQ)
def _mark_broker_insert(sender, instance, created, **kwargs) -> None:
    # The ORM broker enqueues by saving an `OrmQ` row, so this runs inside
    # `broker.enqueue` — in the middle of the publish. The span it opens stands
    # in for the INSERT a database instrumentation would report, and its parent
    # tells whether the PRODUCER span was still the current one at that point.
    if created and _MARK_BROKER_INSERT.get():
        with _tracer.start_as_current_span(BROKER_INSERT_SPAN):
            pass

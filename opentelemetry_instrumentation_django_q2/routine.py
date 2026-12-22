"""
Keep what a django-q2 cluster does for itself out of the traces.

A cluster polls its queue, reports its status and looks for due schedules all the
time, and keeps the books of every task it runs. With a database or a Redis
instrumentation active, each of those statements is a trace of its own: a root
CLIENT span that belongs to no task. Four methods are wrapped so that they run
with instrumentation suppressed. Three things have to hold, and whatever isn't
sure to be routine stays visible:

- The process is one of the cluster's. Anywhere else (a web process, a management
  command) nothing is hidden.
- No span is current. The broker's `INSERT` runs under the PRODUCER span and the
  code of a task under the CONSUMER span, so neither is hidden.
- For a query, that it names a table of django-q2. A hook and the receivers of
  `Task`'s signals run in the middle of the bookkeeping, and their queries on any
  other table are the user's.
"""

from __future__ import annotations

import re
from multiprocessing import current_process
from typing import Any

from opentelemetry import trace
from opentelemetry.instrumentation.utils import suppress_instrumentation, unwrap
from wrapt import wrap_function_wrapper

# The name django-q2 gives every process of a cluster: `f"Process-{uuid4().hex}"`.
# The whole uuid, since `Process-1` is what multiprocessing calls anyone's child.
# If django-q2 ever renames them the routine shows up again, nothing else is hidden.
_CLUSTER_PROCESS_NAME = re.compile(r"Process-[0-9a-f]{32}")
# Upper case too: Oracle folds the names.
_DJANGO_Q_TABLE = re.compile(r"\bdjango_q_(?:ormq|schedule|task)\b", re.IGNORECASE)


def _is_routine() -> bool:
    # These wrappers run for every query of every instrumented process, so the
    # check that lets a web process go comes first.
    return (
        _CLUSTER_PROCESS_NAME.fullmatch(current_process().name) is not None
        and not trace.get_current_span().get_span_context().is_valid
    )


def _silence(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
    if not _is_routine():
        return wrapped(*args, **kwargs)
    with suppress_instrumentation():
        return wrapped(*args, **kwargs)


def _silence_django_q_query(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
    if not _is_routine():
        return wrapped(*args, **kwargs)
    sql = args[0] if args else kwargs.get("sql")
    # Not always a string: psycopg takes composed statements. The ORM only sends strings.
    if not isinstance(sql, str) or not _DJANGO_Q_TABLE.search(sql):
        return wrapped(*args, **kwargs)
    with suppress_instrumentation():
        return wrapped(*args, **kwargs)


_WRAPPERS = (
    # The status of the cluster, which goes to the cache or to the broker.
    ("django_q.status", "Stat", "save", _silence),
    # The queries on the queue, the schedules and the results. The method and not
    # `connection.execute_wrappers`: that list is a stack, and a wrapper added while
    # the user has one of theirs in place is the one Django removes when theirs ends.
    ("django.db.backends.utils", "CursorWrapper", "execute", _silence_django_q_query),
    # What Django sends on its own before a query, straight to the driver: the setup
    # of a new connection (one per poll with `CONN_MAX_AGE=0`, the default) and the
    # `SELECT 1` of `CONN_HEALTH_CHECKS`.
    ("django.db.backends.base.base", "BaseDatabaseWrapper", "ensure_connection", _silence),
    ("django.db.backends.base.base", "BaseDatabaseWrapper", "close_if_health_check_failed", _silence),
)


def silence_cluster_routine() -> None:
    for module, class_name, method, wrapper in _WRAPPERS:
        wrap_function_wrapper(module, f"{class_name}.{method}", wrapper)


def restore_cluster_routine() -> None:
    for module, class_name, method, _ in _WRAPPERS:
        unwrap(f"{module}.{class_name}", method)

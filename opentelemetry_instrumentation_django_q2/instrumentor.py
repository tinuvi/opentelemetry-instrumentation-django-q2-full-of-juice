"""Instrumentor entry point — wires django-q2 signals to OpenTelemetry spans."""

from __future__ import annotations

import contextvars
import logging
from collections.abc import Collection
from dataclasses import dataclass
from time import time_ns
from timeit import default_timer
from typing import Any

from opentelemetry import context as context_api
from opentelemetry import trace
from opentelemetry.instrumentation.dependencies import (
    DependencyConflict,
    get_dependency_conflicts,
)
from opentelemetry.instrumentation.instrumentor import BaseInstrumentor
from opentelemetry.instrumentation.utils import unwrap
from opentelemetry.metrics import get_meter
from opentelemetry.propagate import extract, inject
from opentelemetry.semconv._incubating.attributes.messaging_attributes import (
    MESSAGING_CLIENT_ID,
    MESSAGING_DESTINATION_NAME,
    MESSAGING_MESSAGE_CONVERSATION_ID,
    MESSAGING_MESSAGE_ID,
    MESSAGING_OPERATION_TYPE,
    MESSAGING_SYSTEM,
    MessagingOperationTypeValues,
)
from opentelemetry.semconv.attributes.exception_attributes import (
    EXCEPTION_MESSAGE,
    EXCEPTION_STACKTRACE,
    EXCEPTION_TYPE,
)
from opentelemetry.trace.status import Status, StatusCode
from wrapt import wrap_function_wrapper

from opentelemetry_instrumentation_django_q2 import utils
from opentelemetry_instrumentation_django_q2.package import (
    _instruments,
    _instruments_any,
)
from opentelemetry_instrumentation_django_q2.routine import (
    restore_cluster_routine,
    silence_cluster_routine,
)
from opentelemetry_instrumentation_django_q2.utils import (
    OTEL_CARRIER_KEY,
    attach_task_context,
    clear_task_context,
    describe_func,
    detach_task_context,
    parse_worker_result,
)
from opentelemetry_instrumentation_django_q2.version import __version__

_logger = logging.getLogger("opentelemetry_instrumentation_django_q2")

_MESSAGING_SYSTEM_NAME = "django_q2"
_DEFAULT_DESTINATION = "default"
_PRODUCER_OP = MessagingOperationTypeValues.PUBLISH.value
_CONSUMER_OP = MessagingOperationTypeValues.PROCESS.value
_SCHEMA_URL = "https://opentelemetry.io/schemas/1.34.0"
_TASK_DURATION_METRIC = "django_q2.task.duration"
_PUBLISH_DURATION_METRIC = "django_q2.publish.duration"
_STATE_SUCCESS = "success"
_STATE_ERROR = "error"
# Private task-dict key. django-q2's worker pops `task["timeout"]` before
# firing `pre_execute` (it consumes it as the Sentinel's per-task kill budget,
# see `django_q/worker.py`), so the consumer signal handler can't read the
# caller's per-task override directly. We stash a copy under this key at
# pre_enqueue time — it survives the pickle/unpickle round-trip through the
# broker and lets the consumer span report the same value the producer span did.
_TIMEOUT_STASH_KEY = "_otel_timeout"

# Set by _wrap_async_task while it runs, read by _on_pre_enqueue. Lets the signal
# handler tell "wrap is live, enrich its span" from "wrap was bypassed (caller
# pre-imported async_task before instrument() ran), fall back to a tiny span".
_ACTIVE_PRODUCER_SPAN: contextvars.ContextVar[Any] = contextvars.ContextVar(
    "_otel_django_q2_active_producer_span",
    default=None,
)

# Mirrors the destination value `_on_pre_enqueue` writes onto the span so the
# wrap's finally block can label the publish histogram with the *resolved*
# cluster (django-q2 fills task["cluster"] in from Q_CLUSTER defaults when the
# caller didn't pass `cluster=`). Without this we'd record histogram samples
# under `default` while the span carries `sample-cluster` — same task, two
# stories. Reset alongside _ACTIVE_PRODUCER_SPAN to stay symmetric.
_RESOLVED_DESTINATION: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "_otel_django_q2_resolved_destination",
    default=None,
)


@dataclass(eq=False, slots=True)
class _OpenPublish:
    """
    A publish opened on `pre_enqueue` and waiting for its `post_enqueue`.

    Kept here and not in the task dict: the dict is what django-q2 signs and
    ships, and every `pre_enqueue` receiver after ours would see (and could
    snapshot) whatever we added to it.
    """

    # The dict `pre_enqueue` received. `post_enqueue` hands over the very same
    # object, and that identity (`is`) is what pairs the two signals — nothing
    # inside the dict, which another receiver may rewrite in between. Set to
    # None once the publish leaves the stack: a copy of the context taken while
    # the publish was open still holds this entry, and must not keep the task's
    # arguments alive through it.
    task: Any
    # `task["id"]` as it was on `pre_enqueue`, for log lines.
    task_id: Any
    span: Any
    # The context that was current before `pre_enqueue`, the one attached there
    # (the span's) and the token that goes from the second back to the first.
    previous_context: Any
    context: Any
    token: Any
    start_time: float
    func_repr: str
    destination: str


@dataclass(eq=False, slots=True)
class _GuardedCall:
    """
    What the two signal receivers tell the `async_task` wrapper about the call it is guarding.

    The wrapper has to report a call that failed without our `pre_enqueue`
    receiver opening a publish for it, and it never sees the task dict, so it
    can't ask "was *this* task opened?" directly.
    """

    # Our `pre_enqueue` receiver opened a publish while this was the innermost
    # guarded call. That is this call's own publish, unless a receiver that
    # runs before ours enqueued another task through a reference that bypasses
    # the wrapper — the case the next field settles.
    opened: bool = False
    # The exceptions that a `post_enqueue` reported for tasks we hold no
    # publish for: calls that failed after sending `pre_enqueue` but before our
    # receiver saw them. One is forgotten again when a publish we did open ends
    # with that very exception — then it was raised by a nested call and
    # travelled out through one that has its span. Compared by identity with
    # the exception leaving the guarded call; held only while the call lasts.
    unopened_failures: tuple[BaseException, ...] = ()
    # The tasks our `pre_enqueue` receiver started a span for and then could
    # not open a publish for (it failed or was interrupted in between). Their
    # span exists, so their `post_enqueue`, which finds no publish, isn't an
    # unreported call.
    spans_started_for: tuple[Any, ...] = ()
    # Set when the guarded call ends. An interruption at the very edges of the
    # wrapper can leave `_GUARDED_CALL` pointing at a call that is over: the
    # receivers must not report to it. Nobody reads it anymore, and what they
    # left there would pile up for as long as the thread lives.
    over: bool = False


# Publishes that are open in the current context, innermost last. A stack
# because publishes nest: in sync mode the task runs inline between the two
# signals, and a task that enqueues another fires `pre(outer)`, `pre(inner)`,
# `post(inner)`, `post(outer)`. A ContextVar because the entries hold context
# tokens, which are only valid in the context that created them — each thread
# (and each greenlet, each asyncio task) gets its own stack, the same way it
# gets its own OpenTelemetry context. The value is an immutable tuple, replaced
# on every push and pop, so a context copied mid-publish never shares a mutable
# stack.
_OPEN_PUBLISHES: contextvars.ContextVar[tuple[_OpenPublish, ...]] = contextvars.ContextVar(
    "_otel_django_q2_open_publishes",
    default=(),
)

# The innermost `async_task` call that is running through the wrapper in the
# current context, if any — see `_guard_async_task`.
_GUARDED_CALL: contextvars.ContextVar[_GuardedCall | None] = contextvars.ContextVar(
    "_otel_django_q2_guarded_call",
    default=None,
)


class DjangoQ2Instrumentor(BaseInstrumentor):
    """Connect django-q2's signals to OpenTelemetry spans (producer / consumer)."""

    def __init__(self):
        super().__init__()
        # `BaseInstrumentor` is a singleton: `DjangoQ2Instrumentor()` returns the
        # same object every time, and Python then runs `__init__` on it again.
        # Without this guard a second `DjangoQ2Instrumentor()` — the
        # `DjangoQ2Instrumentor().uninstrument()` teardown, or a second
        # `AppConfig` calling `instrument()` — would reset the state of the live
        # instrumentation below: which signals are connected, the broker type,
        # the worker name, the bookkeeping of tasks in flight.
        if getattr(self, "_state_initialized", False):
            return
        self._state_initialized = True
        # Per-task start time keyed by task id. Populated in _on_pre_execute and
        # drained in _on_post_execute_in_worker so the histogram records real
        # consumer-side wall time (the user's function call, not the worker loop).
        self._task_start_times: dict[str, float] = {}
        # Set once per worker process from `post_spawn`. Stamped on every CONSUMER
        # span as `django_q2.worker` / `messaging.client.id`. Producers don't
        # know which worker will pick a task up, so they don't get this.
        self._worker_name: str | None = None
        # Resolved once from django-q2's broker-selection precedence (Conf.BROKER_CLASS
        # → IRON_MQ → SQS → ORM → MONGO → redis default) at `_instrument()` time.
        # Stamped on every PRODUCER and CONSUMER span as `django_q2.broker.type` so
        # operators can split observability by backend without out-of-band metadata
        # (e.g. distinguishing orm-broker latency from redis-broker latency in a
        # multi-cluster fleet, or proving an orm→redis migration is taking effect).
        # Kept off the metric labels deliberately: single-broker fleets — the
        # common case — would carry a constant column on every histogram series
        # forever, and removing a label later is a breaking change for downstream
        # dashboards. Adding the dimension to spans is non-breaking.
        self._broker_type: str | None = None
        # Per-chain attach tokens keyed by the just-finished task["id"]. Populated
        # by `_on_pre_chain_progress` (juice-fork only) and drained by
        # `_on_post_chain_progress`. Holds the consumer-context attach token so
        # the next link's PRODUCER span lands as a child of the previous link's
        # CONSUMER span — matching the in-task async_task cascade shape.
        self._chain_progress_tokens: dict[str, object] = {}
        # Flipped True in `_instrument()` iff the juice fork's chain-progress
        # signals are importable. Lets `_uninstrument()` skip a disconnect that
        # would raise on upstream django-q2 (where the signals don't exist).
        self._chain_signals_connected: bool = False
        # Flipped True in `_instrument()` iff the installed `django_q` exposes
        # `post_enqueue`. While True the PRODUCER span and the publish histogram
        # come from the `pre_enqueue` / `post_enqueue` pair; while False they
        # come from the `async_task` wrapper, as they always did.
        self._enqueue_signals_connected: bool = False

    def instrumentation_dependencies(self) -> Collection[str]:
        return _instruments

    def _check_dependency_conflicts(self) -> DependencyConflict | None:
        # `BaseInstrumentor`'s default `_check_dependency_conflicts` checks
        # only `instrumentation_dependencies()` (an "all-of" list). Our case
        # needs "any-of" semantics: upstream `django-q2` and the fork
        # `django-q2-full-of-juice` ship the same `django_q` import package
        # under different PyPI distribution names — only one is ever installed,
        # and either one is enough for the instrumentor to function. Without
        # this override, installing the fork instead of upstream would surface
        # as `DependencyConflict: requested "django-q2 >= 1.10.0" but found
        # "None"` and `instrument()` would silently return without wiring any
        # signals.
        return get_dependency_conflicts((), deps_any=_instruments_any)

    def _instrument(self, **kwargs) -> None:
        from django_q.signals import (
            post_execute_in_worker,
            post_spawn,
            pre_enqueue,
            pre_execute,
        )

        tracer_provider = kwargs.get("tracer_provider")
        self._tracer = trace.get_tracer(
            __name__,
            __version__,
            tracer_provider,
            # Pin to the messaging spec version we target — collectors can use this
            # to translate / validate the attributes we emit.
            schema_url=_SCHEMA_URL,
        )

        meter_provider = kwargs.get("meter_provider")
        meter = get_meter(__name__, __version__, meter_provider, schema_url=_SCHEMA_URL)
        # One histogram, time in seconds — same shape as Celery's runtime metric
        # so dashboards built for "task duration by queue" port directly. We pick
        # `django_q2.task.duration` over Celery's `flower.task.runtime.seconds`
        # because the latter name leaks the Flower UI's lineage, not the framework.
        self._task_duration_histogram = meter.create_histogram(
            name=_TASK_DURATION_METRIC,
            unit="s",
            description="Wall-clock time spent running a django-q2 task in the worker.",
        )
        # Producer-side counterpart. Recorded where the PRODUCER span ends (on
        # `post_enqueue`, or in the async_task wrap when the installed django_q
        # has no such signal) so it covers what the span covers — broker.enqueue +
        # signing roundtrip in async mode, full inline run in sync mode. Celery
        # records only the consumer-side; we expose both so operators can spot a
        # slow broker (publish.duration high, task.duration normal) vs slow workers.
        self._task_publish_duration_histogram = meter.create_histogram(
            name=_PUBLISH_DURATION_METRIC,
            unit="s",
            description="Wall-clock time spent publishing a django-q2 task from the producer.",
        )

        # Resolve the broker backend once. django-q2 has a single broker per
        # cluster, so this never changes after Q_CLUSTER is loaded.
        self._broker_type = _resolve_broker_type()

        # Two ways to bracket the publish, picked by what the installed
        # `django_q` offers:
        #
        # - `post_enqueue` exists (`tinuvi/django-q2-full-of-juice` >= 0.4.0). It
        #   pairs with `pre_enqueue`: both fire inside `async_task`, around the
        #   signing and the broker call. The PRODUCER span opens on the first and
        #   closes on the second, whichever reference to `async_task` the caller
        #   holds — a module that ran `from django_q.tasks import async_task`
        #   before `instrument()` is timed like any other.
        # - It doesn't (upstream django-q2, older fork releases): `ImportError`
        #   is the expected outcome there. `pre_enqueue` alone would give a span
        #   with ~0 duration, so the span comes from the wrapper and `pre_enqueue`
        #   only enriches it.
        try:
            # pyrefly: ignore  # missing-module-attribute
            from django_q.signals import post_enqueue
        except ImportError:
            post_enqueue = None
        if post_enqueue is not None:
            # Connected, and the mode settled, before the wrapper below can be
            # called: a call that found the wrapper in place but the mode still
            # undecided would open a span there and a second one here.
            #
            # The two receivers sit as close to the publish as connection order
            # allows. `pre_enqueue`: last among the receivers connected so far,
            # which is where `connect` puts it. `post_enqueue`: moved ahead of
            # them. So their work stays out of the measured interval, and one
            # that brackets the publish with a context of its own (attach on
            # `pre_enqueue`, detach on `post_enqueue`) wraps around ours
            # instead of crossing it. Being first on `post_enqueue` is also
            # what keeps another receiver from skipping the close: the signal
            # is dispatched with `send_robust`, which stops an `Exception` in
            # one receiver from reaching the next, but not a `BaseException`
            # (a `gevent.Timeout`, an interrupt).
            #
            # The receiver that closes is connected before the one that opens:
            # a publish another thread makes between the two connections is
            # then left alone, instead of opened with nothing there to close it.
            _connect_ahead_of_other_receivers(post_enqueue, self._on_post_enqueue)
            pre_enqueue.connect(self._on_pre_enqueue_open_publish, weak=False)
            self._enqueue_signals_connected = True

        # Wrap the public entry point. What the wrapper does depends on the mode
        # settled above — see `_wrap_async_task`.
        wrap_function_wrapper("django_q.tasks", "async_task", self._wrap_async_task)

        if post_enqueue is None:
            pre_enqueue.connect(self._on_pre_enqueue, weak=False)
        pre_execute.connect(self._on_pre_execute, weak=False)
        post_execute_in_worker.connect(self._on_post_execute_in_worker, weak=False)
        post_spawn.connect(self._on_post_spawn, weak=False)

        # `tinuvi/django-q2-full-of-juice` adds two signals on top of upstream
        # so chain progression carries a trace context across links. Upstream
        # django-q2 doesn't ship these — `ImportError` is the expected outcome
        # there and degrades cleanly to the existing "chain links 2..N start
        # fresh traces" behavior. Static type checkers only see upstream stubs,
        # hence the suppression — the runtime guard above is the real check.
        try:
            # pyrefly: ignore  # missing-module-attribute
            from django_q.signals import post_chain_progress, pre_chain_progress
        except ImportError:
            _logger.debug(
                "django-q2 build does not expose chain-progress signals; "
                "chain continuity past the first link will not be propagated"
            )
        else:
            pre_chain_progress.connect(self._on_pre_chain_progress, weak=False)
            post_chain_progress.connect(self._on_post_chain_progress, weak=False)
            self._chain_signals_connected = True

        silence_cluster_routine()
        _logger.debug("DjangoQ2Instrumentor instrumented")

    def _uninstrument(self, **kwargs) -> None:
        import django_q.tasks
        from django_q.signals import (
            post_execute_in_worker,
            post_spawn,
            pre_enqueue,
            pre_execute,
        )

        restore_cluster_routine()
        unwrap(django_q.tasks, "async_task")
        pre_enqueue.disconnect(self._on_pre_enqueue)
        if self._enqueue_signals_connected:
            # The receiver that opens goes first, as it was connected last: a
            # publish another thread makes meanwhile is never opened with
            # nothing left to close it.
            pre_enqueue.disconnect(self._on_pre_enqueue_open_publish)
            # Same defensive guard as the chain-progress signals below.
            try:
                # pyrefly: ignore  # missing-module-attribute
                from django_q.signals import post_enqueue

                post_enqueue.disconnect(self._on_post_enqueue)
            except ImportError:
                pass
            self._enqueue_signals_connected = False
        # With `post_enqueue` disconnected nothing would close a publish that is
        # open right now, so close the ones this context holds. A publish open
        # in another thread can't be reached from here (a ContextVar is only
        # visible from its own context): one made through the wrapper is closed
        # by the wrapper when its call ends, one that bypassed it stays open.
        # Tearing down while other threads are enqueuing is on the caller.
        self._abandon_open_publishes(0, restore_context=True)
        pre_execute.disconnect(self._on_pre_execute)
        post_execute_in_worker.disconnect(self._on_post_execute_in_worker)
        post_spawn.disconnect(self._on_post_spawn)
        if self._chain_signals_connected:
            # Defensive: the juice fork's signals were importable at
            # `_instrument()` time; in principle the module could be re-imported
            # against upstream between then and now, so swallow ImportError.
            try:
                # pyrefly: ignore  # missing-module-attribute
                from django_q.signals import post_chain_progress, pre_chain_progress

                pre_chain_progress.disconnect(self._on_pre_chain_progress)
                post_chain_progress.disconnect(self._on_post_chain_progress)
            except ImportError:
                pass
            self._chain_signals_connected = False
        # Detach any tokens stranded by an interrupted chain — leaving them
        # attached would leak the consumer context into unrelated work.
        for token in self._chain_progress_tokens.values():
            try:
                context_api.detach(token)
            except Exception:
                _logger.debug("Failed to detach a stranded chain-progress token", exc_info=True)
        self._chain_progress_tokens.clear()
        clear_task_context()
        self._task_start_times.clear()
        self._worker_name = None
        self._broker_type = None
        _logger.debug("DjangoQ2Instrumentor uninstrumented")

    def _wrap_async_task(self, wrapped, instance, args, kwargs):
        if self._enqueue_signals_connected:
            return self._guard_async_task(wrapped, args, kwargs)
        # args[0] is `func` — see django_q.tasks.async_task signature.
        func = args[0] if args else kwargs.get("func")
        func_repr = describe_func(func)
        span = self._tracer.start_span(
            f"async_task/{func_repr}",
            kind=trace.SpanKind.PRODUCER,
        )
        # Open with the static bits — pre_enqueue (or the fallback path below)
        # later fills in task-dict-derived attributes via _apply_task_attributes.
        self._set_messaging_basics(span, _PRODUCER_OP, kwargs.get("cluster"), func_repr)
        # use_span makes this PRODUCER the current context so pre_enqueue's inject()
        # captures it as the carrier's traceparent; end_on_exit closes the span after
        # broker.enqueue returns (or _sync finishes in sync mode) — that's the win
        # over the old approach: real broker-publish duration on the span.
        span_token = _ACTIVE_PRODUCER_SPAN.set(span)
        # Seed the resolved destination with the caller's kwarg — pre_enqueue may
        # overwrite this with the task-dict-resolved cluster once it fires.
        dest_token = _RESOLVED_DESTINATION.set(kwargs.get("cluster") or _DEFAULT_DESTINATION)
        publish_status = _STATE_SUCCESS
        start_time = default_timer()
        try:
            with trace.use_span(span, end_on_exit=True):
                try:
                    return wrapped(*args, **kwargs)
                except BaseException:
                    # Broker publish failed (signing error, DB unreachable, validation,
                    # ...). Tag the histogram before re-raising so dashboards can split
                    # publish failures from publish successes.
                    publish_status = _STATE_ERROR
                    raise
        finally:
            _ACTIVE_PRODUCER_SPAN.reset(span_token)
            # Read before resetting so we observe the value pre_enqueue stored, not
            # the default we started with.
            destination = _RESOLVED_DESTINATION.get() or _DEFAULT_DESTINATION
            _RESOLVED_DESTINATION.reset(dest_token)
            duration = max(default_timer() - start_time, 0.0)
            self._task_publish_duration_histogram.record(
                duration,
                attributes={
                    MESSAGING_DESTINATION_NAME: destination,
                    "django_q2.func": func_repr,
                    "status": publish_status,
                },
            )

    def _guard_async_task(self, wrapped, args, kwargs):
        """
        Run `async_task` while the `pre_enqueue` / `post_enqueue` pair owns the PRODUCER span.

        Opening a span here as well would double it and the histogram point.
        What is left for the wrapper is what the two signals can't give:

        - A guaranteed exit. `post_enqueue` can go missing (an exception raised
          asynchronously while the signal is being dispatched, a receiver that
          another library placed ahead of ours), and a receiver that detaches a
          context of its own after ours has run can bring ours back. Whatever
          happened in between, when the call ends the context is the one it
          started with and the publishes it opened are closed.
        - A call that fails without reaching our `pre_enqueue` handler:
          `async_task` raised before sending the signal, or a receiver ahead
          of ours did. No signal reports that one, so the wrapper keeps doing
          it — see `_report_failure_before_pre_enqueue`. The two receivers
          leave what it needs to tell such a call in `_GuardedCall`.

        A caller that holds a reference taken before `instrument()` doesn't
        pass through here. Its publish is opened and closed by the two signals
        all the same; only this safety net is missing.
        """
        open_before = len(_OPEN_PUBLISHES.get())
        enclosing_call = _GUARDED_CALL.get()
        call = _GuardedCall()
        start_time_ns = time_ns()
        start_time = default_timer()
        token = None
        failure: BaseException | None = None
        try:
            # Inside the `try`: once the call is announced to the receivers,
            # the `finally` below takes the announcement back, whatever
            # interrupts the lines in between.
            _GUARDED_CALL.set(call)
            # Attaching the context that is already current changes nothing now, and
            # yields the token that puts it back when the call ends.
            token = context_api.attach(context_api.get_current())
            return wrapped(*args, **kwargs)
        except BaseException as exc:
            failure = exc
            raise
        finally:
            try:
                # The caller's context first: the span of the report below has
                # to hang from it, not from something the call left attached.
                if token is not None:
                    context_api.detach(token)
                _GUARDED_CALL.set(enclosing_call)
                self._abandon_open_publishes(open_before, restore_context=False)
                if failure is not None and (
                    not call.opened or any(noted is failure for noted in call.unopened_failures)
                ):
                    self._report_failure_before_pre_enqueue(args, kwargs, failure, start_time_ns, start_time)
            finally:
                # The exception holds this frame through its traceback.
                failure = None
                call.over = True
                call.unopened_failures = ()
                call.spans_started_for = ()

    def _report_failure_before_pre_enqueue(
        self,
        args: tuple,
        kwargs: dict,
        exc: BaseException,
        start_time_ns: int,
        start_time: float,
    ) -> None:
        # The span and the histogram point the wrapper has always produced for
        # such a call — the static attributes only, since no task dict was seen
        # — created now that the call is over. Doesn't raise an `Exception`: it
        # runs in the wrapper's `finally`, where one would replace the caller's.
        try:
            duration = max(default_timer() - start_time, 0.0)
            func_repr = describe_func(args[0] if args else kwargs.get("func"))
            span = self._tracer.start_span(
                f"async_task/{func_repr}",
                kind=trace.SpanKind.PRODUCER,
                start_time=start_time_ns,
            )
            self._set_messaging_basics(span, _PRODUCER_OP, kwargs.get("cluster"), func_repr)
            _end_span(span, exc)
            self._task_publish_duration_histogram.record(
                duration,
                attributes={
                    MESSAGING_DESTINATION_NAME: kwargs.get("cluster") or _DEFAULT_DESTINATION,
                    "django_q2.func": func_repr,
                    "status": _STATE_ERROR,
                },
            )
        except Exception:
            _logger.exception("Failed to report an async_task call that failed before pre_enqueue")

    def _on_pre_enqueue(self, sender: Any, task: dict, **_: Any) -> None:
        active = _ACTIVE_PRODUCER_SPAN.get()
        if active is not None:
            # Wrap is live — enrich the long-lived PRODUCER span with task-derived
            # bits that only exist now (id, name, group, resolved cluster, ...).
            self._apply_task_attributes(active, task)
            # Mirror the cluster the consumer side will see (django-q2's pusher.py
            # stamps `task["cluster"] = Conf.CLUSTER_NAME` server-side after the
            # broker pop). If the caller didn't pass `cluster=` and Q_CLUSTER is
            # configured, look it up so the producer span + publish histogram and
            # the consumer span + task histogram all carry the same destination.
            resolved_cluster = task.get("cluster") or _read_configured_cluster_name()
            if resolved_cluster:
                active.set_attribute(MESSAGING_DESTINATION_NAME, resolved_cluster)
                _RESOLVED_DESTINATION.set(resolved_cluster)
            _stash_timeout(task)
            self._inject_carrier(task)
            return

        # Fallback path: caller imported async_task before instrument() ran, so the
        # wrap was bypassed for this call. We still emit a PRODUCER span (with
        # near-zero duration) so cascading and trace shape stay correct.
        func_repr = describe_func(task.get("func"))
        span = self._tracer.start_span(
            f"async_task/{func_repr}",
            kind=trace.SpanKind.PRODUCER,
        )
        try:
            self._set_messaging_basics(span, _PRODUCER_OP, task.get("cluster"), func_repr)
            self._apply_task_attributes(span, task)
            _stash_timeout(task)
            with trace.use_span(span, end_on_exit=False):
                self._inject_carrier(task)
        finally:
            span.end()

    def _on_pre_enqueue_open_publish(self, sender: Any, task: dict, **_: Any) -> None:
        # `pre_enqueue` receiver used when the installed django_q also sends
        # `post_enqueue`. Opens the PRODUCER span and makes it the current
        # context, so the carrier injected below points at it and whatever runs
        # until `post_enqueue` (signing, the broker's INSERT, the inline run in
        # sync mode) lands under it.
        span = None
        token = None
        previous_context = None
        context = None
        publish = None
        call = _guarded_call()
        try:
            func_repr = describe_func(task.get("func"))
            task_id = task.get("id")
            # Same resolution as the wrapper path: the caller's cluster, else the
            # configured Q_CLUSTER name (what the consumer side will report),
            # else the "default" sentinel. Span and histogram share the value.
            destination = task.get("cluster") or _read_configured_cluster_name() or _DEFAULT_DESTINATION
            previous_context = context_api.get_current()
            if call is not None:
                # Said before the span exists: once it does, the call has its
                # PRODUCER span whatever becomes of it, and the wrapper must
                # not report the call a second time. Should no span come out
                # of this, the `post_enqueue` that follows finds no publish
                # and says so (`unopened_failures`).
                call.opened = True
            # As little as possible between the span and its place on the
            # stack: from there on `post_enqueue` closes it, whatever happens.
            span = self._tracer.start_span(
                f"async_task/{func_repr}",
                kind=trace.SpanKind.PRODUCER,
            )
            start_time = default_timer()
            context = trace.set_span_in_context(span, previous_context)
            token = context_api.attach(context)
            publish = _OpenPublish(
                task=task,
                task_id=task_id,
                span=span,
                previous_context=previous_context,
                context=context,
                token=token,
                start_time=start_time,
                func_repr=func_repr,
                destination=destination,
            )
            _OPEN_PUBLISHES.set((*_OPEN_PUBLISHES.get(), publish))
        except BaseException as exc:
            if publish not in _OPEN_PUBLISHES.get():
                # No publish on the stack (it wasn't created, or wasn't pushed),
                # so no `post_enqueue` will find one: undo here what was done,
                # or the context stays attached and the span never ends.
                # (Interrupted right after the push, the publish is left as it
                # is: `post_enqueue` closes it.)
                if token is not None:
                    context_api.detach(token)
                elif context is not None and previous_context is not None and context_api.get_current() is context:
                    # Interrupted between the attach and its token reaching us.
                    context_api.attach(previous_context)
                if span is not None:
                    span.end()
                    if call is not None:
                        call.spans_started_for = (*call.spans_started_for, task)
            if not isinstance(exc, Exception):
                raise
            # `pre_enqueue` is dispatched with `send`: raising would fail the
            # caller's enqueue over a tracing problem.
            _logger.exception("Failed to open the PRODUCER span for task %s", _task_id_of(task))
            return
        try:
            # The publish is open; the rest describes it and hands the context
            # on. A failure here doesn't cost the span or the histogram point:
            # `post_enqueue` closes the publish all the same. Something that
            # isn't an `Exception` goes on to the caller, and `post_enqueue`
            # reports it like any other failure of the enqueue.
            self._set_messaging_basics(span, _PRODUCER_OP, destination, func_repr)
            self._apply_task_attributes(span, task)
            _stash_timeout(task)
            self._inject_carrier(task)
        except Exception:
            _logger.exception("Failed to describe the PRODUCER span of task %s", _task_id_of(task))

    def _on_post_enqueue(self, sender: Any, task: dict, exc_info: Any = None, **_: Any) -> None:
        # `exc_info` is `None` when `async_task` is about to return, or the
        # `sys.exc_info()` triple of the exception that is about to leave it —
        # same convention as `post_execute_in_worker`. In sync mode that is any
        # exception leaving the inline run, a later chain link's included: the
        # same reading the wrapper's span has always had.
        released = False
        try:
            exc = _live_exception_from(exc_info)
            open_publishes = _OPEN_PUBLISHES.get()
            index = _index_of_open_publish(open_publishes, task)
            if index is None:
                # `pre_enqueue` never reached us for this task: an earlier
                # receiver raised (django-q2 still sends `post_enqueue` then),
                # or the instrumentor was connected between the two signals.
                # Nothing was opened, so there is nothing to close.
                released = True
                call = _guarded_call()
                if (
                    call is not None
                    and exc is not None
                    and not any(started is task for started in call.spans_started_for)
                ):
                    call.unopened_failures = (*call.unopened_failures, exc)
                _logger.debug("post_enqueue had no open publish for task %s; skipping", _task_id_of(task))
                return
            publish = open_publishes[index]
            duration = max(default_timer() - publish.start_time, 0.0)
            try:
                # Bookkeeping first: the context goes back to what it was
                # before `pre_enqueue` and the publish leaves the stack. Ending
                # a span may export it and logging may write somewhere; if
                # either blocks and is interrupted there (a `gevent.Timeout`),
                # nothing is left attached.
                _release_publish(open_publishes, index)
            finally:
                # Off the stack, the publish is out of reach for everything
                # else that closes one (the wrapper, `uninstrument()`): its
                # span is ended from here or never, also when the release was
                # interrupted on its way out.
                if publish not in _OPEN_PUBLISHES.get():
                    released = True
                    try:
                        call = _guarded_call()
                        if call is not None and exc is not None:
                            call.unopened_failures = tuple(
                                noted for noted in call.unopened_failures if noted is not exc
                            )
                        # Whatever sat above the match was opened during this
                        # publish and never closed — pairs nest, so its
                        # `post_enqueue` isn't coming.
                        self._end_abandoned_publishes(open_publishes[index + 1 :])
                    finally:
                        self._end_publish(publish, duration, exc)
        finally:
            if not released:
                # Interrupted before the publish left the stack.
                self._release_interrupted_publish(task)

    def _release_interrupted_publish(self, task: dict) -> None:
        open_publishes = _OPEN_PUBLISHES.get()
        index = _index_of_open_publish(open_publishes, task)
        if index is None:
            return
        _release_publish(open_publishes, index)
        self._end_abandoned_publishes(open_publishes[index:])

    def _end_publish(self, publish: _OpenPublish, duration: float, exc: BaseException | None) -> None:
        try:
            _end_span(publish.span, exc)
        finally:
            self._task_publish_duration_histogram.record(
                duration,
                attributes={
                    MESSAGING_DESTINATION_NAME: publish.destination,
                    "django_q2.func": publish.func_repr,
                    # The histogram does count a `BaseException`: the publish
                    # didn't complete, whatever the reason.
                    "status": _STATE_SUCCESS if exc is None else _STATE_ERROR,
                },
            )

    def _abandon_open_publishes(self, keep: int, *, restore_context: bool) -> None:
        """
        Close every publish of this context but the first `keep`, without its `post_enqueue`.

        Their outcome is unknown, so the spans end with no status and no
        histogram point is recorded. Doesn't raise an `Exception`: it runs in a
        `finally` of the `async_task` wrapper, where one would replace the
        caller's own.

        `restore_context` is False when the caller has put the context back
        itself (the wrapper, with a token of its own). When True, each
        publish's token is used only while its own context is still the current
        one: `detach` puts back whatever was current before the matching
        `attach`, in any order, so once something else moved the context (an
        enclosing scope that ended, or one still open on top) rewinding would
        bring a finished scope back or drop a live one.
        """
        open_publishes = _OPEN_PUBLISHES.get()
        if len(open_publishes) <= keep:
            return
        abandoned = open_publishes[keep:]
        # Bookkeeping before anything that can block, as in `_on_post_enqueue`.
        if restore_context:
            for publish in reversed(abandoned):
                if context_api.get_current() is publish.context:
                    context_api.detach(publish.token)
        _OPEN_PUBLISHES.set(open_publishes[:keep])
        for publish in abandoned:
            publish.task = None
        self._end_abandoned_publishes(abandoned)

    def _end_abandoned_publishes(self, abandoned: tuple[_OpenPublish, ...]) -> None:
        # Innermost first, the order their own `post_enqueue` would have ended them.
        for publish in reversed(abandoned):
            try:
                _logger.warning(
                    "Closing the PRODUCER span of task %s without an outcome: "
                    "its post_enqueue signal did not arrive, or was not handled to the end",
                    publish.task_id,
                )
                publish.span.end()
            except Exception:
                _logger.exception("Failed to close the PRODUCER span of task %s", publish.task_id)

    def _set_messaging_basics(self, span, op_type: str, destination: str | None, func_repr: str) -> None:
        """Fields known at span-open time: system / op_type / destination / func."""
        if not span.is_recording():
            return
        span.set_attribute(MESSAGING_SYSTEM, _MESSAGING_SYSTEM_NAME)
        span.set_attribute(MESSAGING_OPERATION_TYPE, op_type)
        span.set_attribute(MESSAGING_DESTINATION_NAME, destination or _DEFAULT_DESTINATION)
        span.set_attribute("django_q2.func", func_repr)
        if self._broker_type:
            span.set_attribute("django_q2.broker.type", self._broker_type)

    def _apply_task_attributes(self, span, task: dict) -> None:
        """
        Attributes derived from the django-q2 task dict.

        Shared between producer (pre_enqueue) and consumer (pre_execute) so the
        attribute pack stays in lockstep on both ends of a trace.
        """
        if not span.is_recording():
            return
        task_id = task.get("id")
        if task_id is not None:
            span.set_attribute(MESSAGING_MESSAGE_ID, task_id)
        if task.get("name"):
            span.set_attribute("django_q2.task.name", task["name"])
        if task.get("group"):
            span.set_attribute("django_q2.group", task["group"])
            # Standard semconv: gives generic messaging dashboards a single key to
            # group related messages on. Mirrors Celery's `correlation_id` usage.
            span.set_attribute(MESSAGING_MESSAGE_CONVERSATION_ID, task["group"])
        cluster = task.get("cluster")
        if cluster:
            span.set_attribute(MESSAGING_DESTINATION_NAME, cluster)
        if task.get("cached"):
            span.set_attribute("django_q2.cached", True)
        if task.get("sync"):
            span.set_attribute("django_q2.sync", True)
        if task.get("ack_failure"):
            span.set_attribute("django_q2.ack_failure", True)
        hook = task.get("hook")
        # django-q2 accepts either a dotted-path string or a callable. Only the
        # string form makes a useful attribute; repr-ing a function pointer leaks
        # a memory address that's useless for filtering or grouping.
        if isinstance(hook, str) and hook:
            span.set_attribute("django_q2.hook", hook)
        iter_count = task.get("iter_count")
        if isinstance(iter_count, int) and not isinstance(iter_count, bool) and iter_count > 0:
            span.set_attribute("django_q2.iter_count", iter_count)
        chain = task.get("chain")
        if isinstance(chain, list):
            span.set_attribute("django_q2.chain_length", len(chain))
        # `task["attempt"]` is stamped by the juice fork's pusher on every
        # dequeue: 1 on first delivery, 2..N on re-deliveries (the broker
        # re-pops when the worker didn't ack before `Conf.RETRY` elapsed).
        # Upstream `django-q2 1.10.x` doesn't populate this field — absent
        # then stamps no attribute, which is the cleanest "no instrumentation
        # signal for retries" indicator we can give dashboards.
        #
        # Stamped on first delivery too: gating on `>1` would make
        # "field absent" ambiguous (no retries vs no instrumentation). We pay
        # one extra constant column on attempt-1 spans for the disambiguation.
        #
        # Deliberately not added to histogram labels — most tasks succeed on
        # attempt 1, so the column would be a constant on every series.
        # Removing a metric label later is a breaking change for downstream
        # dashboards; adding it is not. Same argument as `django_q2.broker.type`.
        #
        # No semconv-aligned mirror today: opentelemetry-semantic-conventions
        # ships only vendor-specific keys (GCP Pub/Sub, Azure Service Bus) at
        # the 1.34.0 pin. A general `messaging.message.delivery.attempt` would
        # be the natural mirror — revisit when the semconv-python package
        # exposes one (likely the messaging.message.* incubating namespace).
        attempt = task.get("attempt")
        if _is_positive_int(attempt):
            span.set_attribute("django_q2.attempt", attempt)
        # django-q2's `timeout` accepts an integer number of seconds. We stamp
        # only positive ints so the attribute always represents a real budget
        # and not a `null`/`0` sentinel — dashboards can express "duration / timeout"
        # ratios and "timeout-vs-error" filters without a NULL-handling clause.
        #
        # Prefer the live `task["timeout"]` if present; fall back to the private
        # `_otel_timeout` stash. The consumer side will only ever see the stash
        # because django-q2's worker pops `task["timeout"]` before pre_execute
        # fires (see _TIMEOUT_STASH_KEY's docstring). On the producer side, the
        # stash hasn't been set yet so we'll be reading the live key.
        timeout_value = task.get("timeout")
        if not _is_positive_int(timeout_value):
            timeout_value = task.get(_TIMEOUT_STASH_KEY)
        if _is_positive_int(timeout_value):
            span.set_attribute("django_q2.timeout", timeout_value)

    def _inject_carrier(self, task: dict) -> None:
        try:
            carrier = task.setdefault(OTEL_CARRIER_KEY, {})
            inject(carrier)
        except Exception:
            _logger.exception("Failed to inject OTel carrier for task %s", task.get("id"))

    def _on_pre_execute(self, sender: Any, func: Any, task: dict, **_: Any) -> None:
        task_id = task.get("id")
        if task_id is None:
            _logger.debug("pre_execute received task without id; skipping")
            return

        # Stamp the start time before we touch tracing — the histogram measures
        # wall-clock spent in the worker, including OTel context-attach overhead.
        self._task_start_times[task_id] = default_timer()

        carrier = task.get(OTEL_CARRIER_KEY) or {}
        tracectx = extract(carrier) if carrier else None
        # Attach the extracted context first so baggage from the producer is in
        # scope while the task runs. The CONSUMER span below becomes a child of
        # the same tracectx via the explicit `context=` argument.
        token = context_api.attach(tracectx) if tracectx else None

        func_repr = describe_func(task.get("func") if task.get("func") is not None else func)
        span = self._tracer.start_span(
            f"run/{func_repr}",
            context=tracectx,
            kind=trace.SpanKind.CONSUMER,
        )
        # Resolve the destination: prefer the cluster pusher.py stamped on the task,
        # otherwise fall back to Q_CLUSTER's name (matches the producer side and
        # keeps sync-mode runs — where the broker pusher never fires — consistent
        # with async-mode runs).
        consumer_destination = task.get("cluster") or _read_configured_cluster_name()
        self._set_messaging_basics(span, _CONSUMER_OP, consumer_destination, func_repr)
        self._apply_task_attributes(span, task)
        # Conf.TIMEOUT fallback. The producer can't see worker config, so its
        # span only ever carries a timeout when the caller passed `timeout=`.
        # On the consumer we additionally fall back to Conf.TIMEOUT — that's
        # the budget the Sentinel actually enforces when neither the caller's
        # override (via the `_otel_timeout` stash) nor a live `task["timeout"]`
        # is present. Stamp only if positive: the default Conf.TIMEOUT is `None`
        # (no enforcement), and `None`/`0` on the span would mislead
        # "duration ≥ timeout" alerting queries.
        live_timeout = task.get("timeout") if _is_positive_int(task.get("timeout")) else None
        stashed_timeout = task.get(_TIMEOUT_STASH_KEY) if _is_positive_int(task.get(_TIMEOUT_STASH_KEY)) else None
        if live_timeout is None and stashed_timeout is None and span.is_recording():
            fallback_timeout = _read_configured_timeout()
            if fallback_timeout is not None:
                span.set_attribute("django_q2.timeout", fallback_timeout)
        if self._worker_name and span.is_recording():
            # Captured once by `post_spawn` in this worker process. Both keys are
            # set so dashboards keyed on either the django-q2-specific name or
            # the semconv `messaging.client.id` can filter by worker.
            span.set_attribute("django_q2.worker", self._worker_name)
            span.set_attribute(MESSAGING_CLIENT_ID, self._worker_name)

        activation = trace.use_span(span, end_on_exit=True)
        activation.__enter__()
        attach_task_context(task_id, span, activation, token)

    def _on_post_execute_in_worker(
        self,
        sender: Any,
        func: Any,
        task: dict,
        exc_info: Any = None,
        **_: Any,
    ) -> None:
        # `exc_info` is the juice fork's `sys.exc_info()` triple, forwarded from
        # `django_q/worker.py`'s except block (the fork sends `None` on success).
        # Upstream `django-q2 1.10.x` doesn't send the kwarg at all — the default
        # keeps the handler signature-compatible there. We prefer the live
        # exception when it's present (richer event shape: cause chains, notes,
        # subclass-specific repr) and fall back to parsing `task["result"]`
        # otherwise — that fallback is the only source of data on upstream and
        # in the rare juice case where the kwarg is malformed.
        task_id = task.get("id")
        if task_id is None:
            return

        ctx = detach_task_context(task_id)
        start_time = self._task_start_times.pop(task_id, None)
        if ctx is None:
            _logger.debug("post_execute_in_worker had no stored span for task %s", task_id)
            return

        span, activation, token = ctx
        try:
            success = task.get("success")
            if span.is_recording():
                # Mirror of Celery's `celery.state` — lets dashboards filter on the
                # terminal state without parsing the OTel status code. Deliberately
                # left absent in the sync-error branch (success is None), matching
                # the existing "no error event, no error status" behaviour there.
                if success is True:
                    span.set_attribute("django_q2.state", _STATE_SUCCESS)
                elif success is False:
                    span.set_attribute("django_q2.state", _STATE_ERROR)
                    _record_failure(span, task.get("result"), exc_info)
            # Overwrite the carrier with a traceparent that points at the CONSUMER
            # span we're about to close. Done unconditionally — on upstream
            # django-q2 nothing reads the carrier post-task and the extra dict
            # write is cheap; on the juice fork it's load-bearing for chain
            # continuity (the monitor's chain-progress signal will re-extract
            # this so the next link's PRODUCER span parents under this CONSUMER).
            self._inject_carrier(task)
        finally:
            activation.__exit__(None, None, None)
            if token is not None:
                context_api.detach(token)
            self._record_task_duration(task, func, start_time)

    def _record_task_duration(self, task: dict, func: Any, start_time: float | None) -> None:
        if start_time is None:
            # post_execute fired without a matching pre_execute — nothing to record.
            return
        duration = max(default_timer() - start_time, 0.0)
        func_repr = describe_func(task.get("func") if task.get("func") is not None else func)
        # Keep cardinality bounded: destination + func + status only. Task name and
        # task id are deliberately excluded — they would explode cardinality on any
        # non-trivial workload. Destination falls through the same resolution as
        # the consumer span so both telemetry channels agree.
        destination = task.get("cluster") or _read_configured_cluster_name() or _DEFAULT_DESTINATION
        attributes = {
            MESSAGING_DESTINATION_NAME: destination,
            "django_q2.func": func_repr,
            "status": _STATE_ERROR if task.get("success") is False else _STATE_SUCCESS,
        }
        self._task_duration_histogram.record(duration, attributes=attributes)

    def _on_pre_chain_progress(self, sender: Any, task: dict, **_: Any) -> None:
        # Juice-fork-only path. django-q2's monitor process fires this around
        # `async_chain(...)` after a link completes. The just-finished task's
        # carrier was re-injected by `_on_post_execute_in_worker` with the
        # CONSUMER span as current — so attaching it here parents the next
        # link's PRODUCER span under that CONSUMER span (matching the in-task
        # async_task cascade shape).
        carrier = task.get(OTEL_CARRIER_KEY) or {}
        if not carrier:
            return
        tracectx = extract(carrier)
        if tracectx is None:
            return
        token = context_api.attach(tracectx)
        task_id = task.get("id")
        if task_id is None:
            # Without an id we can't pair this attach with the matching
            # `post_chain_progress` — detach immediately so the context doesn't
            # leak into subsequent monitor work.
            context_api.detach(token)
            return
        self._chain_progress_tokens[task_id] = token

    def _on_post_chain_progress(self, sender: Any, task: dict, **_: Any) -> None:
        task_id = task.get("id")
        if task_id is None:
            return
        token = self._chain_progress_tokens.pop(task_id, None)
        if token is not None:
            context_api.detach(token)

    def _on_post_spawn(self, sender: Any, proc_name: str, **_: Any) -> None:
        # post_spawn fires inside each forked worker exactly once, before the
        # first task runs. Capture the name so every later CONSUMER span knows
        # which worker process produced it.
        self._worker_name = proc_name
        _logger.debug("django-q2 worker process spawned: %s", proc_name)


def _connect_ahead_of_other_receivers(signal: Any, receiver: Any) -> None:
    """
    Connect `receiver` to `signal` and put it ahead of the receivers already connected.

    Django calls receivers in the order of `Signal.receivers` and has no public
    way to pick a position, hence the reach into that list. Should its layout
    change, the receiver stays where `connect` put it — the order every other
    receiver gets.
    """
    signal.connect(receiver, weak=False)
    try:
        with signal.lock:
            receivers = signal.receivers
            for position, entry in enumerate(receivers):
                # `(lookup_key, receiver, ...)`: the tail of the tuple differs
                # between Django versions, the receiver's place doesn't.
                if entry[1] == receiver:
                    receivers.insert(0, receivers.pop(position))
                    break
            signal.sender_receivers_cache.clear()
    except Exception:
        _logger.debug("Could not move the receiver ahead of the others; it keeps its connection order", exc_info=True)


def _guarded_call() -> _GuardedCall | None:
    """Return the guarded call the two receivers report to: the innermost one of this context, while it lasts."""
    call = _GUARDED_CALL.get()
    if call is None or call.over:
        return None
    return call


def _task_id_of(task: Any) -> Any:
    """Return `task["id"]` for a log line, tolerating a task that isn't a dict."""
    try:
        return task.get("id")
    except Exception:
        return None


def _index_of_open_publish(open_publishes: tuple[_OpenPublish, ...], task: Any) -> int | None:
    """
    Return the position of the publish that `pre_enqueue` opened for `task`, or None.

    `post_enqueue` hands over the very dict `pre_enqueue` received, so the two
    are paired by that object and by nothing in it. Searched from the innermost
    entry outwards.
    """
    if task is None:
        # Entries that left the stack hold None; one can still sit in a stack
        # that a copy of the context took along.
        return None
    for index in range(len(open_publishes) - 1, -1, -1):
        if open_publishes[index].task is task:
            return index
    return None


def _release_publish(open_publishes: tuple[_OpenPublish, ...], index: int) -> None:
    """
    Put back the context that was current before the publish at `index`; drop it, and all above it, from the stack.

    Leaves the context as leaving `trace.use_span` does on the wrapper path:
    both signals come from the same `async_task` call, so whatever was attached
    since `pre_enqueue` and is still there was left behind, and goes with it.

    Safe to run again for a publish whose release was interrupted halfway: the
    token is only used while there is something to undo, and it is used before
    the entry leaves the stack, so a second pass still finds the entry.
    """
    publish = open_publishes[index]
    if context_api.get_current() is not publish.previous_context:
        context_api.detach(publish.token)
    _OPEN_PUBLISHES.set(open_publishes[:index])
    for dropped in open_publishes[index:]:
        dropped.task = None


def _end_span(span: Any, exc: BaseException | None) -> None:
    """
    End `span` the way `trace.use_span(span, end_on_exit=True)` does on the wrapper path.

    `Exception` only, as `use_span`: a bare `BaseException` (`GeneratorExit`,
    an interrupt) isn't an error of the publish.
    """
    try:
        if isinstance(exc, Exception) and span.is_recording():
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, description=f"{type(exc).__name__}: {exc}"))
    finally:
        span.end()


def _is_positive_int(value: Any) -> bool:
    # bool is a subclass of int in Python — defensively exclude it so a stray
    # `timeout=True` doesn't land as a 1-second budget.
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _stash_timeout(task: dict) -> None:
    """
    Copy a positive `task["timeout"]` into the private `_otel_timeout` slot.

    django-q2's worker pops `task["timeout"]` before firing `pre_execute` (it
    uses the value as the Sentinel's per-task kill budget), so without this
    copy the consumer signal handler would never see the caller's override.
    The stash key survives the pickle/unpickle round-trip through the broker.
    """
    timeout_value = task.get("timeout")
    if _is_positive_int(timeout_value):
        task[_TIMEOUT_STASH_KEY] = timeout_value


def _read_configured_cluster_name() -> str | None:
    """Return Q_CLUSTER's configured name if django-q2 is loadable, else None."""
    try:
        # Imported lazily — Django settings may not be fully bootstrapped yet when
        # the BaseInstrumentor runs, and tests sometimes drive signals directly
        # without a populated Q_CLUSTER (we don't want a fragile import to surface
        # as an instrumentation failure on those paths).
        from django_q.conf import Conf
    except Exception:
        return None
    name = getattr(Conf, "CLUSTER_NAME", None)
    return name if name else None


def _read_configured_timeout() -> int | None:
    """Return Q_CLUSTER's configured timeout (positive int seconds) if available."""
    try:
        from django_q.conf import Conf
    except Exception:
        return None
    value = getattr(Conf, "TIMEOUT", None)
    return value if _is_positive_int(value) else None


def _resolve_broker_type() -> str | None:
    """
    Mirror django_q.brokers.get_broker's precedence to produce a stable short label.

    Order (per django-q2 master, django_q/brokers/__init__.py): BROKER_CLASS →
    IRON_MQ → SQS → ORM → MONGO → redis (the default fallback). Returns the
    dotted path verbatim when a custom BROKER_CLASS is set so users can identify
    their backend exactly.
    """
    try:
        from django_q.conf import Conf
    except Exception:
        return None
    if getattr(Conf, "BROKER_CLASS", None):
        return Conf.BROKER_CLASS
    if getattr(Conf, "IRON_MQ", None):
        return "iron_mq"
    if isinstance(getattr(Conf, "SQS", None), dict):
        return "sqs"
    if getattr(Conf, "ORM", None):
        return "orm"
    if getattr(Conf, "MONGO", None):
        return "mongo"
    return "redis"


def _record_failure(span, result: Any, exc_info: Any = None) -> None:
    # Two paths, picked by which information the producer of the signal had:
    #
    # 1. Juice-fork path — `django_q/worker.py` captures `sys.exc_info()` inside
    #    the except block and forwards it as a signal kwarg. The live exception
    #    is reachable, so we call `span.record_exception(exc)` per cause link:
    #    one `exception` event per link in the `__cause__` / `__context__`
    #    chain, each surfacing Python 3.11+ `add_note()` notes and any
    #    subclass-specific repr the SDK can resolve — none of which we can
    #    recover from a string. `record_exception` does NOT set status on its
    #    own, so we still set `ERROR` ourselves. Description = `str(exc)` on
    #    the outermost exception so chained exceptions surface the top-level
    #    message (not the innermost cause's).
    #
    # 2. Upstream / fallback path — `django-q2 1.10.x` doesn't pass exc_info
    #    and only hands us a string (`f"{e} : {traceback.format_exc()}"` from
    #    worker.py). We regex-parse that into type / message / stacktrace and
    #    emit one OTel `exception` event manually. Also the path the juice
    #    code lands on if `exc_info` is malformed (defensive isinstance check
    #    in `_live_exception_from`).
    exc = _live_exception_from(exc_info)
    if exc is not None:
        _record_exception_chain(span, exc)
        span.set_status(Status(StatusCode.ERROR, description=str(exc) or None))
        return
    message, exception_type, stacktrace = parse_worker_result(result)
    span.set_status(Status(StatusCode.ERROR, description=message))
    event_attrs: dict[str, str] = {}
    if exception_type:
        event_attrs[EXCEPTION_TYPE] = exception_type
    if message:
        event_attrs[EXCEPTION_MESSAGE] = message
    if stacktrace:
        event_attrs[EXCEPTION_STACKTRACE] = stacktrace
    if event_attrs:
        span.add_event("exception", attributes=event_attrs)


def _record_exception_chain(span, exc: BaseException) -> None:
    """
    Emit one OTel `exception` event per link in `exc`'s cause/context chain.

    OpenTelemetry Python's `Span.record_exception()` only emits a single event;
    the chain context shows up as text inside `exception.stacktrace`, not as
    separate structured events. For dashboards that filter on
    `exception.type=X` to surface chained causes, that single event loses the
    inner exception's type — Jaeger / Tempo can't show "RuntimeError caused
    by ValueError" without parsing the stacktrace string.

    We walk the chain ourselves (matching Python's own `__cause__` /
    `__context__` precedence — `raise X from Y` sets `__cause__` and suppresses
    `__context__`, otherwise we follow `__context__`) and emit one event per
    link so each cause stays addressable. The `seen` set guards the (rare)
    case of a self-referential chain.
    """
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        span.record_exception(current)
        next_link = current.__cause__
        if next_link is None and not getattr(current, "__suppress_context__", False):
            next_link = current.__context__
        current = next_link


def _live_exception_from(exc_info: Any) -> BaseException | None:
    """
    Return the live exception out of a sys.exc_info()-style triple, or None.

    Guards against the upstream case (no kwarg ⇒ None) and the defensive case
    where a third party forwards a malformed triple (e.g. a stringified type in
    the value slot). Either of those falls back to the string-parsing path.
    """
    if not exc_info:
        return None
    try:
        exc = exc_info[1]
    except (TypeError, IndexError):
        return None
    return exc if isinstance(exc, BaseException) else None


__all__ = ["DjangoQ2Instrumentor", "utils"]

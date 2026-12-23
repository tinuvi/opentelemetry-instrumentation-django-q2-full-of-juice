"""
The publish timed between `pre_enqueue` and `post_enqueue`.

Every class here asks for a provider that sends `post_enqueue` — the real pair
when the suite runs against `django-q2-full-of-juice`, an emulation of its
contract when it runs against upstream `django-q2` (see `tests/provider.py`) —
except the last one, which pins what stays in place without the signal.
"""

from __future__ import annotations

import collections
import contextlib
import contextvars
import gc
import linecache
import logging
import sys
import threading
import time
import weakref
from typing import NamedTuple
from unittest import mock

import django_q.signals
import django_q.tasks
from django.dispatch import Signal
from django.test import TestCase
from django_q.signals import pre_enqueue
from django_q.signing import SignedPackage
from opentelemetry import context as context_api
from opentelemetry import trace
from opentelemetry.sdk.trace import SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF
from opentelemetry.test.test_base import TestBase
from opentelemetry.trace.status import StatusCode

from opentelemetry_instrumentation_django_q2 import DjangoQ2Instrumentor
from opentelemetry_instrumentation_django_q2 import instrumentor as instrumentor_module
from opentelemetry_instrumentation_django_q2.instrumentor import (
    _OPEN_PUBLISHES,
    _PUBLISH_DURATION_METRIC,
    _TASK_DURATION_METRIC,
    _TIMEOUT_STASH_KEY,
    _connect_ahead_of_other_receivers,
)
from opentelemetry_instrumentation_django_q2.utils import OTEL_CARRIER_KEY
from tests.provider import (
    PROVIDER_SENDS_CHAIN_PROGRESS,
    ProviderWithoutPostEnqueue,
    ProviderWithPostEnqueue,
    send_post_enqueue,
)

SCOPE = "opentelemetry_instrumentation_django_q2.instrumentor"
LOGGER = "opentelemetry_instrumentation_django_q2"
SLOW_SECONDS = 0.05
# How far a histogram point may exceed the span of the same publish. The two
# read different clocks, and on the wrapper path the point is taken a moment
# after the span has ended.
TIMING_SLACK = 0.25


class _Interrupt(BaseException):
    """Stands in for what isn't an `Exception`: a `gevent.Timeout`, a `KeyboardInterrupt`."""


def _start_from_an_empty_context(test: TestCase) -> None:
    """Give the test an empty context and no open publish, and put both back afterwards whatever it leaves."""
    context_token = context_api.attach(context_api.Context())
    test.addCleanup(context_api.detach, context_token)
    publishes_token = _OPEN_PUBLISHES.set(())
    test.addCleanup(_OPEN_PUBLISHES.reset, publishes_token)


def _task(task_id: str, **extra) -> dict:
    return {"id": task_id, "name": task_id, "func": "tests.fixtures.noop", "args": (), "kwargs": {}, **extra}


def _seconds(span) -> float:
    return (span.end_time - span.start_time) / 1e9


def _slow_dumps(seconds: float = SLOW_SECONDS):
    """Patch signing to take `seconds` — it runs inside `async_task`, after `pre_enqueue`."""
    real_dumps = SignedPackage.dumps

    def dumps(obj):
        time.sleep(seconds)
        return real_dumps(obj)

    return mock.patch.object(SignedPackage, "dumps", staticmethod(dumps))


def _failing_dumps(exc: BaseException):
    def dumps(_obj):
        raise exc

    return mock.patch.object(SignedPackage, "dumps", staticmethod(dumps))


class _PairedPublishTestCase(ProviderWithPostEnqueue, TestBase, TestCase):
    """Instruments against a provider that sends `post_enqueue`, with helpers to read what came out."""

    def setUp(self):
        super().setUp()
        _start_from_an_empty_context(self)
        # What a module holds after `from django_q.tasks import async_task` ran
        # before `instrument()`: the provider's own function, not the wrapper.
        self.async_task_imported_before_instrument = django_q.tasks.async_task
        self.connect_before_instrument()
        self.instrumentor = DjangoQ2Instrumentor()
        self.instrumentor.instrument(tracer_provider=self.tracer_provider, meter_provider=self.meter_provider)
        self._tracer = self.tracer_provider.get_tracer(__name__)

    def tearDown(self):
        self.instrumentor.uninstrument()
        super().tearDown()

    def connect_before_instrument(self):
        """Connect the receivers that have to run ahead of the instrumentor's (a hook; nothing by default)."""

    def connect(self, signal, receiver):
        signal.connect(receiver, weak=False)
        self.addCleanup(signal.disconnect, receiver)

    def producer_spans(self):
        return [s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.PRODUCER]

    def only_producer_span(self):
        spans = self.producer_spans()
        self.assertEqual(len(spans), 1, f"expected 1 PRODUCER span, got {[s.name for s in spans]}")
        return spans[0]

    def publish_points(self):
        metrics = [m for m in self.get_sorted_metrics(SCOPE) if m.name == _PUBLISH_DURATION_METRIC]
        return [point for metric in metrics for point in metric.data.data_points]

    def publish_count(self, **attributes):
        return sum(
            point.count
            for point in self.publish_points()
            if all(point.attributes.get(key) == value for key, value in attributes.items())
        )

    def assert_nothing_left_open(self, current_span=trace.INVALID_SPAN):
        """No publish waiting for a `post_enqueue`, and the context back where the caller had it."""
        self.assertEqual(_OPEN_PUBLISHES.get(), ())
        self.assertIs(trace.get_current_span(), current_span)


class PublishBetweenSignalsTests(_PairedPublishTestCase):
    """One PRODUCER span and one histogram point per enqueue, both covering the real publish."""

    def test_instrument_detects_the_signal(self):
        self.assertTrue(self.instrumentor._enqueue_signals_connected)

    def test_reference_taken_before_instrument_gets_a_real_duration(self):
        # The case the wrapper can't reach. Without `post_enqueue` this call gets
        # a span of ~0 duration and no histogram point (pinned at the bottom of
        # this module).
        self.assertFalse(hasattr(self.async_task_imported_before_instrument, "__wrapped__"))

        with _slow_dumps():
            self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2, sync=True)

        producer = self.only_producer_span()
        self.assertEqual(producer.name, "async_task/tests.fixtures.add")
        self.assertGreaterEqual(_seconds(producer), SLOW_SECONDS)
        points = self.publish_points()
        self.assertEqual(sum(point.count for point in points), 1)
        self.assertGreaterEqual(points[0].sum, SLOW_SECONDS)
        # The histogram times what the span covers, not more.
        self.assertLessEqual(points[0].sum, _seconds(producer) + TIMING_SLACK)
        self.assert_nothing_left_open()

    def test_reference_taken_after_instrument_gets_one_span_and_one_point(self):
        # Goes through the wrapper, which is still installed. The pair owns the
        # span: the wrapper must not open a second one.
        self.assertTrue(hasattr(django_q.tasks.async_task, "__wrapped__"))

        with _slow_dumps():
            django_q.tasks.async_task("tests.fixtures.add", 1, 2, sync=True)

        producer = self.only_producer_span()
        self.assertGreaterEqual(_seconds(producer), SLOW_SECONDS)
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)
        self.assert_nothing_left_open()

    def test_both_references_yield_the_same_span_and_metric_shape(self):
        self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2, sync=True, group="g", timeout=30)
        django_q.tasks.async_task("tests.fixtures.add", 1, 2, sync=True, group="g", timeout=30)

        before, after = self.producer_spans()
        volatile = {"messaging.message.id", "django_q2.task.name"}
        self.assertEqual(
            {key: value for key, value in before.attributes.items() if key not in volatile},
            {key: value for key, value in after.attributes.items() if key not in volatile},
        )
        self.assertEqual(before.name, after.name)
        self.assertEqual(self.publish_count(status="success"), 2)
        self.assertEqual(len(self.publish_points()), 1, "both calls must land on the same series")

    def test_span_is_the_current_context_until_post_enqueue(self):
        # What makes the broker's INSERT a child of the PRODUCER span.
        from django_q.brokers.orm import ORM

        def enqueue(_broker, _pack):
            with self._tracer.start_as_current_span("INSERT django_q_ormq"):
                return 1

        with self._tracer.start_as_current_span("request") as request:
            with mock.patch.object(ORM, "enqueue", enqueue):
                self.async_task_imported_before_instrument("tests.fixtures.noop", sync=False)
            self.assert_nothing_left_open(current_span=request)

        producer = self.only_producer_span()
        insert = next(s for s in self.memory_exporter.get_finished_spans() if s.name == "INSERT django_q_ormq")
        self.assertEqual(insert.parent.span_id, producer.context.span_id)
        self.assertEqual(producer.parent.span_id, request.get_span_context().span_id)
        self.assertGreaterEqual(producer.end_time, insert.end_time)

    def test_sync_mode_covers_the_inline_run(self):
        # Same interval the wrapper measures in sync mode: the task runs inline,
        # between the two signals.
        self.async_task_imported_before_instrument("tests.fixtures.sleepy", SLOW_SECONDS, sync=True)

        producer = self.only_producer_span()
        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertGreaterEqual(_seconds(producer), SLOW_SECONDS)
        self.assertEqual(consumer.parent.span_id, producer.context.span_id)
        self.assertLessEqual(producer.start_time, consumer.start_time)
        self.assertGreaterEqual(producer.end_time, consumer.end_time)

    def test_carrier_points_at_the_producer_span(self):
        seen: dict = {}
        self.connect(django_q.signals.post_enqueue, lambda sender, task, **_: seen.update(task))

        self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)

        producer = self.only_producer_span()
        traceparent = seen[OTEL_CARRIER_KEY]["traceparent"]
        self.assertIn(format(producer.context.trace_id, "032x"), traceparent)
        self.assertIn(format(producer.context.span_id, "016x"), traceparent)

    def test_destination_resolves_to_the_configured_cluster(self):
        # Span and histogram agree with what the consumer side reports, for a
        # reference taken before `instrument()` too (its fallback span used to
        # say "default").
        self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)

        self.assertEqual(self.only_producer_span().attributes["messaging.destination.name"], "test-cluster")
        self.assertEqual(self.publish_count(**{"messaging.destination.name": "test-cluster"}), 1)

    def test_destination_follows_the_cluster_of_the_call(self):
        self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True, cluster="custom-q")

        self.assertEqual(self.only_producer_span().attributes["messaging.destination.name"], "custom-q")
        self.assertEqual(self.publish_count(**{"messaging.destination.name": "custom-q"}), 1)

    def test_task_dict_gains_only_the_carrier_and_the_timeout_stash(self):
        # Per-call state stays out of the task dict: it is what gets signed and
        # shipped, and what other receivers see.
        before: list[set] = []
        after: list[set] = []
        self.connect(django_q.signals.post_enqueue, lambda sender, task, **_: after.append(set(task)))

        def keys_before_the_instrumentor(sender, task, **_):
            before.append(set(task))

        # Disconnect + reconnect ours so this receiver runs first.
        self.instrumentor.uninstrument()
        self.connect(pre_enqueue, keys_before_the_instrumentor)
        self.instrumentor.instrument(tracer_provider=self.tracer_provider, meter_provider=self.meter_provider)

        django_q.tasks.async_task("tests.fixtures.noop", sync=True)
        django_q.tasks.async_task("tests.fixtures.noop", sync=True, timeout=120)

        self.assertEqual(after[0] - before[0], {OTEL_CARRIER_KEY})
        self.assertEqual(after[1] - before[1], {OTEL_CARRIER_KEY, _TIMEOUT_STASH_KEY})


class QuietOnNormalEnqueuesTests(_PairedPublishTestCase):
    """The wrapper's safety net stays out of the way: nothing is abandoned, nothing is logged."""

    def test_no_warning_for_plain_nested_chained_inline_or_failing_enqueues(self):
        chain = [("tests.fixtures.add", (1, 2)), ("tests.fixtures.noop", ("second",))]

        with self.assertNoLogs(LOGGER, level="WARNING"), self._tracer.start_as_current_span("request") as request:
            for async_task in (self.async_task_imported_before_instrument, django_q.tasks.async_task):
                async_task("tests.fixtures.noop")
                async_task("tests.fixtures.noop", sync=True)
                async_task("tests.fixtures.enqueue_noop", "hello", sync=True)
                with self.assertRaises(RuntimeError):
                    async_task("tests.fixtures.boom", sync=True)
                with self.assertRaises(RuntimeError):
                    async_task("tests.fixtures.enqueue_boom", sync=True)
            django_q.tasks.async_chain(chain, sync=True)
            django_q.tasks.async_iter("tests.fixtures.add", [(1, 2), (3, 4)], sync=True)
            self.assert_nothing_left_open(current_span=request)

        # One span per enqueue: 2 x (1 + 1 + 2 + 1 + 2) + 2 chain links + 2 iter items.
        self.assertEqual(len(self.producer_spans()), 18)
        self.assertEqual(sum(point.count for point in self.publish_points()), 18)


class FailedPublishTests(_PairedPublishTestCase):
    """A publish that fails ends the span as an error and is counted as one, as on the wrapper path."""

    def test_exception_marks_span_and_histogram_and_still_reaches_the_caller(self):
        failure = RuntimeError("signing broke")

        with self._tracer.start_as_current_span("request") as request:
            with _failing_dumps(failure), self.assertRaises(RuntimeError) as raised:
                self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2)
            self.assert_nothing_left_open(current_span=request)

        self.assertIs(raised.exception, failure)
        producer = self.only_producer_span()
        self.assertEqual(producer.status.status_code, StatusCode.ERROR)
        self.assertEqual(producer.status.description, "RuntimeError: signing broke")
        events = [event for event in producer.events if event.name == "exception"]
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].attributes["exception.type"], "RuntimeError")
        self.assertEqual(events[0].attributes["exception.message"], "signing broke")
        self.assertIn("signing broke", events[0].attributes["exception.stacktrace"])
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.add"}), 1)
        self.assertEqual(self.publish_count(status="success"), 0)

    def test_base_exception_counts_as_error_without_an_error_span(self):
        # `trace.use_span` — what ends the span on the wrapper path — records
        # `Exception` only; the wrapper's histogram counts any `BaseException`.
        with _failing_dumps(_Interrupt()), self.assertRaises(_Interrupt):
            self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2)

        producer = self.only_producer_span()
        self.assertEqual(producer.status.status_code, StatusCode.UNSET)
        self.assertEqual([event.name for event in producer.events], [])
        self.assertEqual(self.publish_count(status="error"), 1)
        self.assert_nothing_left_open()

    def test_inline_task_failure_in_sync_mode_fails_the_publish(self):
        # django-q2 re-raises a task's exception in sync mode, out of `async_task`.
        with self.assertRaises(RuntimeError):
            self.async_task_imported_before_instrument("tests.fixtures.boom", sync=True)

        self.assertEqual(self.only_producer_span().status.status_code, StatusCode.ERROR)
        self.assertEqual(self.publish_count(status="error"), 1)
        self.assert_nothing_left_open()

    def test_exc_info_without_an_exception_is_a_success(self):
        # `sys.exc_info()` outside an `except` block: three `None`s, not `None`.
        task = _task("no-exception")
        pre_enqueue.send(sender="django_q", task=task)
        send_post_enqueue(task, exc_info=(None, None, None))

        self.assertEqual(self.only_producer_span().status.status_code, StatusCode.UNSET)
        self.assertEqual(self.publish_count(status="success"), 1)
        self.assert_nothing_left_open()


class MalformedExcInfoTests(_PairedPublishTestCase):
    """`exc_info` that isn't the triple the contract promises is read as "no exception", never raised over."""

    def test_value_that_cannot_be_indexed_or_is_too_short(self):
        for position, malformed in enumerate((object(), ("only-one",), (RuntimeError, "not an exception", None))):
            with self.subTest(malformed=malformed):
                task = _task(f"malformed-{position}")
                pre_enqueue.send(sender="django_q", task=task)

                responses = send_post_enqueue(task, exc_info=malformed)

                for _receiver, response in responses:
                    self.assertNotIsInstance(response, Exception)
                self.assert_nothing_left_open()

        self.assertEqual([span.status.status_code for span in self.producer_spans()], [StatusCode.UNSET] * 3)
        self.assertEqual(self.publish_count(status="success"), 3)


class NestedPublishTests(_PairedPublishTestCase):
    """Publishes nest: a task run inline enqueues another, and chain progression enqueues the next link."""

    def test_task_run_inline_that_enqueues_another(self):
        with self._tracer.start_as_current_span("request") as request:
            self.async_task_imported_before_instrument("tests.fixtures.enqueue_noop", "hello", sync=True)
            self.assert_nothing_left_open(current_span=request)

        spans = {(s.name, s.kind): s for s in self.memory_exporter.get_finished_spans()}
        outer = spans[("async_task/tests.fixtures.enqueue_noop", trace.SpanKind.PRODUCER)]
        outer_run = spans[("run/tests.fixtures.enqueue_noop", trace.SpanKind.CONSUMER)]
        inner = spans[("async_task/tests.fixtures.noop", trace.SpanKind.PRODUCER)]
        inner_run = spans[("run/tests.fixtures.noop", trace.SpanKind.CONSUMER)]

        # request -> PRODUCER(outer) -> CONSUMER(outer) -> PRODUCER(inner) -> CONSUMER(inner)
        self.assertEqual(outer.parent.span_id, request.get_span_context().span_id)
        self.assertEqual(outer_run.parent.span_id, outer.context.span_id)
        self.assertEqual(inner.parent.span_id, outer_run.context.span_id)
        self.assertEqual(inner_run.parent.span_id, inner.context.span_id)
        # Each `post_enqueue` closed its own span: the inner one inside the outer one.
        self.assertLessEqual(outer.start_time, inner.start_time)
        self.assertGreaterEqual(outer.end_time, inner.end_time)
        self.assertEqual(len(self.producer_spans()), 2)
        self.assertEqual(self.publish_count(**{"django_q2.func": "tests.fixtures.enqueue_noop"}), 1)
        self.assertEqual(self.publish_count(**{"django_q2.func": "tests.fixtures.noop"}), 1)

    def test_failure_of_the_inner_publish_closes_both(self):
        with self.assertRaises(RuntimeError):
            self.async_task_imported_before_instrument("tests.fixtures.enqueue_boom", sync=True)

        producers = self.producer_spans()
        self.assertEqual(len(producers), 2)
        for producer in producers:
            self.assertEqual(producer.status.status_code, StatusCode.ERROR)
        self.assertEqual(self.publish_count(status="error"), 2)
        self.assert_nothing_left_open()

    def test_chain_run_inline_pairs_every_link(self):
        # django-q2's monitor enqueues the next link while the first link's
        # publish is still open (sync mode), so the second pair nests in the first.
        chain = [("tests.fixtures.add", (1, 2)), ("tests.fixtures.noop", ("second",))]

        django_q.tasks.async_chain(chain, sync=True)

        spans = {(s.name, s.kind): s for s in self.memory_exporter.get_finished_spans()}
        first = spans[("async_task/tests.fixtures.add", trace.SpanKind.PRODUCER)]
        first_run = spans[("run/tests.fixtures.add", trace.SpanKind.CONSUMER)]
        second = spans[("async_task/tests.fixtures.noop", trace.SpanKind.PRODUCER)]
        self.assertEqual(len(self.producer_spans()), 2)
        self.assertEqual(sum(point.count for point in self.publish_points()), 2)
        self.assertLessEqual(first.start_time, second.start_time)
        self.assertGreaterEqual(first.end_time, second.end_time)
        self.assertEqual(second.context.trace_id, first.context.trace_id)
        if PROVIDER_SENDS_CHAIN_PROGRESS:
            # The fork restores the finished link's context around the enqueue.
            self.assertEqual(second.parent.span_id, first_run.context.span_id)
        self.assert_nothing_left_open()


class ChainProgressPairTests(_PairedPublishTestCase):
    """`pre_chain_progress`, `pre_enqueue`, `post_enqueue`, `post_chain_progress` — the monitor's order."""

    def setUp(self):
        self._own_chain_signals = not PROVIDER_SENDS_CHAIN_PROGRESS
        if self._own_chain_signals:
            django_q.signals.pre_chain_progress = Signal()
            django_q.signals.post_chain_progress = Signal()
        super().setUp()

    def tearDown(self):
        super().tearDown()
        if self._own_chain_signals:
            del django_q.signals.pre_chain_progress
            del django_q.signals.post_chain_progress

    def test_next_link_parents_under_the_finished_link_and_everything_unwinds(self):
        trace_id = 0xDEADBEEFCAFEBABE0011223344556677
        span_id = 0xAABBCCDDEEFF0011
        finished = _task(
            "finished-link",
            **{OTEL_CARRIER_KEY: {"traceparent": f"00-{trace_id:032x}-{span_id:016x}-01"}},
        )

        django_q.signals.pre_chain_progress.send(sender="django_q", task=finished)
        try:
            self.async_task_imported_before_instrument("tests.fixtures.noop", "next", sync=True)
        finally:
            django_q.signals.post_chain_progress.send(sender="django_q", task=finished)

        producer = self.only_producer_span()
        self.assertEqual(producer.context.trace_id, trace_id)
        self.assertEqual(producer.parent.span_id, span_id)
        self.assertEqual(self.instrumentor._chain_progress_tokens, {})
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)
        self.assert_nothing_left_open()


class EarlierReceiverRaisesTests(_PairedPublishTestCase):
    """django-q2 sends `post_enqueue` even when a `pre_enqueue` receiver ahead of ours raised."""

    def connect_before_instrument(self):
        def refuse(sender, task, **_):
            raise ValueError("refused before the instrumentor saw the task")

        self.connect(pre_enqueue, refuse)

    def test_post_enqueue_without_our_pre_enqueue_is_ignored(self):
        with self._tracer.start_as_current_span("request") as request:
            # Our receiver doesn't trip over it either: `send_robust` would log that.
            with self.assertNoLogs("django.dispatch", level="ERROR"), self.assertRaises(ValueError):
                self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)
            self.assert_nothing_left_open(current_span=request)

        # Nothing was opened, so nothing is reported: what this caller always got.
        self.assertEqual(self.producer_spans(), [])
        self.assertEqual(self.publish_points(), [])

    def test_wrapper_reports_the_call_our_handler_never_saw(self):
        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(ValueError):
                django_q.tasks.async_task("tests.fixtures.noop", sync=True)
            self.assert_nothing_left_open(current_span=request)

        producer = self.only_producer_span()
        self.assertEqual(producer.status.status_code, StatusCode.ERROR)
        self.assertEqual(producer.parent.span_id, request.get_span_context().span_id)
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.noop"}), 1)


class EarlierReceiverRaisesOnNestedEnqueueTests(_PairedPublishTestCase):
    """A receiver ahead of ours refuses the nested enqueue only: its `post_enqueue` reaches us with no `pre_enqueue`."""

    def connect_before_instrument(self):
        def refuse_the_nested_one(sender, task, **_):
            if task["func"] == "tests.fixtures.noop":
                raise ValueError("refused before the instrumentor saw the task")

        self.connect(pre_enqueue, refuse_the_nested_one)

    def test_unpaired_inner_post_enqueue_leaves_the_outer_publish_alone(self):
        # Popping by position would close the outer publish on the inner
        # `post_enqueue` and find nothing left for the outer one.
        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(ValueError):
                self.async_task_imported_before_instrument("tests.fixtures.enqueue_noop", "hello", sync=True)
            self.assert_nothing_left_open(current_span=request)

        spans = {s.name: s for s in self.producer_spans()}
        outer = spans["async_task/tests.fixtures.enqueue_noop"]
        self.assertEqual(outer.status.status_code, StatusCode.ERROR)
        self.assertEqual(outer.parent.span_id, request.get_span_context().span_id)
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.enqueue_noop"}), 1)
        # The inner call went through the wrapper, which reports it; it ran
        # inside the outer publish, under the task that made it.
        inner = spans["async_task/tests.fixtures.noop"]
        outer_run = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(inner.parent.span_id, outer_run.context.span_id)
        self.assertGreaterEqual(outer.end_time, inner.end_time)
        self.assertEqual(len(spans), 2)


class EarlierReceiverEnqueuesThenRaisesTests(_PairedPublishTestCase):
    """A receiver ahead of ours enqueues another task, then refuses the one it was called for."""

    def connect_before_instrument(self):
        self.nested_call = None
        self.let_the_nested_failure_out = False
        self.outer_func = "tests.fixtures.add"
        self.refuse_the_outer_call = True

        def enqueue_then_refuse(sender, task, **_):
            if task["func"] != self.outer_func:
                return
            try:
                self.nested_call()
            except RuntimeError:
                if self.let_the_nested_failure_out:
                    raise
            if self.refuse_the_outer_call:
                raise ValueError("refused")

        self.connect(pre_enqueue, enqueue_then_refuse)

    def _enqueue_through_the_wrapper(self, expected_failure):
        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(expected_failure):
                django_q.tasks.async_task("tests.fixtures.add", 1, 2)
            self.assert_nothing_left_open(current_span=request)
        return request, {span.name: span for span in self.producer_spans()}

    def _assert_the_refused_call_was_reported(self, request, spans, description):
        outer = spans["async_task/tests.fixtures.add"]
        self.assertEqual(outer.status.status_code, StatusCode.ERROR)
        self.assertEqual(outer.status.description, description)
        self.assertEqual(outer.parent.span_id, request.get_span_context().span_id)
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.add"}), 1)
        self.assertEqual(len(spans), 2)
        self.assertEqual(sum(point.count for point in self.publish_points()), 2)

    def test_nested_enqueue_through_the_wrapper(self):
        self.nested_call = lambda: django_q.tasks.async_task("tests.fixtures.noop", sync=True)

        request, spans = self._enqueue_through_the_wrapper(ValueError)

        # The publish the nested call opened says nothing about the outer one.
        self._assert_the_refused_call_was_reported(request, spans, "ValueError: refused")
        self.assertEqual(spans["async_task/tests.fixtures.noop"].status.status_code, StatusCode.UNSET)
        self.assertEqual(self.publish_count(status="success", **{"django_q2.func": "tests.fixtures.noop"}), 1)

    def test_nested_enqueue_through_a_reference_that_bypasses_the_wrapper(self):
        self.nested_call = lambda: self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)

        request, spans = self._enqueue_through_the_wrapper(ValueError)

        self._assert_the_refused_call_was_reported(request, spans, "ValueError: refused")
        self.assertEqual(self.publish_count(status="success", **{"django_q2.func": "tests.fixtures.noop"}), 1)

    def test_nested_failure_that_leaves_the_outer_call_too(self):
        # One exception, two calls: the nested one, which has its publish, and
        # the outer one, which our receiver never saw.
        self.nested_call = lambda: self.async_task_imported_before_instrument("tests.fixtures.boom", sync=True)
        self.let_the_nested_failure_out = True

        request, spans = self._enqueue_through_the_wrapper(RuntimeError)

        self._assert_the_refused_call_was_reported(
            request, spans, spans["async_task/tests.fixtures.boom"].status.description
        )
        self.assertEqual(spans["async_task/tests.fixtures.boom"].status.status_code, StatusCode.ERROR)
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.boom"}), 1)

    def test_nested_enqueue_through_the_wrapper_before_a_publish_that_fails_later(self):
        # The receiver lets the outer call go on this time. Its publish is
        # opened after the nested call, wrapper and all, has come and gone.
        self.nested_call = lambda: django_q.tasks.async_task("tests.fixtures.noop", sync=True)
        self.outer_func = "tests.fixtures.boom"
        self.refuse_the_outer_call = False

        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(RuntimeError):
                django_q.tasks.async_task("tests.fixtures.boom", sync=True)
            self.assert_nothing_left_open(current_span=request)

        # One span each, and the failed one isn't reported a second time.
        self.assertEqual(
            sorted(span.name for span in self.producer_spans()),
            ["async_task/tests.fixtures.boom", "async_task/tests.fixtures.noop"],
        )
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.boom"}), 1)
        self.assertEqual(sum(point.count for point in self.publish_points()), 2)

    def test_caller_that_bypasses_the_wrapper_gets_the_nested_publish_only(self):
        self.nested_call = lambda: self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)

        with self.assertRaises(ValueError):
            self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2)

        # Nobody reports the refused call for this caller: as it always was.
        self.assertEqual([span.name for span in self.producer_spans()], ["async_task/tests.fixtures.noop"])
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)
        self.assert_nothing_left_open()


class UnopenedNestedFailureTests(_PairedPublishTestCase):
    """The failure of a nested call our receiver never saw leaves through a call that has its publish."""

    def connect_before_instrument(self):
        def refuse_noop(sender, task, **_):
            if task["func"] == "tests.fixtures.noop":
                raise ValueError("refused")

        self.connect(pre_enqueue, refuse_noop)

    def test_outer_call_is_not_reported_a_second_time(self):
        def enqueue_noop_without_the_wrapper(sender, task, **_):
            if task["func"] == "tests.fixtures.add":
                self.async_task_imported_before_instrument("tests.fixtures.noop")

        # Connected after `instrument()`: it runs once our receiver has opened
        # the publish of the outer call.
        self.connect(pre_enqueue, enqueue_noop_without_the_wrapper)

        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(ValueError):
                django_q.tasks.async_task("tests.fixtures.add", 1, 2)
            self.assert_nothing_left_open(current_span=request)

        producer = self.only_producer_span()
        self.assertEqual(producer.name, "async_task/tests.fixtures.add")
        self.assertEqual(producer.status.status_code, StatusCode.ERROR)
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.add"}), 1)
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)

    def test_outer_call_that_then_fails_on_its_own_is_not_reported_a_second_time(self):
        def swallow_the_refusal_then_fail(sender, task, **_):
            if task["func"] != "tests.fixtures.add":
                return
            with contextlib.suppress(ValueError):
                self.async_task_imported_before_instrument("tests.fixtures.noop")
            raise RuntimeError("another failure")

        self.connect(pre_enqueue, swallow_the_refusal_then_fail)

        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(RuntimeError):
                django_q.tasks.async_task("tests.fixtures.add", 1, 2)
            self.assert_nothing_left_open(current_span=request)

        # The failure the nested call left behind isn't the one leaving the
        # outer call, whose publish was opened and closed with its own.
        producer = self.only_producer_span()
        self.assertEqual(producer.name, "async_task/tests.fixtures.add")
        self.assertEqual(producer.status.status_code, StatusCode.ERROR)
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.add"}), 1)
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)

    def test_another_failure_closed_after_the_refusal_does_not_hide_it_from_the_wrapper(self):
        def enqueue_add_without_the_wrapper(sender, task, **_):
            if task["func"] == "tests.fixtures.noop":
                with contextlib.suppress(RuntimeError):
                    self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2)

        # A `post_enqueue` receiver of the refused call, run after ours has
        # noted the refusal: the enqueue it makes opens a publish and closes it
        # with a failure of its own.
        self.connect(django_q.signals.post_enqueue, enqueue_add_without_the_wrapper)

        with self._tracer.start_as_current_span("request") as request:
            with _failing_dumps(RuntimeError("broker down")), self.assertRaises(ValueError):
                django_q.tasks.async_task("tests.fixtures.noop")
            self.assert_nothing_left_open(current_span=request)

        # The refused call still has no span of its own: the wrapper reports it.
        self.assertEqual(
            sorted(span.name for span in self.producer_spans()),
            ["async_task/tests.fixtures.add", "async_task/tests.fixtures.noop"],
        )
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.add"}), 1)
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.noop"}), 1)

    def test_refusal_is_not_forgotten_when_other_enqueues_follow_it_inside_the_call(self):
        handled: list[dict] = []

        def notify_then_retry(sender, task, exc_info=None, **_):
            if task["func"] != "tests.fixtures.noop" or exc_info is None or handled:
                return
            handled.append(task)
            # Accepted: a publish is opened and closed while the refused call
            # is still the one the wrapper is guarding.
            self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2, sync=False)
            # Refused in turn, with an exception of its own.
            with contextlib.suppress(ValueError):
                self.async_task_imported_before_instrument("tests.fixtures.noop", sync=False)

        self.connect(django_q.signals.post_enqueue, notify_then_retry)

        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(ValueError):
                django_q.tasks.async_task("tests.fixtures.noop", sync=False)
            self.assert_nothing_left_open(current_span=request)

        # The refused call is reported by the wrapper; the retry had no wrapper
        # around it and gets nothing, as any refused call of such a caller.
        self.assertEqual(
            sorted((span.name, span.status.status_code.name) for span in self.producer_spans()),
            [("async_task/tests.fixtures.add", "UNSET"), ("async_task/tests.fixtures.noop", "ERROR")],
        )
        self.assertEqual(self.publish_count(status="success", **{"django_q2.func": "tests.fixtures.add"}), 1)
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.noop"}), 1)
        self.assertEqual(sum(point.count for point in self.publish_points()), 2)

    def refused_twice_inside_a_call_that_then_fails_with(self, which: int):
        def refuse_two_then_fail_with_one(sender, task, **_):
            if task["func"] != "tests.fixtures.add":
                return
            refusals = []
            for payload in ("first", "second"):
                try:
                    self.async_task_imported_before_instrument("tests.fixtures.noop", payload)
                except ValueError as exc:
                    refusals.append(exc)
            raise refusals[which]

        # Connected after `instrument()`: it runs with the publish of the outer call open.
        self.connect(pre_enqueue, refuse_two_then_fail_with_one)

        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(ValueError):
                django_q.tasks.async_task("tests.fixtures.add", 1, 2)
            self.assert_nothing_left_open(current_span=request)

        # The refusal left through the outer call, which has its span: the
        # other refusal, still noted, isn't the failure of that call.
        producer = self.only_producer_span()
        self.assertEqual(producer.name, "async_task/tests.fixtures.add")
        self.assertEqual(producer.status.status_code, StatusCode.ERROR)
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)

    def test_first_of_two_refusals_leaving_through_the_outer_call_is_not_reported_twice(self):
        self.refused_twice_inside_a_call_that_then_fails_with(0)

    def test_second_of_two_refusals_leaving_through_the_outer_call_is_not_reported_twice(self):
        self.refused_twice_inside_a_call_that_then_fails_with(1)

    def test_refusal_is_reported_also_when_another_task_failed_to_open_inside_the_call(self):
        def fail_to_open_another(sender, task, **_):
            if task["func"] == "tests.fixtures.noop":
                with mock.patch.object(instrumentor_module, "_OpenPublish", side_effect=RuntimeError("tracing broke")):
                    self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2, sync=False)

        # Ahead of the receiver that refuses `noop`: the enqueue it makes
        # starts a span and fails to open its publish, inside the call that is
        # about to be refused.
        _connect_ahead_of_other_receivers(pre_enqueue, fail_to_open_another)
        self.addCleanup(pre_enqueue.disconnect, fail_to_open_another)

        with self._tracer.start_as_current_span("request") as request:
            with self.assertLogs(LOGGER, level="ERROR"), self.assertRaises(ValueError):
                django_q.tasks.async_task("tests.fixtures.noop", sync=False)
            self.assert_nothing_left_open(current_span=request)

        # The span of the opening that failed, and the report of the refused
        # call: one task with a span of its own doesn't speak for the other.
        self.assertEqual(
            sorted((span.name, span.status.status_code.name) for span in self.producer_spans()),
            [("async_task/tests.fixtures.add", "UNSET"), ("async_task/tests.fixtures.noop", "ERROR")],
        )
        self.assertEqual(self.publish_count(status="error", **{"django_q2.func": "tests.fixtures.noop"}), 1)
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)

    def test_failed_openings_of_two_tasks_inside_one_call_are_both_remembered(self):
        def enqueue_another_without_the_wrapper(sender, task, **_):
            if task["func"] == "tests.fixtures.add":
                with contextlib.suppress(RuntimeError):
                    self.async_task_imported_before_instrument("tests.fixtures.enqueue_noop", "x", sync=False)

        # Connected after `instrument()`: it runs once our receiver has failed
        # to open the publish of the outer call, and the enqueue it makes fails
        # to open in the same way.
        self.connect(pre_enqueue, enqueue_another_without_the_wrapper)

        with self._tracer.start_as_current_span("request") as request:
            with (
                mock.patch.object(instrumentor_module, "_OpenPublish", side_effect=RuntimeError("tracing broke")),
                _failing_dumps(RuntimeError("broker down")),
                self.assertLogs(LOGGER, level="ERROR"),
                self.assertRaisesRegex(RuntimeError, "broker down"),
            ):
                django_q.tasks.async_task("tests.fixtures.add", 1, 2, sync=False)
            self.assert_nothing_left_open(current_span=request)

        # Each task has the span its failed opening started and ended. The
        # outer call has its own among them: the wrapper adds no report.
        self.assertEqual(
            sorted(span.name for span in self.producer_spans()),
            ["async_task/tests.fixtures.add", "async_task/tests.fixtures.enqueue_noop"],
        )
        self.assertEqual(self.publish_points(), [])


class GuardedCallReferencesTests(_PairedPublishTestCase):
    """A copy of the context can keep the wrapper's frame after the call: it must not keep the failure or the task."""

    def connect_before_instrument(self):
        self.guarded_calls: list = []
        self.refuse = False

        def remember_the_frame(sender, task, **_):
            self.guarded_calls.append(instrumentor_module._GUARDED_CALL.get())
            if self.refuse:
                raise ValueError("refused")

        self.connect(pre_enqueue, remember_the_frame)

    def test_failure_reported_by_post_enqueue_is_dropped_when_the_call_ends(self):
        self.refuse = True

        with self.assertRaises(ValueError):
            django_q.tasks.async_task("tests.fixtures.noop")

        (call,) = self.guarded_calls
        # It was there to be compared: the wrapper reported the call.
        self.assertEqual(self.only_producer_span().status.status_code, StatusCode.ERROR)
        self.assertEqual(call.unopened_failures, ())

    def test_task_of_an_interrupted_opening_is_dropped_when_the_call_ends(self):
        # The wrapper reads the clock once, on entry; the second reading is the
        # one our `pre_enqueue` receiver takes right after starting the span.
        with (
            mock.patch.object(instrumentor_module, "default_timer", side_effect=[0.0, _Interrupt()]),
            self.assertRaises(_Interrupt),
        ):
            django_q.tasks.async_task("tests.fixtures.noop")

        (call,) = self.guarded_calls
        # The span that was started is the only one: no second report.
        self.assertEqual(len(self.producer_spans()), 1)
        self.assertEqual(call.spans_started_for, ())
        self.assert_nothing_left_open()

    def test_call_that_is_over_is_told_nothing_more(self):
        self.refuse = True
        with self.assertRaises(ValueError):
            django_q.tasks.async_task("tests.fixtures.noop")
        call = self.guarded_calls[0]
        self.assertTrue(call.over)
        # What an interruption at the very edge of the wrapper can leave
        # behind: the frame of a call that has ended, still the current one.
        token = instrumentor_module._GUARDED_CALL.set(call)
        self.addCleanup(instrumentor_module._GUARDED_CALL.reset, token)

        # A refused enqueue, then one whose opening fails: each has something
        # to tell the call that guards it, and neither is guarded.
        with self.assertRaises(ValueError):
            self.async_task_imported_before_instrument("tests.fixtures.noop")
        self.refuse = False
        with (
            mock.patch.object(instrumentor_module, "_OpenPublish", side_effect=RuntimeError("tracing broke")),
            self.assertLogs(LOGGER, level="ERROR"),
        ):
            self.async_task_imported_before_instrument("tests.fixtures.noop")

        self.assertFalse(call.opened)
        self.assertEqual(call.unopened_failures, ())
        self.assertEqual(call.spans_started_for, ())

    def test_interruption_before_the_call_starts_takes_the_frame_back(self):
        with self._tracer.start_as_current_span("request") as request:
            with (
                # The first thing the wrapper does once the receivers can see its frame.
                mock.patch.object(context_api, "attach", side_effect=_Interrupt()),
                self.assertRaises(_Interrupt),
            ):
                django_q.tasks.async_task("tests.fixtures.noop")
            self.assertIsNone(instrumentor_module._GUARDED_CALL.get())
            self.assert_nothing_left_open(current_span=request)

        # A call that failed before `pre_enqueue`, reported as any other.
        self.assertEqual(self.guarded_calls, [])
        self.only_producer_span()
        self.assertEqual(self.publish_count(status="error"), 1)


class ReportAfterRestoreTests(_PairedPublishTestCase):
    """The wrapper reports a failed call from the caller's context, whatever the call left attached."""

    def connect_before_instrument(self):
        def attach_and_refuse(sender, task, **_):
            left_attached = self.tracer_provider.get_tracer(__name__).start_span("left attached")
            context_api.attach(trace.set_span_in_context(left_attached))
            raise ValueError("refused")

        self.connect(pre_enqueue, attach_and_refuse)

    def test_report_hangs_from_the_callers_span(self):
        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(ValueError):
                django_q.tasks.async_task("tests.fixtures.noop")
            self.assert_nothing_left_open(current_span=request)

        producer = self.only_producer_span()
        self.assertEqual(producer.parent.span_id, request.get_span_context().span_id)


class _FailureBeforePreEnqueueScenario:
    """
    `async_task` raises before it sends `pre_enqueue`. The same outcome is expected with and without `post_enqueue`.

    No signal reports such a call. A caller that goes through the wrapper has
    it reported there; one that bypasses the wrapper gets nothing, as before.
    """

    def test_wrapped_call_is_reported_by_the_wrapper(self):
        tracer = self.tracer_provider.get_tracer(__name__)
        with tracer.start_as_current_span("request") as request:
            with (
                mock.patch("django_q.tasks.get_broker", side_effect=RuntimeError("broker down")),
                self.assertRaises(RuntimeError),
            ):
                django_q.tasks.async_task("tests.fixtures.add", 1, 2, cluster="custom-q")
            self.assertIs(trace.get_current_span(), request)

        producers = [s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.PRODUCER]
        self.assertEqual(len(producers), 1)
        producer = producers[0]
        self.assertEqual(producer.name, "async_task/tests.fixtures.add")
        self.assertEqual(producer.parent.span_id, request.get_span_context().span_id)
        self.assertLessEqual(producer.start_time, producer.end_time)
        self.assertEqual(producer.status.status_code, StatusCode.ERROR)
        self.assertEqual(producer.status.description, "RuntimeError: broker down")
        self.assertEqual([event.name for event in producer.events], ["exception"])
        # No task dict was seen: the static attributes only.
        self.assertEqual(
            dict(producer.attributes),
            {
                "messaging.system": "django_q2",
                "messaging.operation.type": "publish",
                "messaging.destination.name": "custom-q",
                "django_q2.func": "tests.fixtures.add",
                "django_q2.broker.type": "orm",
            },
        )
        metrics = [m for m in self.get_sorted_metrics(SCOPE) if m.name == _PUBLISH_DURATION_METRIC]
        points = [point for metric in metrics for point in metric.data.data_points]
        self.assertEqual(
            [(dict(point.attributes), point.count) for point in points],
            [
                (
                    {
                        "messaging.destination.name": "custom-q",
                        "django_q2.func": "tests.fixtures.add",
                        "status": "error",
                    },
                    1,
                )
            ],
        )
        self.assertEqual(_OPEN_PUBLISHES.get(), ())

    def test_base_exception_is_counted_without_an_error_span(self):
        with mock.patch("django_q.tasks.get_broker", side_effect=_Interrupt()), self.assertRaises(_Interrupt):
            django_q.tasks.async_task("tests.fixtures.add", 1, 2)

        producers = [s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.PRODUCER]
        self.assertEqual([producer.status.status_code for producer in producers], [StatusCode.UNSET])
        metrics = [m for m in self.get_sorted_metrics(SCOPE) if m.name == _PUBLISH_DURATION_METRIC]
        points = [point for metric in metrics for point in metric.data.data_points]
        self.assertEqual([(point.attributes["status"], point.count) for point in points], [("error", 1)])
        self.assertIs(trace.get_current_span(), trace.INVALID_SPAN)

    def _producers(self):
        return [s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.PRODUCER]

    def _publish_points(self):
        metrics = [m for m in self.get_sorted_metrics(SCOPE) if m.name == _PUBLISH_DURATION_METRIC]
        return [point for metric in metrics for point in metric.data.data_points]

    def _fail_before_pre_enqueue(self, *args, get_broker=None, **kwargs):
        get_broker = get_broker or mock.Mock(side_effect=RuntimeError("broker down"))
        with mock.patch("django_q.tasks.get_broker", get_broker), self.assertRaises(RuntimeError):
            django_q.tasks.async_task(*args, **kwargs)

    def test_report_covers_the_call_from_its_start(self):
        def slow_then_down(*args, **kwargs):
            time.sleep(SLOW_SECONDS)
            raise RuntimeError("broker down")

        self._fail_before_pre_enqueue("tests.fixtures.add", 1, 2, get_broker=slow_then_down)

        (producer,) = self._producers()
        self.assertGreaterEqual(_seconds(producer), SLOW_SECONDS)
        (point,) = self._publish_points()
        self.assertGreaterEqual(point.sum, SLOW_SECONDS)
        self.assertLessEqual(point.sum, _seconds(producer) + TIMING_SLACK)

    def test_call_that_names_no_cluster_reports_the_default_destination(self):
        self._fail_before_pre_enqueue("tests.fixtures.add", 1, 2)

        # No task dict was seen, so the configured cluster name wasn't looked up.
        (producer,) = self._producers()
        self.assertEqual(producer.attributes["messaging.destination.name"], "default")
        (point,) = self._publish_points()
        self.assertEqual(point.attributes["messaging.destination.name"], "default")

    def test_function_passed_by_keyword_names_the_span_and_the_point(self):
        self._fail_before_pre_enqueue(func="tests.fixtures.add")

        (producer,) = self._producers()
        self.assertEqual(producer.name, "async_task/tests.fixtures.add")
        self.assertEqual(producer.attributes["django_q2.func"], "tests.fixtures.add")
        (point,) = self._publish_points()
        self.assertEqual(point.attributes["django_q2.func"], "tests.fixtures.add")

    def test_reference_taken_before_instrument_gets_nothing(self):
        with (
            mock.patch("django_q.tasks.get_broker", side_effect=RuntimeError("broker down")),
            self.assertRaises(RuntimeError),
        ):
            self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2)

        self.assertEqual(
            [s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.PRODUCER], []
        )
        self.assertEqual([m for m in self.get_sorted_metrics(SCOPE) if m.name == _PUBLISH_DURATION_METRIC], [])


class FailureBeforePreEnqueueWithPostEnqueueTests(_FailureBeforePreEnqueueScenario, _PairedPublishTestCase):
    """With `post_enqueue`: the wrapper opens no span of its own, but still reports this call."""

    def test_failure_while_reporting_does_not_replace_the_callers_exception(self):
        broken_histogram = mock.Mock(record=mock.Mock(side_effect=ValueError("metrics broke")))
        with self._tracer.start_as_current_span("request") as request:
            with (
                mock.patch("django_q.tasks.get_broker", side_effect=RuntimeError("broker down")),
                mock.patch.object(self.instrumentor, "_task_publish_duration_histogram", broken_histogram),
                self.assertLogs(LOGGER, level="ERROR"),
                self.assertRaisesRegex(RuntimeError, "broker down"),
            ):
                django_q.tasks.async_task("tests.fixtures.add", 1, 2)
            self.assert_nothing_left_open(current_span=request)

        broken_histogram.record.assert_called_once()


class FailureBeforePreEnqueueWithoutPostEnqueueTests(
    _FailureBeforePreEnqueueScenario, ProviderWithoutPostEnqueue, TestBase, TestCase
):
    """Without `post_enqueue`: the wrapper's own span, as it always was."""

    def setUp(self):
        super().setUp()
        _start_from_an_empty_context(self)
        self.async_task_imported_before_instrument = django_q.tasks.async_task
        self.instrumentor = DjangoQ2Instrumentor()
        self.instrumentor.instrument(tracer_provider=self.tracer_provider, meter_provider=self.meter_provider)

    def tearDown(self):
        self.instrumentor.uninstrument()
        super().tearDown()


class PairingByTaskObjectTests(_PairedPublishTestCase):
    """The two signals are paired by the task dict itself, whatever its contents become."""

    def test_receiver_that_rewrites_the_task_id_does_not_break_the_pair(self):
        def rewrite_the_id(sender, task, **_):
            task["id"] = f"rewritten-{task['id'][10:]}"

        # Connected after `instrument()`: it runs after our `pre_enqueue` handler.
        self.connect(pre_enqueue, rewrite_the_id)

        with self._tracer.start_as_current_span("request") as request:
            for async_task in (self.async_task_imported_before_instrument, django_q.tasks.async_task):
                with self.assertNoLogs(LOGGER, level="WARNING"):
                    async_task("tests.fixtures.noop", sync=True)
                self.assert_nothing_left_open(current_span=request)

        self.assertEqual(len(self.producer_spans()), 2)
        self.assertEqual(self.publish_count(status="success"), 2)

    def test_nested_publishes_with_the_same_id_close_their_own_spans(self):
        outer, inner = _task("same-id"), _task("same-id", func="tests.fixtures.add")

        pre_enqueue.send(sender="django_q", task=outer)
        pre_enqueue.send(sender="django_q", task=inner)
        with self.assertNoLogs(LOGGER, level="WARNING"):
            send_post_enqueue(inner)
        self.assertEqual([s.name for s in self.producer_spans()], ["async_task/tests.fixtures.add"])
        send_post_enqueue(outer)

        self.assertEqual(len(self.producer_spans()), 2)
        self.assert_nothing_left_open()

    def test_equal_but_distinct_dict_does_not_pair(self):
        opened = _task("copied")
        pre_enqueue.send(sender="django_q", task=opened)

        send_post_enqueue(dict(opened))

        self.assertEqual(self.producer_spans(), [])
        send_post_enqueue(opened)
        self.assertEqual(len(self.producer_spans()), 1)
        self.assert_nothing_left_open()

    def test_same_dict_opened_twice_closes_the_innermost_first(self):
        task = _task("twice")
        pre_enqueue.send(sender="django_q", task=task)
        pre_enqueue.send(sender="django_q", task=task)
        first, second = (publish.span for publish in _OPEN_PUBLISHES.get())

        with self.assertNoLogs(LOGGER, level="WARNING"):
            send_post_enqueue(task)

        self.assertEqual([publish.span for publish in _OPEN_PUBLISHES.get()], [first])
        self.assertIs(trace.get_current_span(), first)
        self.assertFalse(second.is_recording())
        send_post_enqueue(task)
        self.assert_nothing_left_open()


class UnpairedSignalTests(_PairedPublishTestCase):
    """What the handlers do when the two signals don't arrive as a pair."""

    def test_post_enqueue_for_an_unknown_task_is_ignored(self):
        responses = send_post_enqueue(_task("never-opened"))

        for _receiver, response in responses:
            self.assertNotIsInstance(response, Exception)
        self.assertEqual(self.memory_exporter.get_finished_spans(), ())
        self.assertEqual(self.publish_points(), [])
        self.assert_nothing_left_open()

    def test_later_pre_enqueue_receiver_that_raises_closes_the_span_as_error(self):
        def refuse(sender, task, **_):
            raise ValueError("refused after the instrumentor opened the span")

        self.connect(pre_enqueue, refuse)

        with self.assertRaises(ValueError):
            django_q.tasks.async_task("tests.fixtures.noop", sync=True)

        self.assertEqual(self.only_producer_span().status.status_code, StatusCode.ERROR)
        self.assertEqual(self.publish_count(status="error"), 1)
        self.assert_nothing_left_open()

    def test_tasks_without_an_id_pair_by_identity(self):
        outer = {"func": "tests.fixtures.noop", "args": (), "kwargs": {}}
        inner = {"func": "tests.fixtures.add", "args": (), "kwargs": {}}

        pre_enqueue.send(sender="django_q", task=outer)
        pre_enqueue.send(sender="django_q", task=inner)
        send_post_enqueue(inner)
        self.assertEqual([s.name for s in self.producer_spans()], ["async_task/tests.fixtures.add"])
        send_post_enqueue(outer)

        self.assertEqual(len(self.producer_spans()), 2)
        self.assert_nothing_left_open()

    def test_publish_that_lost_its_post_enqueue_is_closed_by_the_enclosing_one(self):
        # A `post_enqueue` can go missing (see `LostPostEnqueueTests`). Pairs
        # nest: once the outer one closes, the inner one's signal isn't coming
        # anymore.
        outer, inner = _task("outer"), _task("inner", func="tests.fixtures.add")

        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=outer)
            pre_enqueue.send(sender="django_q", task=inner)
            with self.assertLogs(LOGGER, level="WARNING") as logs:
                send_post_enqueue(outer)
            self.assert_nothing_left_open(current_span=request)

        self.assertTrue(any("inner" in line for line in logs.output))
        self.assertEqual(len(self.producer_spans()), 2)
        # The lost one has no known outcome: no histogram point for it.
        self.assertEqual(self.publish_count(**{"django_q2.func": "tests.fixtures.noop"}), 1)
        self.assertEqual(self.publish_count(**{"django_q2.func": "tests.fixtures.add"}), 0)

    def test_every_publish_that_lost_its_post_enqueue_is_closed_by_the_enclosing_one(self):
        outer = _task("outer")
        lost = [_task("lost-1", func="tests.fixtures.add"), _task("lost-2", func="tests.fixtures.boom")]

        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=outer)
            for task in lost:
                pre_enqueue.send(sender="django_q", task=task)
            with self.assertLogs(LOGGER, level="WARNING") as logs:
                send_post_enqueue(outer)
            self.assert_nothing_left_open(current_span=request)

        # One warning each, and their spans end innermost first, before the
        # span of the publish that got its signal.
        self.assertEqual(len(logs.records), 2)
        self.assertEqual(
            [span.name for span in self.producer_spans()],
            ["async_task/tests.fixtures.boom", "async_task/tests.fixtures.add", "async_task/tests.fixtures.noop"],
        )
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)

    def test_publish_that_lost_its_post_enqueue_does_not_break_the_next_ones(self):
        lost = _task("lost", func="tests.fixtures.add")
        pre_enqueue.send(sender="django_q", task=lost)

        self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)
        self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)

        # The two real publishes paired and closed; the lost one is still the
        # only thing open.
        self.assertEqual([s.name for s in self.producer_spans()], ["async_task/tests.fixtures.noop"] * 2)
        self.assertEqual(self.publish_count(**{"django_q2.func": "tests.fixtures.noop"}), 2)
        self.assertEqual([publish.task_id for publish in _OPEN_PUBLISHES.get()], ["lost"])

        # A late `post_enqueue` for it still closes it.
        send_post_enqueue(lost)
        self.assertEqual(len(self.producer_spans()), 3)
        self.assert_nothing_left_open()

    def test_failure_while_describing_the_span_keeps_the_publish(self):
        with self._tracer.start_as_current_span("request") as request:
            # Fails once, in our `pre_enqueue` handler, after the publish was
            # opened; the consumer side injects again later and must not.
            with (
                mock.patch.object(
                    self.instrumentor, "_inject_carrier", side_effect=[RuntimeError("tracing broke"), None]
                ),
                self.assertLogs(LOGGER, level="ERROR"),
            ):
                # The enqueue itself must go through.
                task_id = self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)
            self.assert_nothing_left_open(current_span=request)

        self.assertTrue(task_id)
        # The publish wasn't lost over it: its span and its point are there.
        producer = self.only_producer_span()
        self.assertEqual(producer.parent.span_id, request.get_span_context().span_id)
        self.assertEqual(self.publish_count(status="success"), 1)

    def test_base_exception_while_describing_the_span_leaves_pre_enqueue_and_the_publish_still_closes(self):
        task = _task("interrupted")
        interrupt = _Interrupt()
        with self._tracer.start_as_current_span("request") as request:
            with (
                mock.patch.object(self.instrumentor, "_inject_carrier", side_effect=interrupt),
                self.assertRaises(_Interrupt),
            ):
                # The signal alone: nothing else here could raise it.
                pre_enqueue.send(sender="django_q", task=task)
            # django-q2 sends `post_enqueue` for it, with the exception.
            self.assertEqual([publish.task_id for publish in _OPEN_PUBLISHES.get()], ["interrupted"])
            send_post_enqueue(task, exc_info=(_Interrupt, interrupt, None))
            self.assert_nothing_left_open(current_span=request)

        self.assertEqual(self.only_producer_span().status.status_code, StatusCode.UNSET)
        self.assertEqual(self.publish_count(status="error"), 1)

    def test_failure_while_opening_the_publish_is_undone_by_the_handler(self):
        with self._tracer.start_as_current_span("request") as request:
            with (
                # Fails after the span was started and the context attached,
                # before the publish reached the stack.
                mock.patch.object(instrumentor_module, "_OpenPublish", side_effect=RuntimeError("tracing broke")),
                self.assertLogs(LOGGER, level="ERROR"),
            ):
                # No wrapper around this caller: the handler is on its own.
                task_id = self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)
            self.assert_nothing_left_open(current_span=request)

        self.assertTrue(task_id)
        # The span that was started is ended: it shows up as finished.
        self.only_producer_span()
        self.assertEqual(self.publish_points(), [])

    def test_failure_while_opening_the_publish_stops_the_handler_there(self):
        task = _task("unopened", timeout=30)
        as_it_came = dict(task)
        with self._tracer.start_as_current_span("request") as request:
            with (
                mock.patch.object(instrumentor_module, "_OpenPublish", side_effect=RuntimeError("tracing broke")),
                self.assertLogs(LOGGER, level="ERROR") as logs,
            ):
                pre_enqueue.send(sender="django_q", task=task)
            self.assert_nothing_left_open(current_span=request)

        # One problem, one line. And no publish is open, so nothing is handed
        # on in its name: no carrier, no timeout stash.
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(task, as_it_came)

    def test_interruption_while_opening_the_publish_is_not_reported_a_second_time(self):
        with self._tracer.start_as_current_span("request") as request:
            with (
                mock.patch.object(instrumentor_module, "_OpenPublish", side_effect=_Interrupt()),
                self.assertRaises(_Interrupt),
            ):
                django_q.tasks.async_task("tests.fixtures.noop")
            self.assert_nothing_left_open(current_span=request)

        # The span the handler started and ended; the wrapper adds no other.
        self.only_producer_span()
        self.assertEqual(self.publish_points(), [])

    def test_interruption_before_the_span_exists_is_reported_by_the_wrapper(self):
        start_span = self.instrumentor._tracer.start_span
        calls: list[int] = []

        def interrupted_once(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                raise _Interrupt()
            return start_span(*args, **kwargs)

        with self._tracer.start_as_current_span("request") as request:
            with (
                mock.patch.object(self.instrumentor._tracer, "start_span", interrupted_once),
                self.assertRaises(_Interrupt),
            ):
                django_q.tasks.async_task("tests.fixtures.noop")
            self.assert_nothing_left_open(current_span=request)

        producer = self.only_producer_span()
        self.assertEqual(producer.status.status_code, StatusCode.UNSET)
        self.assertEqual(self.publish_count(status="error"), 1)

    def test_task_that_is_not_a_dict_does_not_fail_the_dispatch(self):
        with self.assertLogs(LOGGER, level="ERROR"):
            pre_enqueue.send(sender="django_q", task=None)
        responses = send_post_enqueue(None)

        for _receiver, response in responses:
            self.assertNotIsInstance(response, Exception)
        self.assertEqual(self.producer_spans(), [])
        self.assert_nothing_left_open()

    def test_base_exception_while_describing_the_span_fails_the_call_and_the_publish(self):
        with self._tracer.start_as_current_span("request") as request:
            with (
                mock.patch.object(self.instrumentor, "_inject_carrier", side_effect=_Interrupt()),
                self.assertRaises(_Interrupt),
            ):
                # Not in sync mode: the inline run would inject a second time.
                django_q.tasks.async_task("tests.fixtures.noop")
            self.assert_nothing_left_open(current_span=request)

        # One span, closed by `post_enqueue`; the wrapper reports nothing more.
        self.only_producer_span()
        self.assertEqual(self.publish_count(status="error"), 1)
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)


class _InterruptOnTheFirstRead:
    """Stands in for `_OPEN_PUBLISHES`: an interruption arrives on the first `get`."""

    def __init__(self):
        self.interrupted = False

    def get(self):
        if not self.interrupted:
            self.interrupted = True
            raise _Interrupt()
        return _OPEN_PUBLISHES.get()

    def set(self, value):
        return _OPEN_PUBLISHES.set(value)


class _InterruptAfterTheFirstWrite:
    """Stands in for `_OPEN_PUBLISHES`: the first `set` goes through, and an interruption arrives right after it."""

    def __init__(self):
        self.interrupted = False

    def get(self):
        return _OPEN_PUBLISHES.get()

    def set(self, value):
        token = _OPEN_PUBLISHES.set(value)
        if not self.interrupted:
            self.interrupted = True
            raise _Interrupt()
        return token


class InterruptedOpeningTests(_PairedPublishTestCase):
    """The instants of the `pre_enqueue` receiver where an interruption finds its bookkeeping halfway."""

    def test_between_creating_the_publish_and_pushing_it_the_receiver_undoes_it(self):
        with self._tracer.start_as_current_span("request") as request:
            with (
                # The receiver's first look at the stack is the one for the push.
                mock.patch.object(instrumentor_module, "_OPEN_PUBLISHES", _InterruptOnTheFirstRead()),
                self.assertRaises(_Interrupt),
            ):
                pre_enqueue.send(sender="django_q", task=_task("interrupted"))
            # The publish exists but never reached the stack, where no
            # `post_enqueue` would find it: the receiver put the context back
            # and ended the span itself.
            self.assert_nothing_left_open(current_span=request)

        self.assertEqual(len(self.producer_spans()), 1)

    def test_between_the_attach_and_its_token_the_context_is_put_back(self):
        real_attach = context_api.attach
        interruptions = iter([_Interrupt()])

        def attach_then_interrupt(context):
            token = real_attach(context)
            for interruption in interruptions:
                raise interruption
            return token

        with self._tracer.start_as_current_span("request") as request:
            with mock.patch.object(context_api, "attach", attach_then_interrupt), self.assertRaises(_Interrupt):
                pre_enqueue.send(sender="django_q", task=_task("interrupted"))
            # There is no token to detach with: the context that was current
            # before is attached again.
            self.assert_nothing_left_open(current_span=request)

        self.assertEqual(len(self.producer_spans()), 1)

    def test_right_after_the_push_the_publish_is_left_to_post_enqueue(self):
        task = _task("interrupted")
        with self._tracer.start_as_current_span("request") as request:
            with (
                mock.patch.object(instrumentor_module, "_OPEN_PUBLISHES", _InterruptAfterTheFirstWrite()),
                self.assertRaises(_Interrupt) as raised,
            ):
                pre_enqueue.send(sender="django_q", task=task)

            # Open like any other: on the stack, its span current and not ended.
            (publish,) = _OPEN_PUBLISHES.get()
            self.assertIs(trace.get_current_span(), publish.span)
            self.assertEqual(self.producer_spans(), [])

            failure = raised.exception
            with self.assertNoLogs("opentelemetry.sdk.trace", level="WARNING"):
                send_post_enqueue(task, exc_info=(type(failure), failure, failure.__traceback__))
            self.assert_nothing_left_open(current_span=request)

        # Ended once, by `post_enqueue`, and counted as the failure it was.
        self.assertEqual(len(self.producer_spans()), 1)
        self.assertEqual(self.publish_count(status="error"), 1)


class ReceiverOrderTests(_PairedPublishTestCase):
    """Our `post_enqueue` receiver runs ahead of the others, so none of them can keep a publish open."""

    def connect_before_instrument(self):
        self.seen_by_the_earlier_receiver: list[tuple] = []

        def earlier_receiver(sender, task, **_):
            self.seen_by_the_earlier_receiver.append((trace.get_current_span(), len(self.producer_spans())))
            raise _Interrupt()

        # Connected before `instrument()`: in connection order it would run first.
        self.connect(django_q.signals.post_enqueue, earlier_receiver)

    def test_base_exception_in_another_receiver_finds_the_publish_already_closed(self):
        # `send_robust` lets a `BaseException` through, and with it every
        # receiver that hadn't run yet. No wrapper here to clean up after it.
        with self._tracer.start_as_current_span("request") as request:
            with self.assertRaises(_Interrupt):
                self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)
            self.assert_nothing_left_open(current_span=request)

        # The publish itself went through: the interruption came after it.
        self.assertEqual(self.only_producer_span().status.status_code, StatusCode.UNSET)
        self.assertEqual(self.publish_count(status="success"), 1)
        # What the other receiver saw: the span ended, the caller's context back.
        self.assertEqual(self.seen_by_the_earlier_receiver, [(request, 1)])

    def test_base_exception_in_another_receiver_is_not_reported_as_a_failed_call(self):
        # Through the wrapper this time: the call fails with what the other
        # receiver raised, after its publish was opened and closed as a success.
        with self._tracer.start_as_current_span("request") as request:
            with self.assertNoLogs(LOGGER, level="WARNING"), self.assertRaises(_Interrupt):
                django_q.tasks.async_task("tests.fixtures.noop", sync=True)
            self.assert_nothing_left_open(current_span=request)

        self.assertEqual(self.only_producer_span().status.status_code, StatusCode.UNSET)
        self.assertEqual(self.publish_count(status="success"), 1)
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)

    def test_receiver_is_first_again_after_reinstrumenting(self):
        self.instrumentor.uninstrument()
        self.instrumentor.instrument(tracer_provider=self.tracer_provider, meter_provider=self.meter_provider)

        with self.assertRaises(_Interrupt):
            self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)

        self.assertEqual(self.seen_by_the_earlier_receiver, [(trace.INVALID_SPAN, 1)])
        self.assert_nothing_left_open()

    def test_moving_ahead_keeps_every_receiver_connected_once(self):
        post_enqueue = django_q.signals.post_enqueue
        calls: list[str] = []

        def later_receiver(sender, task, **_):
            calls.append("later")

        self.connect(post_enqueue, later_receiver)
        # Connecting again must neither duplicate our receiver nor reorder the rest.
        _connect_ahead_of_other_receivers(post_enqueue, self.instrumentor._on_post_enqueue)

        with self.assertRaises(_Interrupt):
            self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)

        # Ours ran once (one span, one point), then the earlier receiver, which
        # interrupted the dispatch before the later one.
        self.assertEqual(len(self.producer_spans()), 1)
        self.assertEqual(self.publish_count(status="success"), 1)
        self.assertEqual(calls, [])
        self.assertTrue(post_enqueue.disconnect(self.instrumentor._on_post_enqueue))
        self.assertFalse(post_enqueue.disconnect(self.instrumentor._on_post_enqueue))
        _connect_ahead_of_other_receivers(post_enqueue, self.instrumentor._on_post_enqueue)

    def test_receiver_is_moved_while_holding_the_signals_lock(self):
        signal = Signal()
        locked_during_the_move: list[bool] = []

        class WatchedReceivers(list):
            def insert(self, position, entry):
                locked_during_the_move.append(signal.lock.locked())
                super().insert(position, entry)

        def other(**_):
            """Never called: only its place matters."""

        def ours(**_):
            """Never called: only its place matters."""

        signal.connect(other, weak=False)
        signal.receivers = WatchedReceivers(signal.receivers)

        _connect_ahead_of_other_receivers(signal, ours)

        self.assertEqual([entry[1] for entry in signal.receivers], [ours, other])
        self.assertEqual(locked_during_the_move, [True])

    def test_order_cached_by_a_send_that_slipped_in_before_the_move_is_dropped(self):
        # A signal that caches the receivers of each sender. `connect` empties
        # the cache; a send between the connection and the move fills it again,
        # with the order the move is about to change.
        signal = Signal(use_caching=True)
        calls: list[str] = []

        class Sender:
            """The cache is kept per sender, by weak reference."""

        class SendBeforeTheMove:
            """Stands in for the signal's lock: `connect` takes it first, the move second."""

            def __init__(self, lock):
                self.lock = lock
                self.taken = 0

            def __enter__(self):
                self.taken += 1
                if self.taken == 2:
                    signal.send(Sender)
                return self.lock.__enter__()

            def __exit__(self, *exc_info):
                return self.lock.__exit__(*exc_info)

        def other(**_):
            calls.append("other")

        def ours(**_):
            calls.append("ours")

        signal.connect(other, weak=False)
        signal.lock = SendBeforeTheMove(signal.lock)

        _connect_ahead_of_other_receivers(signal, ours)
        self.assertEqual(calls, ["other", "ours"])
        calls.clear()
        signal.send(Sender)

        self.assertEqual(calls, ["ours", "other"])

    def test_signal_with_an_unknown_layout_keeps_the_connection_order(self):
        class OtherLayout:
            def __init__(self):
                self.connected = []

            def connect(self, receiver, weak=True):
                self.connected.append((receiver, weak))

        signal = OtherLayout()

        def receiver(**_):
            """Never called: only its connection matters."""

        _connect_ahead_of_other_receivers(signal, receiver)

        self.assertEqual(signal.connected, [(receiver, False)])


class LostPostEnqueueTests(_PairedPublishTestCase):
    """Something ahead of our receiver raises a `BaseException` on `post_enqueue`: ours never runs."""

    def setUp(self):
        super().setUp()

        def interrupt(sender, task, **_):
            raise _Interrupt()

        # Our receiver is first in line, so getting ahead of it takes the same
        # move it made. Stands in for what can still skip it: an exception
        # raised asynchronously while the signal is dispatched, or a library
        # that also places its receiver first.
        post_enqueue = django_q.signals.post_enqueue
        _connect_ahead_of_other_receivers(post_enqueue, interrupt)
        self.addCleanup(post_enqueue.disconnect, interrupt)

    def test_wrapper_closes_the_publish_when_the_call_ends(self):
        # A caller that goes through the wrapper keeps the guarantee the wrapper
        # path always gave: nothing stays attached once `async_task` is left.
        with self._tracer.start_as_current_span("request") as request:
            with self.assertLogs(LOGGER, level="WARNING"), self.assertRaises(_Interrupt):
                django_q.tasks.async_task("tests.fixtures.noop", sync=True)
            self.assert_nothing_left_open(current_span=request)

        producer = self.only_producer_span()
        self.assertEqual(producer.status.status_code, StatusCode.UNSET)
        self.assertEqual(self.publish_points(), [])

    def test_wrapper_closes_nested_publishes_innermost_first(self):
        with self._tracer.start_as_current_span("request") as request:
            with self.assertLogs(LOGGER, level="WARNING"), self.assertRaises(_Interrupt):
                django_q.tasks.async_task("tests.fixtures.enqueue_noop", "hello", sync=True)
            self.assert_nothing_left_open(current_span=request)

        # In the order they ended.
        self.assertEqual(
            [span.name for span in self.producer_spans()],
            ["async_task/tests.fixtures.noop", "async_task/tests.fixtures.enqueue_noop"],
        )

    def test_wrapper_interrupted_while_ending_the_span_has_emptied_the_stack_already(self):
        patchers: list = []

        def make_ending_its_span_fail(sender, task, **_):
            patcher = mock.patch.object(_OPEN_PUBLISHES.get()[-1].span, "end", side_effect=_Interrupt())
            patcher.start()
            patchers.append(patcher)

        # Connected after `instrument()`: it runs once the publish is open.
        self.connect(pre_enqueue, make_ending_its_span_fail)

        with self._tracer.start_as_current_span("request") as request:
            with self.assertLogs(LOGGER, level="WARNING"), self.assertRaises(_Interrupt):
                django_q.tasks.async_task("tests.fixtures.noop", sync=True)
            for patcher in patchers:
                patcher.stop()
            self.assert_nothing_left_open(current_span=request)

    def test_without_the_wrapper_the_publish_stays_open_until_uninstrument(self):
        # A reference taken before `instrument()` has no wrapper around it; this
        # is what is left of that case, and what `uninstrument()` cleans up.
        with self.assertRaises(_Interrupt):
            self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)

        self.assertEqual(self.producer_spans(), [])
        self.assertEqual(len(_OPEN_PUBLISHES.get()), 1)

        with self.assertLogs(LOGGER, level="WARNING"):
            self.instrumentor.uninstrument()
        self.instrumentor.instrument(tracer_provider=self.tracer_provider, meter_provider=self.meter_provider)

        self.assertEqual(len(self.producer_spans()), 1)
        self.assert_nothing_left_open()


class PublishesAfterALostPostEnqueueTests(_PairedPublishTestCase):
    """
    What a publish whose `post_enqueue` never came does to the ones that follow in the same thread.

    The caller holds a reference to `async_task` taken before `instrument()`,
    so no wrapper closes the lost publish and its entry stays on the stack.
    """

    def lose_a_publish(self):
        pre_enqueue.send(sender="django_q", task=_task("lost"))
        return _OPEN_PUBLISHES.get()[-1]

    def close_the_lost_publish(self):
        with self.assertLogs(LOGGER, level="WARNING"):
            self.instrumentor._abandon_open_publishes(0, restore_context=True)
        self.assert_nothing_left_open()

    def test_lost_span_is_current_only_until_the_scope_around_the_call_ends(self):
        with self._tracer.start_as_current_span("request"):
            lost = self.lose_a_publish()
            self.assertIs(trace.get_current_span(), lost.span)

        # The scope put back the context it had replaced, which predates the publish.
        self.assertIs(trace.get_current_span(), trace.INVALID_SPAN)
        # The entry stays, its span not ended.
        self.assertEqual(_OPEN_PUBLISHES.get(), (lost,))
        self.assertEqual(self.producer_spans(), [])
        self.close_the_lost_publish()

    def test_later_publishes_get_their_own_span_parent_and_point(self):
        with self._tracer.start_as_current_span("request"):
            lost = self.lose_a_publish()

        for call in (self.async_task_imported_before_instrument, django_q.tasks.async_task):
            with self.subTest(through_the_wrapper=call is django_q.tasks.async_task):
                self.memory_exporter.clear()
                with self.assertNoLogs(LOGGER, level="WARNING"):
                    with self._tracer.start_as_current_span("next-request") as next_request:
                        call("tests.fixtures.add", 1, 2, sync=True)
                        self.assertIs(trace.get_current_span(), next_request)

                producer = self.only_producer_span()
                self.assertEqual(producer.name, "async_task/tests.fixtures.add")
                self.assertEqual(producer.parent.span_id, next_request.get_span_context().span_id)
                self.assertEqual(producer.status.status_code, StatusCode.UNSET)
                # Nothing was added to the stack, and the lost entry wasn't touched.
                self.assertEqual(_OPEN_PUBLISHES.get(), (lost,))
                self.assertIs(trace.get_current_span(), trace.INVALID_SPAN)

        # One point per later publish, none for the lost one.
        self.assertEqual(self.publish_count(status="success", **{"django_q2.func": "tests.fixtures.add"}), 2)
        self.assertEqual(sum(point.count for point in self.publish_points()), 2)
        self.close_the_lost_publish()

    def test_later_publish_that_fails_is_closed_as_failed(self):
        with self._tracer.start_as_current_span("request"):
            lost = self.lose_a_publish()

        with self.assertNoLogs(LOGGER, level="WARNING"), self.assertRaises(RuntimeError):
            self.async_task_imported_before_instrument("tests.fixtures.boom", sync=True)

        self.assertEqual(self.only_producer_span().status.status_code, StatusCode.ERROR)
        self.assertEqual(self.publish_count(status="error"), 1)
        self.assertEqual(_OPEN_PUBLISHES.get(), (lost,))
        self.close_the_lost_publish()

    def test_with_no_scope_around_the_call_the_lost_span_stays_current(self):
        # The limit the README states: nothing around the call puts the
        # context back, so what is started next in the thread hangs from the
        # span that was never ended.
        lost = self.lose_a_publish()

        self.async_task_imported_before_instrument("tests.fixtures.add", 1, 2, sync=True)

        producer = self.only_producer_span()
        self.assertEqual(producer.parent.span_id, lost.span.get_span_context().span_id)
        self.assertEqual(self.publish_count(status="success"), 1)
        self.assertIs(trace.get_current_span(), lost.span)
        self.assertEqual(_OPEN_PUBLISHES.get(), (lost,))
        self.close_the_lost_publish()


class InterruptedCloseTests(_PairedPublishTestCase):
    """Ending a span can block (an exporter, a log handler) and be interrupted there."""

    def test_interruption_while_ending_the_span_leaves_nothing_attached(self):
        task = _task("interrupted")
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=task)
            span = _OPEN_PUBLISHES.get()[-1].span
            with mock.patch.object(span, "end", side_effect=_Interrupt()), self.assertRaises(_Interrupt):
                send_post_enqueue(task)
            # The stack and the context were put back before the span was ended.
            self.assert_nothing_left_open(current_span=request)
        span.end()

        # The publish did complete, and is counted.
        self.assertEqual(self.publish_count(status="success"), 1)

    def test_interruption_while_ending_an_abandoned_span_leaves_nothing_attached(self):
        outer, inner = _task("outer"), _task("inner", func="tests.fixtures.add")
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=outer)
            pre_enqueue.send(sender="django_q", task=inner)
            abandoned = _OPEN_PUBLISHES.get()[-1].span
            with mock.patch.object(abandoned, "end", side_effect=_Interrupt()), self.assertRaises(_Interrupt):
                send_post_enqueue(outer)
            self.assert_nothing_left_open(current_span=request)
        abandoned.end()


class InterruptedAfterReleaseTests(_PairedPublishTestCase):
    """Once a publish has left the stack nothing else can end its span, so the receiver does, interrupted or not."""

    def release_then_interrupt(self):
        real_release = instrumentor_module._release_publish

        def release(open_publishes, index):
            real_release(open_publishes, index)
            raise _Interrupt()

        return mock.patch.object(instrumentor_module, "_release_publish", release)

    def test_span_and_point_of_the_publish(self):
        task = _task("interrupted")
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=task)
            with self.release_then_interrupt(), self.assertRaises(_Interrupt):
                send_post_enqueue(task)
            self.assert_nothing_left_open(current_span=request)

        self.assertEqual(self.only_producer_span().status.status_code, StatusCode.UNSET)
        self.assertEqual(self.publish_count(status="success"), 1)

    def test_publishes_abandoned_above_it(self):
        outer, inner = _task("outer"), _task("inner", func="tests.fixtures.add")
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=outer)
            pre_enqueue.send(sender="django_q", task=inner)
            with self.release_then_interrupt(), self.assertLogs(LOGGER, level="WARNING"), self.assertRaises(_Interrupt):
                send_post_enqueue(outer)
            self.assert_nothing_left_open(current_span=request)

        # In the order they ended; only the publish that got its signal is counted.
        self.assertEqual(
            [span.name for span in self.producer_spans()],
            ["async_task/tests.fixtures.add", "async_task/tests.fixtures.noop"],
        )
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)


class InterruptedEndTests(_PairedPublishTestCase):
    """Whatever interrupts the receiver on its way to `span.end()`, the span of the publish is still ended."""

    def test_interruption_while_recording_the_exception(self):
        task = _task("failing")
        failure = RuntimeError("broker down")
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=task)
            span = _OPEN_PUBLISHES.get()[-1].span
            with mock.patch.object(span, "record_exception", side_effect=_Interrupt()), self.assertRaises(_Interrupt):
                send_post_enqueue(task, exc_info=(RuntimeError, failure, None))
            self.assert_nothing_left_open(current_span=request)

        self.only_producer_span()
        self.assertEqual(self.publish_count(status="error"), 1)

    def test_interruption_while_ending_a_publish_abandoned_above_it(self):
        outer, lost = _task("outer"), _task("lost", func="tests.fixtures.add")
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=outer)
            pre_enqueue.send(sender="django_q", task=lost)
            lost_span = _OPEN_PUBLISHES.get()[-1].span
            with mock.patch.object(lost_span, "end", side_effect=_Interrupt()), self.assertRaises(_Interrupt):
                send_post_enqueue(outer)
            self.assert_nothing_left_open(current_span=request)
        lost_span.end()

        self.assertEqual(self.producer_spans()[0].name, "async_task/tests.fixtures.noop")
        self.assertEqual(self.publish_count(status="success"), 1)


class LostPostEnqueueInsideAnOpenPublishTests(_PairedPublishTestCase):
    """The wrapper closes what its own call left open, and nothing of what was open before the call."""

    def test_enclosing_publish_is_left_to_its_own_post_enqueue(self):
        def lose_the_post_enqueue_of_add(sender, task, **_):
            if task["func"] == "tests.fixtures.add":
                raise _Interrupt()

        post_enqueue = django_q.signals.post_enqueue
        _connect_ahead_of_other_receivers(post_enqueue, lose_the_post_enqueue_of_add)
        self.addCleanup(post_enqueue.disconnect, lose_the_post_enqueue_of_add)
        outer = _task("outer")

        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=outer)
            (outer_publish,) = _OPEN_PUBLISHES.get()
            with self.assertLogs(LOGGER, level="WARNING") as logs, self.assertRaises(_Interrupt):
                django_q.tasks.async_task("tests.fixtures.add", 1, 2, sync=False)

            # One publish was closed without its outcome: the one the call opened.
            self.assertEqual(len(logs.records), 1)
            self.assertEqual(_OPEN_PUBLISHES.get(), (outer_publish,))
            self.assertIs(outer_publish.task, outer)
            self.assertIsNone(outer_publish.span.end_time)
            self.assertIs(trace.get_current_span(), outer_publish.span)
            send_post_enqueue(outer)
            self.assert_nothing_left_open(current_span=request)

        self.assertEqual(self.publish_count(status="success", **{"django_q2.func": "tests.fixtures.noop"}), 1)
        self.assertEqual(sum(point.count for point in self.publish_points()), 1)


class InterruptedReceiverTests(_PairedPublishTestCase):
    """An exception lands inside our `post_enqueue` receiver before it has put the context back."""

    def test_interruption_before_the_release_is_finished_by_the_receiver_itself(self):
        task = _task("interrupted")
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=task)
            with (
                # The first thing the receiver does after finding the publish.
                mock.patch.object(instrumentor_module, "default_timer", side_effect=_Interrupt()),
                self.assertLogs(LOGGER, level="WARNING"),
                self.assertRaises(_Interrupt),
            ):
                send_post_enqueue(task)
            # No wrapper around this one: the receiver cleaned up on its way out.
            self.assert_nothing_left_open(current_span=request)

        # Outcome unknown: the span is ended, nothing is counted.
        self.only_producer_span()
        self.assertEqual(self.publish_points(), [])

    def test_release_interrupted_halfway_is_completed_without_detaching_twice(self):
        task = _task("halfway")
        release = instrumentor_module._release_publish
        passes: list[int] = []

        def interrupted_after_the_detach(open_publishes, index):
            passes.append(index)
            if len(passes) == 1:
                context_api.detach(open_publishes[index].token)
                raise _Interrupt()
            return release(open_publishes, index)

        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=task)
            with (
                mock.patch.object(instrumentor_module, "_release_publish", interrupted_after_the_detach),
                # A second `detach` with the same token is an error OpenTelemetry logs.
                self.assertNoLogs("opentelemetry.context", level="ERROR"),
                self.assertRaises(_Interrupt),
            ):
                send_post_enqueue(task)
            self.assert_nothing_left_open(current_span=request)

        self.assertEqual(len(passes), 2)

    def test_release_interrupted_right_after_the_stack_write_had_put_the_context_back_first(self):
        task = _task("interrupted")
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=task)
            with (
                mock.patch.object(instrumentor_module, "_OPEN_PUBLISHES", _InterruptAfterTheFirstWrite()),
                self.assertRaises(_Interrupt),
            ):
                send_post_enqueue(task)
            # With the entry gone, nothing could find its token again.
            self.assert_nothing_left_open(current_span=request)

        # Off the stack, so the receiver ended it, with the outcome it had.
        self.only_producer_span()
        self.assertEqual(self.publish_count(status="success"), 1)

    def test_interruption_on_a_post_enqueue_with_no_publish_of_its_own_touches_nothing(self):
        outer = _task("outer")
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=outer)
            producer = trace.get_current_span()
            with (
                # Interrupted on the first look; the second one, on the way
                # out, finds that this task never had a publish.
                mock.patch.object(instrumentor_module, "_index_of_open_publish", side_effect=[_Interrupt(), None]),
                self.assertNoLogs(LOGGER, level="WARNING"),
                self.assertRaises(_Interrupt),
            ):
                send_post_enqueue(_task("never-opened"))
            # The publish that is open belongs to another task: left as it was.
            self.assertEqual([publish.task_id for publish in _OPEN_PUBLISHES.get()], ["outer"])
            self.assertIs(trace.get_current_span(), producer)
            self.assertTrue(producer.is_recording())

            send_post_enqueue(outer)
            self.assert_nothing_left_open(current_span=request)

        self.only_producer_span()
        self.assertEqual(self.publish_count(status="success"), 1)

    def test_wrapper_restores_the_context_when_the_receiver_cannot(self):
        # Every attempt of the receiver to find its publish is interrupted, so
        # it leaves the publish open and the context attached. The call went
        # through the wrapper, which puts both back.
        with self._tracer.start_as_current_span("request") as request:
            with (
                mock.patch.object(instrumentor_module, "_index_of_open_publish", side_effect=_Interrupt()),
                self.assertLogs(LOGGER, level="WARNING"),
                self.assertRaises(_Interrupt),
            ):
                django_q.tasks.async_task("tests.fixtures.noop", sync=True)
            self.assert_nothing_left_open(current_span=request)

        self.only_producer_span()
        self.assertEqual(self.publish_points(), [])


class InterruptedAbandonTests(_PairedPublishTestCase):
    """Closing a publish without its `post_enqueue` ends a span too, and can be interrupted there."""

    def test_uninstrument_interrupted_while_ending_the_span_leaves_nothing_attached(self):
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=_task("in-flight"))
            span = _OPEN_PUBLISHES.get()[-1].span
            with (
                mock.patch.object(span, "end", side_effect=_Interrupt()),
                self.assertLogs(LOGGER, level="WARNING"),
                self.assertRaises(_Interrupt),
            ):
                self.instrumentor.uninstrument()
            # The context and the stack were put back before the span was ended.
            self.assert_nothing_left_open(current_span=request)
        span.end()


def _run_watching_lines(call, on_line):
    """
    Run `call`; `on_line(function, line)` is called before each line of the instrumentor that it reaches.

    Except before a `try:` line. CPython compiles it to a no-op that belongs
    to no handler, not even an enclosing one, and where no exception can arrive
    (they are delivered at calls, loops and function entries). One raised there
    by a trace function leaves the frame from a place it can't be left from —
    and, inside a handler, leaves the interpreter with an exception still
    marked as being handled.
    """
    source = instrumentor_module.__file__

    def watch(frame, event, _arg):
        if frame.f_code.co_filename != source:
            return None
        if event == "line" and linecache.getline(source, frame.f_lineno).strip() != "try:":
            on_line(frame.f_code.co_name, frame.f_lineno)
        return watch

    previous = sys.gettrace()
    sys.settrace(watch)
    try:
        return call()
    finally:
        # What `on_line` raises is raised in the line being watched, and makes
        # Python drop the trace function.
        sys.settrace(previous)


class _StartedSpans(SpanProcessor):
    """Remembers every span that was started, ended or not."""

    def __init__(self) -> None:
        self.spans: list = []

    def on_start(self, span, parent_context=None):
        self.spans.append(span)


class _Left(NamedTuple):
    """What one enqueue left behind."""

    raised: type[BaseException] | None
    context_is_back: bool
    # One entry per publish still on the stack: whether its span was ended.
    still_open: tuple[bool, ...]
    # PRODUCER spans that were started, are not ended and whose publish isn't
    # on the stack: nothing is left that would end them.
    never_ended: int
    # The frame of a call the wrapper guarded is still the one the receivers report to.
    guarded_call_left: bool
    producer_spans: int
    points: int
    # Every line reached, in order: (function, line, how many times so far).
    passes: tuple[tuple[str, int, int], ...]


class InterruptedAtAnyLineTests(_PairedPublishTestCase):
    """
    One enqueue, repeated with an interruption before each line of the instrumentor that it goes through.

    Before each pass over each line: a line that the enqueue reaches twice (a
    publish nested in another runs the receivers again) is interrupted the
    first time in one run and the second time in another.

    Wherever the interruption lands:

    - it reaches the caller;
    - the enqueue yields no more PRODUCER spans and histogram points than it
      does undisturbed, no span is ended twice and no token is used twice;
    - a PRODUCER span that was started is ended, unless its publish is still
      on the stack — or the interruption landed in the few lines between the
      publish leaving the stack and `span.end()`, where nothing is left to end
      it (the same goes for the span the wrapper reports a failed call with);
    - the wrapper's frame isn't left behind for the receivers to report to;
    - a caller that went through the wrapper has its context back and no
      publish left open;
    - a caller that bypasses the wrapper has its context back too, unless the
      publish is still on the stack with its span not ended — what the README
      describes for a `post_enqueue` that is lost, and which here only an
      interruption inside the `post_enqueue` receiver, before it could
      release the publish, leaves behind.
    """

    def connect_before_instrument(self):
        def refuse_boom(sender, task, **_):
            if task["func"] == "tests.fixtures.boom":
                raise ValueError("refused before the instrumentor saw the task")

        self.connect(pre_enqueue, refuse_boom)

    def setUp(self):
        super().setUp()

        def enqueue_noop_during_add(sender, task, **_):
            if task["func"] == "tests.fixtures.add":
                self.async_task_imported_before_instrument("tests.fixtures.noop", sync=False)

        # Connected after `instrument()`: it runs with the publish of `add` open.
        self.connect(pre_enqueue, enqueue_noop_during_add)
        self.started = _StartedSpans()
        self.tracer_provider.add_span_processor(self.started)
        # django-q2 logs every enqueue, and there are hundreds of them here.
        self.addCleanup(logging.disable, logging.root.manager.disable)
        logging.disable(logging.INFO)

    def enqueues(self, async_task):
        """Through the broker, never inline: the lines swept are those of the publish, not of the task run."""

        def failing():
            with _failing_dumps(ValueError("broker down")):
                async_task("tests.fixtures.noop", sync=False)

        return {
            "plain": lambda: async_task("tests.fixtures.noop", sync=False),
            "failing": failing,
            "with another nested in it": lambda: async_task("tests.fixtures.add", 1, 2, sync=False),
            "refused before our receiver": lambda: async_task("tests.fixtures.boom", sync=False),
        }

    def enqueue_interrupted_before(self, enqueue, point=None) -> _Left:
        """Run `enqueue` inside a request span, interrupted before `point`: (function, line, pass). Nowhere when None."""
        reached: collections.Counter = collections.Counter()
        passes: list[tuple[str, int, int]] = []

        def on_line(function, line):
            reached[function, line] += 1
            here = (function, line, reached[function, line])
            passes.append(here)
            if here == point:
                raise _Interrupt()

        def run():
            with self._tracer.start_as_current_span("request") as request:
                raised = None
                try:
                    _run_watching_lines(enqueue, on_line)
                except BaseException as exc:
                    raised = type(exc)
                open_publishes = _OPEN_PUBLISHES.get()
                on_the_stack = {id(publish.span) for publish in open_publishes}
                never_ended = [
                    span
                    for span in self.started.spans
                    if span.kind == trace.SpanKind.PRODUCER and span.end_time is None and id(span) not in on_the_stack
                ]
                call = instrumentor_module._GUARDED_CALL.get()
                return (
                    raised,
                    trace.get_current_span() is request,
                    tuple(publish.span.end_time is not None for publish in open_publishes),
                    len(never_ended),
                    call is not None and not call.over,
                )

        self.started.spans.clear()
        self.memory_exporter.clear()
        counted = self.publish_count()
        # In a copy of the context: what the enqueue leaves attached or open stays in the copy.
        raised, context_is_back, still_open, never_ended, guarded_call_left = contextvars.copy_context().run(run)
        # The interruption was raised by a trace function; it has to have left
        # the interpreter as an exception of its own would.
        self.assertIsNone(sys.exception(), f"interrupted before {point}: an exception is still marked as being handled")
        return _Left(
            raised=raised,
            context_is_back=context_is_back,
            still_open=still_open,
            never_ended=never_ended,
            guarded_call_left=guarded_call_left,
            producer_spans=len(self.producer_spans()),
            points=self.publish_count() - counted,
            passes=tuple(passes),
        )

    def sweep(self, async_task, is_wrong):
        """Interrupt every enqueue before every pass over every line; return the wrong cases and where a publish stayed open."""
        wrong, left_open_in, never_ended_in = [], set(), set()
        most_passes_over_a_line = 0
        with (
            self.assertLogs(LOGGER, level="WARNING") as logs,
            # Ending a span twice, and detaching with a token already used.
            self.assertNoLogs("opentelemetry.sdk.trace", level="WARNING"),
            self.assertNoLogs("opentelemetry.context", level="ERROR"),
        ):
            for name, enqueue in self.enqueues(async_task).items():
                undisturbed = self.enqueue_interrupted_before(enqueue)
                self.assertTrue(undisturbed.context_is_back, name)
                self.assertEqual(undisturbed.still_open, (), name)
                self.assertEqual(undisturbed.never_ended, 0, name)
                self.assertFalse(undisturbed.guarded_call_left, name)
                self.assertIn("_on_post_enqueue", {function for function, _line, _pass in undisturbed.passes}, name)
                for point in undisturbed.passes:
                    most_passes_over_a_line = max(most_passes_over_a_line, point[2])
                    left = self.enqueue_interrupted_before(enqueue, point)
                    if left.still_open:
                        left_open_in.add(point[0])
                    if left.never_ended:
                        never_ended_in.add(point[0])
                    if (
                        left.raised is not _Interrupt
                        or left.producer_spans > undisturbed.producer_spans
                        or left.points > undisturbed.points
                        or left.never_ended > 1
                        or left.guarded_call_left
                        or is_wrong(left)
                    ):
                        wrong.append((name, point, left._replace(passes=())))
        # The warning of a publish closed without its outcome, and nothing worse.
        self.assertEqual({record.levelname for record in logs.records}, {"WARNING"})
        # The nested enqueue went through the receivers a second time.
        self.assertGreater(most_passes_over_a_line, 1)
        return wrong, left_open_in, never_ended_in

    def test_caller_that_goes_through_the_wrapper_is_left_with_nothing(self):
        self.assertTrue(hasattr(django_q.tasks.async_task, "__wrapped__"))

        wrong, left_open_in, never_ended_in = self.sweep(
            django_q.tasks.async_task,
            is_wrong=lambda left: not left.context_is_back or left.still_open,
        )

        self.assertEqual(wrong, [])
        self.assertEqual(left_open_in, set())
        # Where an interruption costs a span that was started: on the way from
        # the publish leaving the stack to `span.end()`, and inside the report
        # of the call that failed before `pre_enqueue`. Nowhere else.
        self.assertEqual(
            never_ended_in,
            {
                "_on_post_enqueue",
                "_end_publish",
                "_end_span",
                "_report_failure_before_pre_enqueue",
                "_set_messaging_basics",
            },
        )

    def test_caller_that_bypasses_the_wrapper_is_left_with_the_documented_case_only(self):
        def is_wrong(left):
            if left.still_open:
                # One publish, not ended: still open, as if its `post_enqueue` were lost.
                return left.still_open != (False,)
            return not left.context_is_back

        wrong, left_open_in, never_ended_in = self.sweep(self.async_task_imported_before_instrument, is_wrong)

        self.assertEqual(wrong, [])
        self.assertEqual(left_open_in, {"_on_post_enqueue"})
        # As for the other caller, less the wrapper's report, which this one never gets.
        self.assertEqual(never_ended_in, {"_on_post_enqueue", "_end_publish", "_end_span"})


class _ContextObserver:
    """A second observer of the pair: attaches a context of its own on `pre_enqueue`, detaches it on `post_enqueue`."""

    def __init__(self) -> None:
        self._tokens: dict[int, object] = {}

    def attach(self, sender, task, **_):
        self._tokens[id(task)] = context_api.attach(context_api.set_value("observer", "attached"))

    def detach(self, sender, task, **_):
        token = self._tokens.pop(id(task), None)
        if token is not None:
            context_api.detach(token)


class ContextObserverConnectedBeforeInstrumentTests(_PairedPublishTestCase):
    """Receivers run in connection order on both signals; ours sit inside the ones connected before `instrument()`."""

    def connect_before_instrument(self):
        observer = _ContextObserver()
        self.connect(pre_enqueue, observer.attach)
        self.connect(django_q.signals.post_enqueue, observer.detach)

    def test_both_brackets_unwind_whichever_reference_the_caller_holds(self):
        with self._tracer.start_as_current_span("request") as request:
            for async_task in (self.async_task_imported_before_instrument, django_q.tasks.async_task):
                async_task("tests.fixtures.noop", sync=True)
                # attach(observer), attach(ours) ... detach(ours), detach(observer).
                self.assert_nothing_left_open(current_span=request)
                self.assertIsNone(context_api.get_value("observer"))

        self.assertEqual(len(self.producer_spans()), 2)
        self.assertEqual(self.publish_count(status="success"), 2)


class ContextObserverConnectedAfterInstrumentTests(_PairedPublishTestCase):
    """An observer connected after `instrument()` runs after ours on both signals, so the two brackets cross."""

    def setUp(self):
        super().setUp()
        observer = _ContextObserver()
        self.connect(pre_enqueue, observer.attach)
        self.connect(django_q.signals.post_enqueue, observer.detach)

    def test_wrapper_puts_the_context_back_when_the_call_ends(self):
        with self._tracer.start_as_current_span("request") as request:
            django_q.tasks.async_task("tests.fixtures.noop", sync=True)
            self.assert_nothing_left_open(current_span=request)
            self.assertIsNone(context_api.get_value("observer"))

        self.only_producer_span()
        self.assertEqual(self.publish_count(status="success"), 1)

    def test_without_the_wrapper_the_observer_brings_the_ended_span_back(self):
        # The limit of this arrangement, documented in the README: the
        # observer's token restores the context it replaced — ours — after we
        # have left it. Nothing runs after the observer for a caller that
        # bypasses the wrapper; the scope around the call undoes it.
        with self._tracer.start_as_current_span("request") as request:
            self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)
            producer = self.only_producer_span()
            self.assertEqual(trace.get_current_span().get_span_context().span_id, producer.context.span_id)
            self.assertEqual(_OPEN_PUBLISHES.get(), ())
        self.assertIsNot(trace.get_current_span(), request)
        self.assertIs(trace.get_current_span(), trace.INVALID_SPAN)
        self.assertEqual(self.publish_count(status="success"), 1)


class _Payload:
    """Something a weak reference can watch."""


class TaskReferenceTests(_PairedPublishTestCase):
    """An open publish holds the task dict, to pair by identity, and lets go of it when it leaves the stack."""

    def _open_a_publish_with_a_watched_argument(self):
        payload = _Payload()
        task = _task("watched", args=(payload,))
        # The handler itself, not the signal: the emulated provider remembers
        # the tasks it sees on `pre_enqueue`.
        self.instrumentor._on_pre_enqueue_open_publish(sender="django_q", task=task)
        return task, weakref.ref(payload)

    def test_closed_publish_releases_the_task_even_for_a_copy_of_the_context(self):
        task, watcher = self._open_a_publish_with_a_watched_argument()
        # Taken while the publish is open: it keeps the stack as it is now.
        snapshot = contextvars.copy_context()

        self.instrumentor._on_post_enqueue(sender="django_q", task=task, exc_info=None)
        del task
        gc.collect()

        self.assertEqual(len(snapshot.run(_OPEN_PUBLISHES.get)), 1)
        self.assertIsNone(watcher())
        self.assert_nothing_left_open()

    def test_publish_that_lost_its_post_enqueue_holds_the_task_until_it_is_closed(self):
        task, watcher = self._open_a_publish_with_a_watched_argument()
        del task
        gc.collect()
        # The price of pairing by the object: documented in the README.
        self.assertIsNotNone(watcher())

        with self.assertLogs(LOGGER, level="WARNING"):
            self.instrumentor._abandon_open_publishes(0, restore_context=True)
        gc.collect()

        self.assertIsNone(watcher())
        self.assert_nothing_left_open()

    def test_abandoned_publish_releases_the_task_even_for_a_copy_of_the_context(self):
        task, watcher = self._open_a_publish_with_a_watched_argument()
        snapshot = contextvars.copy_context()
        del task

        with self.assertLogs(LOGGER, level="WARNING"):
            self.instrumentor._abandon_open_publishes(0, restore_context=True)
        gc.collect()

        self.assertEqual(len(snapshot.run(_OPEN_PUBLISHES.get)), 1)
        self.assertIsNone(watcher())

    def test_publish_abandoned_above_a_closed_one_releases_its_task_too(self):
        outer = _task("outer")
        self.instrumentor._on_pre_enqueue_open_publish(sender="django_q", task=outer)
        inner, watcher = self._open_a_publish_with_a_watched_argument()
        snapshot = contextvars.copy_context()
        del inner

        with self.assertLogs(LOGGER, level="WARNING"):
            self.instrumentor._on_post_enqueue(sender="django_q", task=outer, exc_info=None)
        gc.collect()

        self.assertEqual(len(snapshot.run(_OPEN_PUBLISHES.get)), 2)
        self.assertIsNone(watcher())
        self.assert_nothing_left_open()

    def test_post_enqueue_without_a_task_matches_nothing_in_a_copied_stack(self):
        task = _task("copied")
        pre_enqueue.send(sender="django_q", task=task)
        snapshot = contextvars.copy_context()
        send_post_enqueue(task)

        # In the copy the entry is still on the stack, with its task dropped.
        with self.assertNoLogs(LOGGER, level="WARNING"):
            snapshot.run(self.instrumentor._on_post_enqueue, sender="django_q", task=None, exc_info=None)

        self.assertEqual(len(self.producer_spans()), 1)
        self.assertEqual(self.publish_count(status="success"), 1)


class AbandonedContextTests(_PairedPublishTestCase):
    """Closing a publish without its `post_enqueue` must not move a context that has moved on."""

    def test_context_rewound_by_an_enclosing_scope_is_left_alone(self):
        # The request scope ends while the publish is still open (its closing
        # signal was lost): the context is already back where it started, and
        # detaching the publish's token now would bring the request span back.
        lost = _task("lost")
        with self._tracer.start_as_current_span("request"):
            pre_enqueue.send(sender="django_q", task=lost)
        self.assertIs(trace.get_current_span(), trace.INVALID_SPAN)

        with self.assertLogs(LOGGER, level="WARNING"):
            self.instrumentor._abandon_open_publishes(0, restore_context=True)

        self.assertIs(trace.get_current_span(), trace.INVALID_SPAN)
        self.assertEqual(len(self.producer_spans()), 1)
        self.assertEqual(_OPEN_PUBLISHES.get(), ())

    def test_two_lost_publishes_end_innermost_first_and_the_context_goes_all_the_way_back(self):
        with self._tracer.start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=_task("outer"))
            pre_enqueue.send(sender="django_q", task=_task("inner", func="tests.fixtures.add"))

            with self.assertLogs(LOGGER, level="WARNING"):
                self.instrumentor._abandon_open_publishes(0, restore_context=True)

            self.assert_nothing_left_open(current_span=request)

        # In the order they ended.
        self.assertEqual(
            [span.name for span in self.producer_spans()],
            ["async_task/tests.fixtures.add", "async_task/tests.fixtures.noop"],
        )

    def test_scope_still_open_on_top_is_left_alone(self):
        pre_enqueue.send(sender="django_q", task=_task("lost"))
        with self._tracer.start_as_current_span("still-open") as still_open:
            with self.assertLogs(LOGGER, level="WARNING"):
                self.instrumentor._abandon_open_publishes(0, restore_context=True)
            # Detaching here would have dropped the scope that is still open.
            self.assertIs(trace.get_current_span(), still_open)
        # What can't be helped: leaving that scope puts back the context it
        # replaced, the publish's, with its span already ended.
        self.assertFalse(trace.get_current_span().is_recording())
        self.assertEqual(len(self.producer_spans()), 1)
        self.assertEqual(_OPEN_PUBLISHES.get(), ())

    def test_failure_while_closing_one_does_not_stop_the_others_nor_raise(self):
        first, second = _task("first"), _task("second")
        pre_enqueue.send(sender="django_q", task=first)
        pre_enqueue.send(sender="django_q", task=second)
        innermost = _OPEN_PUBLISHES.get()[-1]

        with (
            mock.patch.object(innermost.span, "end", side_effect=RuntimeError("exporter broke")),
            self.assertLogs(LOGGER, level="WARNING"),
        ):
            self.instrumentor._abandon_open_publishes(0, restore_context=True)

        self.assertEqual([s.attributes["messaging.message.id"] for s in self.producer_spans()], ["first"])
        self.assertEqual(_OPEN_PUBLISHES.get(), ())
        innermost.span.end()


class ContextIsolationTests(_PairedPublishTestCase):
    """Open publishes belong to the context that opened them."""

    def test_threads_publishing_at_the_same_time_pair_their_own_signals(self):
        both_open = threading.Barrier(2, timeout=5)
        parents: dict[str, int] = {}
        failures: list[BaseException] = []

        def publish(name: str):
            try:
                with self._tracer.start_as_current_span(f"request-{name}") as request:
                    parents[name] = request.get_span_context().span_id
                    task = _task(name, func=f"tests.fixtures.{name}")
                    pre_enqueue.send(sender="django_q", task=task)
                    # Both publishes are open now; each thread closes its own.
                    both_open.wait()
                    self.assertEqual([publish.task_id for publish in _OPEN_PUBLISHES.get()], [name])
                    send_post_enqueue(task)
                    self.assertEqual(_OPEN_PUBLISHES.get(), ())
                    self.assertIs(trace.get_current_span(), request)
            except BaseException as exc:
                failures.append(exc)
                both_open.abort()

        threads = [threading.Thread(target=publish, args=(name,)) for name in ("add", "noop")]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(failures, [])
        for name in ("add", "noop"):
            producer = next(s for s in self.producer_spans() if s.name == f"async_task/tests.fixtures.{name}")
            self.assertEqual(producer.parent.span_id, parents[name])
            self.assertEqual(self.publish_count(**{"django_q2.func": f"tests.fixtures.{name}"}), 1)
        self.assert_nothing_left_open()

    def test_context_copied_during_a_publish_still_pairs_its_own(self):
        # A copy taken mid-publish (a thread or an asyncio task started from an
        # inline task) carries the open publish along; it must still pair the
        # publishes it makes itself, after the original has been closed.
        outer = _task("outer")
        pre_enqueue.send(sender="django_q", task=outer)
        copied = contextvars.copy_context()
        send_post_enqueue(outer)
        self.assert_nothing_left_open()

        def publish_in_the_copy():
            task = _task("in-copy", func="tests.fixtures.add")
            pre_enqueue.send(sender="django_q", task=task)
            send_post_enqueue(task)
            return [publish.task_id for publish in _OPEN_PUBLISHES.get()]

        self.assertEqual(copied.run(publish_in_the_copy), ["outer"])
        self.assertEqual(len(self.producer_spans()), 2)
        self.assertEqual(self.publish_count(**{"django_q2.func": "tests.fixtures.add"}), 1)
        self.assert_nothing_left_open()


class UnsampledPublishTests(ProviderWithPostEnqueue, TestBase, TestCase):
    """A span that records nothing still pairs, propagates and is timed."""

    def _publish(self, tracer_provider):
        _start_from_an_empty_context(self)
        seen: dict = {}

        def remember(sender, task, **_):
            seen.update(task)

        instrumentor = DjangoQ2Instrumentor()
        instrumentor.instrument(tracer_provider=tracer_provider, meter_provider=self.meter_provider)
        django_q.signals.post_enqueue.connect(remember, weak=False)
        try:
            django_q.tasks.async_task("tests.fixtures.noop", sync=True)
        finally:
            django_q.signals.post_enqueue.disconnect(remember)
            instrumentor.uninstrument()
        self.assertEqual(_OPEN_PUBLISHES.get(), ())
        self.assertIs(trace.get_current_span(), trace.INVALID_SPAN)
        metrics = [m for m in self.get_sorted_metrics(SCOPE) if m.name == _PUBLISH_DURATION_METRIC]
        self.assertEqual(sum(point.count for metric in metrics for point in metric.data.data_points), 1)
        return seen

    def test_sampled_out_span(self):
        task = self._publish(TracerProvider(sampler=ALWAYS_OFF))

        # The decision travels to the worker: a traceparent with the sampled bit off.
        trace_flags = int(task[OTEL_CARRIER_KEY]["traceparent"].rsplit("-", 1)[1], 16)
        self.assertEqual(trace_flags & trace.TraceFlags.SAMPLED, 0)
        self.assertEqual(self.memory_exporter.get_finished_spans(), ())

    def test_no_sdk_at_all(self):
        task = self._publish(trace.NoOpTracerProvider())

        self.assertNotIn("traceparent", task[OTEL_CARRIER_KEY])


class LifecycleTests(ProviderWithPostEnqueue, TestBase, TestCase):
    """instrument() / uninstrument() with the signal pair."""

    def tearDown(self):
        # Here and not in a cleanup: cleanups run after `tearDown`, when the
        # provider has already been put back as it was.
        DjangoQ2Instrumentor().uninstrument()
        super().tearDown()

    def _instrumented(self):
        _start_from_an_empty_context(self)
        instrumentor = DjangoQ2Instrumentor()
        instrumentor.instrument(tracer_provider=self.tracer_provider)
        return instrumentor

    def _producer_spans(self):
        return [s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.PRODUCER]

    def test_uninstrument_disconnects_both_signals_and_unwraps(self):
        provider_async_task = django_q.tasks.async_task
        instrumentor = self._instrumented()
        instrumentor.uninstrument()

        self.assertFalse(instrumentor._enqueue_signals_connected)
        self.assertIs(django_q.tasks.async_task, provider_async_task)
        # `disconnect` says whether there was anything to disconnect.
        self.assertFalse(pre_enqueue.disconnect(instrumentor._on_pre_enqueue_open_publish))
        self.assertFalse(django_q.signals.post_enqueue.disconnect(instrumentor._on_post_enqueue))
        task = _task("after-uninstrument")
        pre_enqueue.send(sender="django_q", task=task)
        send_post_enqueue(task)
        django_q.tasks.async_task("tests.fixtures.noop", sync=True)

        self.assertEqual(self._producer_spans(), [])
        self.assertNotIn(OTEL_CARRIER_KEY, task)
        self.assertEqual(_OPEN_PUBLISHES.get(), ())

    def test_uninstrument_tolerates_a_provider_that_no_longer_exposes_the_signal(self):
        instrumentor = self._instrumented()
        post_enqueue = django_q.signals.post_enqueue
        # The receiver this teardown couldn't reach.
        self.addCleanup(post_enqueue.disconnect, instrumentor._on_post_enqueue)

        with mock.patch.dict(vars(django_q.signals)):
            del django_q.signals.post_enqueue
            instrumentor.uninstrument()

        self.assertFalse(instrumentor._enqueue_signals_connected)
        self.assertFalse(pre_enqueue.disconnect(instrumentor._on_pre_enqueue_open_publish))
        self.assertEqual(_OPEN_PUBLISHES.get(), ())

    def test_uninstrument_closes_a_publish_that_is_open(self):
        instrumentor = self._instrumented()
        with self.tracer_provider.get_tracer(__name__).start_as_current_span("request") as request:
            pre_enqueue.send(sender="django_q", task=_task("in-flight"))

            with self.assertLogs(LOGGER, level="WARNING"):
                instrumentor.uninstrument()

            self.assertEqual(_OPEN_PUBLISHES.get(), ())
            self.assertIs(trace.get_current_span(), request)
        self.assertEqual(len(self._producer_spans()), 1)

    def test_uninstrument_cannot_reach_a_publish_open_in_another_thread(self):
        # A limit the README states: a ContextVar is only visible from its own
        # context, and no wrapper surrounds this publish to close it later.
        instrumentor = self._instrumented()
        opened, torn_down = threading.Event(), threading.Event()
        left_open: list[int] = []

        def publish_in_another_thread():
            pre_enqueue.send(sender="django_q", task=_task("other-thread"))
            opened.set()
            torn_down.wait(5)
            left_open.append(len(_OPEN_PUBLISHES.get()))
            for publish in _OPEN_PUBLISHES.get():
                publish.span.end()

        thread = threading.Thread(target=publish_in_another_thread)
        thread.start()
        self.assertTrue(opened.wait(5))
        instrumentor.uninstrument()
        torn_down.set()
        thread.join(5)

        self.assertEqual(left_open, [1])
        self.assertEqual(_OPEN_PUBLISHES.get(), ())

    def test_mode_is_settled_before_the_wrapper_can_be_called(self):
        # A call that found the wrapper installed while the signals were not
        # yet connected would be timed by the wrapper and, once they connect
        # mid-call, by the signals too.
        _start_from_an_empty_context(self)
        instrumentor = DjangoQ2Instrumentor()
        install_wrapper = instrumentor_module.wrap_function_wrapper
        seen: dict = {}

        def install_and_enqueue(module, name, wrapper):
            seen["mode_settled"] = instrumentor._enqueue_signals_connected
            install_wrapper(module, name, wrapper)
            django_q.tasks.async_task("tests.fixtures.noop", sync=True)

        with mock.patch.object(instrumentor_module, "wrap_function_wrapper", install_and_enqueue):
            instrumentor.instrument(tracer_provider=self.tracer_provider)

        self.assertEqual(seen, {"mode_settled": True})
        self.assertEqual(len(self._producer_spans()), 1)
        self.assertEqual(_OPEN_PUBLISHES.get(), ())

    def test_publish_made_while_the_receivers_are_connected_or_disconnected_is_not_left_open(self):
        # Another thread publishes right after each of the two receivers is
        # connected, and right after each is disconnected. Whichever of them is
        # missing at that instant, it must not be the one that closes.
        _start_from_an_empty_context(self)
        instrumentor = DjangoQ2Instrumentor()
        receivers = (instrumentor._on_pre_enqueue_open_publish, instrumentor._on_post_enqueue)
        left_open: list[int] = []

        def publish():
            task = _task("concurrent")
            pre_enqueue.send(sender="django_q", task=task)
            send_post_enqueue(task)
            left_open.append(len(_OPEN_PUBLISHES.get()))
            for unclosed in _OPEN_PUBLISHES.get():
                unclosed.span.end()

        def then_publish_from_another_thread(change):
            def changed(signal, receiver=None, *args, **kwargs):
                result = change(signal, receiver, *args, **kwargs)
                if receiver in receivers:
                    thread = threading.Thread(target=publish)
                    thread.start()
                    thread.join(5)
                return result

            return changed

        with (
            mock.patch.object(Signal, "connect", then_publish_from_another_thread(Signal.connect)),
            mock.patch.object(Signal, "disconnect", then_publish_from_another_thread(Signal.disconnect)),
        ):
            instrumentor.instrument(tracer_provider=self.tracer_provider)
            instrumentor.uninstrument()

        self.assertEqual(left_open, [0, 0, 0, 0])
        # The one made with both receivers connected.
        self.assertEqual(len(self._producer_spans()), 1)

    def test_reinstrumenting_after_uninstrument_works(self):
        instrumentor = self._instrumented()
        instrumentor.uninstrument()
        instrumentor.instrument(tracer_provider=self.tracer_provider)

        django_q.tasks.async_task("tests.fixtures.noop", sync=True)

        self.assertEqual(len(self._producer_spans()), 1)

    def test_calling_instrument_twice_does_not_double_the_span(self):
        instrumentor = self._instrumented()
        instrumentor.instrument(tracer_provider=self.tracer_provider)

        django_q.tasks.async_task("tests.fixtures.noop", sync=True)

        self.assertEqual(len(self._producer_spans()), 1)

    def test_constructing_the_instrumentor_again_keeps_the_live_state(self):
        # `BaseInstrumentor` is a singleton whose `__init__` runs on every
        # `DjangoQ2Instrumentor()`. Resetting there would forget that the
        # signals are connected, and `uninstrument()` would leave them so.
        instrumentor = self._instrumented()

        again = DjangoQ2Instrumentor()

        self.assertIs(again, instrumentor)
        self.assertTrue(again._enqueue_signals_connected)
        self.assertEqual(again._broker_type, "orm")

        DjangoQ2Instrumentor().uninstrument()
        task = _task("after-teardown")
        pre_enqueue.send(sender="django_q", task=task)
        send_post_enqueue(task)
        self.assertEqual(self._producer_spans(), [])
        self.assertEqual(_OPEN_PUBLISHES.get(), ())


class FirstInstrumentWithoutPostEnqueueTests(ProviderWithoutPostEnqueue, TestBase, TestCase):
    """An instrumentor that has never seen `post_enqueue` starts on the wrapper path, not only one that came back to it."""

    def test_publish_is_timed_by_the_wrapper(self):
        _start_from_an_empty_context(self)
        # `DjangoQ2Instrumentor()` hands out one object per process, and the
        # suite has used it by now: build another, as a new process would.
        with mock.patch.object(DjangoQ2Instrumentor, "_instance", None):
            instrumentor = DjangoQ2Instrumentor()
            instrumentor.instrument(tracer_provider=self.tracer_provider, meter_provider=self.meter_provider)
            try:
                with _slow_dumps():
                    django_q.tasks.async_task("tests.fixtures.noop", sync=True)
            finally:
                instrumentor.uninstrument()

        (producer,) = [s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.PRODUCER]
        self.assertGreaterEqual(_seconds(producer), SLOW_SECONDS)
        metrics = [m for m in self.get_sorted_metrics(SCOPE) if m.name == _PUBLISH_DURATION_METRIC]
        self.assertEqual(sum(point.count for metric in metrics for point in metric.data.data_points), 1)


class StableNamesTests(TestCase):
    """Names that code outside this package imports; renaming one breaks it silently."""

    def test_constants_keep_their_names_and_values(self):
        self.assertEqual(OTEL_CARRIER_KEY, "otel_carrier")
        self.assertEqual(_TIMEOUT_STASH_KEY, "_otel_timeout")
        self.assertEqual(_PUBLISH_DURATION_METRIC, "django_q2.publish.duration")
        self.assertEqual(_TASK_DURATION_METRIC, "django_q2.task.duration")


class WithoutPostEnqueueTests(ProviderWithoutPostEnqueue, TestBase, TestCase):
    """No `post_enqueue` (upstream django-q2, older fork releases): the wrapper path, as it was."""

    def setUp(self):
        super().setUp()
        _start_from_an_empty_context(self)
        self.async_task_imported_before_instrument = django_q.tasks.async_task
        self.instrumentor = DjangoQ2Instrumentor()
        self.instrumentor.instrument(tracer_provider=self.tracer_provider, meter_provider=self.meter_provider)

    def tearDown(self):
        self.instrumentor.uninstrument()
        super().tearDown()

    def _publish_points(self):
        metrics = [m for m in self.get_sorted_metrics(SCOPE) if m.name == _PUBLISH_DURATION_METRIC]
        return [point for metric in metrics for point in metric.data.data_points]

    def test_instrument_keeps_the_wrapper_path(self):
        self.assertFalse(self.instrumentor._enqueue_signals_connected)
        self.assertTrue(hasattr(django_q.tasks.async_task, "__wrapped__"))

    def test_wrapped_call_is_timed_by_the_wrapper(self):
        with _slow_dumps():
            django_q.tasks.async_task("tests.fixtures.noop", sync=True)

        producer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.PRODUCER)
        self.assertGreaterEqual(_seconds(producer), SLOW_SECONDS)
        self.assertEqual(sum(point.count for point in self._publish_points()), 1)
        self.assertEqual(_OPEN_PUBLISHES.get(), ())

    def test_reference_taken_before_instrument_keeps_the_fallback_span(self):
        # The limitation `post_enqueue` lifts: the span ends inside the
        # `pre_enqueue` handler and nothing records the histogram.
        with _slow_dumps():
            self.async_task_imported_before_instrument("tests.fixtures.noop", sync=True)

        producers = [s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.PRODUCER]
        self.assertEqual(len(producers), 1)
        self.assertLess(_seconds(producers[0]), SLOW_SECONDS)
        self.assertEqual(producers[0].attributes["messaging.destination.name"], "default")
        self.assertEqual(self._publish_points(), [])
        self.assertEqual(_OPEN_PUBLISHES.get(), ())

from __future__ import annotations

import sys
from unittest import mock

from django_q.signals import post_execute_in_worker, pre_execute
from opentelemetry import baggage, trace
from opentelemetry.test.test_base import TestBase
from opentelemetry.trace.status import StatusCode

from opentelemetry_instrumentation_django_q2 import DjangoQ2Instrumentor
from opentelemetry_instrumentation_django_q2.utils import (
    OTEL_CARRIER_KEY,
    retrieve_task_context,
)


def _carrier_from(trace_id: int, span_id: int, sampled: bool = True) -> dict[str, str]:
    flags = "01" if sampled else "00"
    return {"traceparent": f"00-{format(trace_id, '032x')}-{format(span_id, '016x')}-{flags}"}


class PreExecuteConsumerStartTests(TestBase):
    def setUp(self):
        super().setUp()
        self.instrumentor = DjangoQ2Instrumentor()
        self.instrumentor.instrument(tracer_provider=self.tracer_provider)

    def tearDown(self):
        self.instrumentor.uninstrument()
        super().tearDown()

    def _build_task(self, **overrides):
        task = {
            "id": "task-id-xyz",
            "name": "demo",
            "func": "tests.fixtures.noop",
            "args": (),
            "kwargs": {},
            "cluster": "test-cluster",
            OTEL_CARRIER_KEY: _carrier_from(0x11112222333344445555666677778888, 0xAAAABBBBCCCCDDDD),
        }
        task.update(overrides)
        return task

    def test_pre_execute_starts_consumer_span_as_child_of_carrier(self):
        from opentelemetry import context as context_api

        task = self._build_task()

        pre_execute.send(sender="django_q", func=lambda: None, task=task)

        # Span hasn't ended yet — inspect via the stored context.
        ctx = retrieve_task_context(task["id"])
        self.assertIsNotNone(ctx)
        span, activation, token = ctx
        self.assertEqual(span.kind, trace.SpanKind.CONSUMER)
        parent = span.parent
        self.assertIsNotNone(parent)
        self.assertEqual(parent.trace_id, 0x11112222333344445555666677778888)
        self.assertEqual(parent.span_id, 0xAAAABBBBCCCCDDDD)
        activation.__exit__(None, None, None)
        if token is not None:
            context_api.detach(token)

    def test_pre_execute_sets_messaging_attributes(self):
        task = self._build_task(group="reports")

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        spans = self.memory_exporter.get_finished_spans()
        span = next(s for s in spans if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(span.attributes["messaging.message.id"], "task-id-xyz")
        self.assertEqual(span.attributes["messaging.system"], "django_q2")
        self.assertEqual(span.attributes["messaging.destination.name"], "test-cluster")
        self.assertEqual(span.attributes["messaging.operation.type"], "process")
        # The legacy `messaging.operation` key was deprecated by semconv
        # in favour of `messaging.operation.type`. We don't emit it, and we guard
        # against a regression that quietly reintroduces it (it would show up as
        # duplicate data on dashboards that key on operation type).
        self.assertNotIn("messaging.operation", span.attributes)
        self.assertEqual(span.attributes["django_q2.task.name"], "demo")
        self.assertEqual(span.attributes["django_q2.group"], "reports")
        self.assertEqual(span.attributes["messaging.message.conversation_id"], "reports")
        self.assertEqual(span.attributes["django_q2.func"], "tests.fixtures.noop")

    def test_destination_is_the_cluster_of_the_task(self):
        # Not the configured one, which is `test-cluster`.
        task = self._build_task(cluster="another-cluster")

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        (consumer,) = self.memory_exporter.get_finished_spans()
        self.assertEqual(consumer.attributes["messaging.destination.name"], "another-cluster")

    def test_destination_is_the_configured_cluster_when_the_task_names_none(self):
        # Sync mode: the pusher, which stamps the cluster, isn't there.
        task = self._build_task()
        del task["cluster"]

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        (consumer,) = self.memory_exporter.get_finished_spans()
        self.assertEqual(consumer.attributes["messaging.destination.name"], "test-cluster")

    def test_task_runs_with_the_baggage_of_the_caller(self):
        task = self._build_task()
        task[OTEL_CARRIER_KEY]["baggage"] = "tenant=acme"

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        self.assertEqual(baggage.get_baggage("tenant"), "acme")

        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})
        self.assertIsNone(baggage.get_baggage("tenant"))

    def test_pre_execute_omits_conversation_id_when_no_group(self):
        task = self._build_task()  # no group override

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertNotIn("messaging.message.conversation_id", consumer.attributes)
        self.assertNotIn("django_q2.group", consumer.attributes)

    def test_pre_execute_sets_extra_attribute_pack(self):
        def some_callable():
            pass

        task = self._build_task(
            cached=True,
            sync=True,
            ack_failure=True,
            hook="tasks.callback",
            iter_count=3,
            chain=["task_b", "task_c", "task_d"],
        )
        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertIs(consumer.attributes["django_q2.cached"], True)
        self.assertIs(consumer.attributes["django_q2.sync"], True)
        self.assertIs(consumer.attributes["django_q2.ack_failure"], True)
        self.assertEqual(consumer.attributes["django_q2.hook"], "tasks.callback")
        self.assertEqual(consumer.attributes["django_q2.iter_count"], 3)
        self.assertEqual(consumer.attributes["django_q2.chain_length"], 3)

        # And a callable `hook` is intentionally NOT recorded — the repr leaks a
        # memory address that's useless for filtering.
        task_callable = self._build_task(id="task-id-callable-hook", hook=some_callable)
        pre_execute.send(sender="django_q", func=lambda: None, task=task_callable)
        post_execute_in_worker.send(
            sender="django_q",
            func=None,
            task={**task_callable, "success": True, "result": None},
        )
        consumer_b = next(
            s
            for s in self.memory_exporter.get_finished_spans()
            if s.kind == trace.SpanKind.CONSUMER and s.attributes.get("messaging.message.id") == "task-id-callable-hook"
        )
        self.assertNotIn("django_q2.hook", consumer_b.attributes)

    def test_pre_execute_omits_extra_attribute_pack_when_absent(self):
        task = self._build_task()
        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        for key in (
            "django_q2.cached",
            "django_q2.sync",
            "django_q2.ack_failure",
            "django_q2.hook",
            "django_q2.iter_count",
            "django_q2.chain_length",
            "django_q2.attempt",
        ):
            self.assertNotIn(key, consumer.attributes)
        # `django_q2.timeout` is the exception in this pack: even with a minimal task,
        # the consumer side falls back to Conf.TIMEOUT — the testapp settings declare
        # `"timeout": 60`, so the attribute IS present despite no task["timeout"].
        self.assertEqual(consumer.attributes["django_q2.timeout"], 60)

    def test_pre_execute_stamps_attempt_attribute_when_present(self):
        # `django_q/pusher.py` stamps the next-attempt number onto
        # the task dict before pre_execute fires. The handler reads it
        # verbatim — including N >= 2 on re-deliveries, which is the whole
        # reason this attribute exists.
        task = self._build_task(attempt=3)
        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.attributes["django_q2.attempt"], 3)

    def test_pre_execute_stamps_attempt_one_on_first_delivery(self):
        # Don't gate on `>1`: stamping on attempt 1 too lets dashboards filter
        # "attempt > 1" themselves AND keeps "field absent" a clean sync-mode
        # signal (the task never went through the broker).
        task = self._build_task(attempt=1)
        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.attributes["django_q2.attempt"], 1)

    def test_pre_execute_omits_attempt_when_absent(self):
        # Sync mode bypasses the pusher, which is what stamps the field.
        task = self._build_task()
        self.assertNotIn("attempt", task)

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertNotIn("django_q2.attempt", consumer.attributes)

    def test_pre_execute_ignores_non_positive_attempt(self):
        # `attempt=0` should never reach us (the pusher always stamps >= 1), but
        # the `_is_positive_int` guard turns a defensive accident into "attribute
        # not stamped" — the safer side. Same shape as the `timeout` defenses.
        for bad in (0, -1, True, False, None, "1"):
            with self.subTest(bad=bad):
                task = self._build_task(id=f"task-id-attempt-{bad}", attempt=bad)
                pre_execute.send(sender="django_q", func=lambda: None, task=task)
                post_execute_in_worker.send(
                    sender="django_q", func=None, task={**task, "success": True, "result": None}
                )

                spans = self.memory_exporter.get_finished_spans()
                consumer = next(
                    s
                    for s in spans
                    if s.kind == trace.SpanKind.CONSUMER and s.attributes.get("messaging.message.id") == task["id"]
                )
                self.assertNotIn("django_q2.attempt", consumer.attributes)

    def test_pre_execute_sets_broker_type(self):
        task = self._build_task()
        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.attributes["django_q2.broker.type"], "orm")

    def test_pre_execute_prefers_task_timeout_over_conf_fallback(self):
        # When the caller passed `timeout=N` on the task, that's the budget the
        # Sentinel will enforce for THIS task — even if Conf.TIMEOUT differs.
        # (Tests can still pass `timeout=` directly because they simulate
        # pre_execute manually; the real worker would have popped task["timeout"]
        # by this point — see the `_otel_timeout` stash test for that scenario.)
        task = self._build_task(timeout=120)
        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.attributes["django_q2.timeout"], 120)

    def test_pre_execute_recovers_caller_timeout_from_stash_after_worker_popped_it(self):
        # In production django-q2's worker.py pops `task["timeout"]` before
        # firing pre_execute (uses it to set the Sentinel kill alarm). This test
        # mirrors that reality: the live key is gone, but the producer-side
        # `_otel_timeout` stash carries the caller's value through, and we read
        # it instead of falling back to Conf.TIMEOUT (which would be wrong here
        # — Conf.TIMEOUT is the cluster default, NOT the per-task override).
        task = self._build_task(_otel_timeout=120)
        # `task["timeout"]` is intentionally absent — that's what the worker leaves.
        self.assertNotIn("timeout", task)

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.attributes["django_q2.timeout"], 120)

    def test_pre_execute_uses_conf_timeout_when_task_lacks_one(self):
        # No task["timeout"] ⇒ stamp the worker's configured budget (testapp = 60).
        task = self._build_task()
        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.attributes["django_q2.timeout"], 60)

    def test_pre_execute_skips_timeout_when_neither_task_nor_conf_has_one(self):
        # Production case where the user never sets `Q_CLUSTER["timeout"]`: django-q2
        # leaves Conf.TIMEOUT as None. The attribute must be absent — stamping `null`
        # or `0` would mislead "duration ≥ timeout" alerting queries.
        task = self._build_task()
        with mock.patch(
            "opentelemetry_instrumentation_django_q2.instrumentor._read_configured_timeout",
            return_value=None,
        ):
            pre_execute.send(sender="django_q", func=lambda: None, task=task)
            post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertNotIn("django_q2.timeout", consumer.attributes)

    def test_pre_execute_skips_timeout_when_task_value_is_zero_and_no_fallback(self):
        # `timeout=0` on the task is not a real budget. If Conf has no positive
        # timeout either, the attribute is absent (we don't pick up the 0).
        task = self._build_task(timeout=0)
        with mock.patch(
            "opentelemetry_instrumentation_django_q2.instrumentor._read_configured_timeout",
            return_value=None,
        ):
            pre_execute.send(sender="django_q", func=lambda: None, task=task)
            post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertNotIn("django_q2.timeout", consumer.attributes)

    def test_pre_execute_consumer_span_is_current_during_execution(self):
        from opentelemetry import context as context_api

        task = self._build_task()
        observed: list[int] = []

        def fake_func():
            observed.append(trace.get_current_span().get_span_context().span_id)

        pre_execute.send(sender="django_q", func=fake_func, task=task)
        fake_func()
        ctx = retrieve_task_context(task["id"])
        span, activation, token = ctx
        self.assertEqual(observed[-1], span.get_span_context().span_id)
        activation.__exit__(None, None, None)
        if token is not None:
            context_api.detach(token)

    def test_pre_execute_without_carrier_still_creates_span(self):
        task = self._build_task()
        task.pop(OTEL_CARRIER_KEY)

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        spans = self.memory_exporter.get_finished_spans()
        consumer = next(s for s in spans if s.kind == trace.SpanKind.CONSUMER)
        # No carrier means no parent.
        self.assertIsNone(consumer.parent)


class PostExecuteInWorkerEndTests(TestBase):
    def setUp(self):
        super().setUp()
        self.instrumentor = DjangoQ2Instrumentor()
        self.instrumentor.instrument(tracer_provider=self.tracer_provider)

    def tearDown(self):
        self.instrumentor.uninstrument()
        super().tearDown()

    def _build_task(self, **overrides):
        task = {
            "id": "task-id-end",
            "name": "demo",
            "func": "tests.fixtures.noop",
            "args": (),
            "kwargs": {},
            "cluster": "test-cluster",
        }
        task.update(overrides)
        return task

    def test_success_path_ends_span_unset_status(self):
        task = self._build_task()

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        task["success"] = True
        task["result"] = 42
        post_execute_in_worker.send(sender="django_q", func=None, task=task)

        spans = self.memory_exporter.get_finished_spans()
        consumer = next(s for s in spans if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.status.status_code, StatusCode.UNSET)
        self.assertEqual(consumer.events, ())
        # Mirror of Celery's `celery.state` — lets dashboards filter terminal state
        # without parsing the OTel status code.
        self.assertEqual(consumer.attributes["django_q2.state"], "success")
        self.assertIsNone(retrieve_task_context(task["id"]))

    def test_failure_records_the_exception_and_its_message(self):
        # The status description is `str(exc)`, not the prefix of the formatted
        # `task["result"]`, so dashboards see the exception's real top-level
        # message even when it spans multiple lines.
        task = self._build_task()
        pre_execute.send(sender="django_q", func=lambda: None, task=task)

        try:
            raise RuntimeError("boom-live")
        except RuntimeError:
            live_exc_info = sys.exc_info()

        # `task["result"]` carries a deliberately *different* message: nothing
        # is to be read from it.
        post_execute_in_worker.send(
            sender="django_q",
            func=None,
            task={**task, "success": False, "result": "different-from-live : ..."},
            exc_info=live_exc_info,
        )

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.status.status_code, StatusCode.ERROR)
        self.assertEqual(consumer.status.description, "boom-live")
        self.assertEqual(consumer.attributes["django_q2.state"], "error")
        self.assertEqual(len(consumer.events), 1)
        event = consumer.events[0]
        self.assertEqual(event.name, "exception")
        self.assertEqual(event.attributes["exception.type"], "RuntimeError")
        self.assertEqual(event.attributes["exception.message"], "boom-live")
        self.assertIn("RuntimeError: boom-live", event.attributes["exception.stacktrace"])

    def test_failure_with_chained_cause_records_each_link(self):
        # `raise B from A` produces a cause chain (`__cause__`). The SDK's
        # `record_exception` emits a single event, for `B`: the instrumentor
        # walks the chain and emits one per link.
        task = self._build_task()
        pre_execute.send(sender="django_q", func=lambda: None, task=task)

        try:
            try:
                raise ValueError("inner-cause")
            except ValueError as inner:
                raise RuntimeError("outer-failure") from inner
        except RuntimeError:
            live_exc_info = sys.exc_info()

        post_execute_in_worker.send(
            sender="django_q",
            func=None,
            task={**task, "success": False, "result": "outer-failure : ..."},
            exc_info=live_exc_info,
        )

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.status.status_code, StatusCode.ERROR)
        self.assertEqual(consumer.status.description, "outer-failure")
        # Two exception events — one per cause link, outermost first.
        self.assertEqual(len(consumer.events), 2)
        types = [event.attributes["exception.type"] for event in consumer.events]
        messages = [event.attributes["exception.message"] for event in consumer.events]
        self.assertIn("RuntimeError", types)
        self.assertIn("ValueError", types)
        self.assertIn("outer-failure", messages)
        self.assertIn("inner-cause", messages)

    def test_failure_follows_the_chain_as_python_does(self):
        def raised_while_handling_another():
            try:
                raise ValueError("inner")
            except ValueError:
                raise RuntimeError("outer")

        def raised_from_none():
            try:
                raise ValueError("inner")
            except ValueError:
                raise RuntimeError("outer") from None

        def causes_in_a_circle():
            outer, inner = RuntimeError("outer"), ValueError("inner")
            outer.__cause__, inner.__cause__ = inner, outer
            raise outer

        for fail, expected in (
            (raised_while_handling_another, ["RuntimeError", "ValueError"]),
            (raised_from_none, ["RuntimeError"]),
            (causes_in_a_circle, ["RuntimeError", "ValueError"]),
        ):
            with self.subTest(fail.__name__):
                self.memory_exporter.clear()
                task = self._build_task()
                pre_execute.send(sender="django_q", func=lambda: None, task=task)
                try:
                    fail()
                except RuntimeError:
                    exc_info = sys.exc_info()
                post_execute_in_worker.send(
                    sender="django_q", func=None, task={**task, "success": False}, exc_info=exc_info
                )

                (consumer,) = self.memory_exporter.get_finished_spans()
                self.assertEqual([event.attributes["exception.type"] for event in consumer.events], expected)

    def test_failure_with_python_3_11_note_records_note(self):
        # PEP 678 `add_note()` lets callers attach extra context to an exception
        # (added in Python 3.11). The SDK's `record_exception` surfaces those
        # notes in `exception.stacktrace`. Falls back gracefully on older
        # Pythons (the `add_note` call is guarded), where the note is simply
        # not present in the emitted event.
        task = self._build_task()
        pre_execute.send(sender="django_q", func=lambda: None, task=task)

        try:
            exc = RuntimeError("notable-boom")
            if hasattr(exc, "add_note"):  # Python 3.11+
                exc.add_note("retryable=True")
            raise exc
        except RuntimeError:
            live_exc_info = sys.exc_info()

        post_execute_in_worker.send(
            sender="django_q",
            func=None,
            task={**task, "success": False, "result": "notable-boom : ..."},
            exc_info=live_exc_info,
        )

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        event = consumer.events[0]
        self.assertEqual(event.attributes["exception.type"], "RuntimeError")
        self.assertEqual(event.attributes["exception.message"], "notable-boom")
        if hasattr(RuntimeError("x"), "add_note"):
            self.assertIn("retryable=True", event.attributes["exception.stacktrace"])

    def test_success_path_with_exc_info_none_kwarg_is_noop(self):
        # The worker always passes the kwarg, `exc_info=None` on success: no
        # exception event, no error status, `django_q2.state` stamped "success".
        task = self._build_task()
        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(
            sender="django_q",
            func=None,
            task={**task, "success": True, "result": 42},
            exc_info=None,
        )

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.status.status_code, StatusCode.UNSET)
        self.assertEqual(consumer.events, ())
        self.assertEqual(consumer.attributes["django_q2.state"], "success")

    def test_failure_without_a_usable_exception_records_the_status_only(self):
        # The worker always sends the exception of a task that failed. A third
        # party that sends the signal may not, or may send a malformed triple.
        # `task["result"]` isn't read in its place.
        for case, extra in {
            "no exc_info": {},
            "malformed exc_info": {"exc_info": ("RuntimeError", "not-an-exception", None)},
        }.items():
            with self.subTest(case):
                self.memory_exporter.clear()
                task = self._build_task()
                pre_execute.send(sender="django_q", func=lambda: None, task=task)
                post_execute_in_worker.send(
                    sender="django_q",
                    func=None,
                    task={
                        **task,
                        "success": False,
                        "result": "boom : Traceback (most recent call last):\nRuntimeError: boom",
                    },
                    **extra,
                )

                (consumer,) = self.memory_exporter.get_finished_spans()
                self.assertEqual(consumer.status.status_code, StatusCode.ERROR)
                self.assertIsNone(consumer.status.description)
                self.assertEqual(consumer.events, ())
                self.assertEqual(consumer.attributes["django_q2.state"], "error")

    def test_sync_error_branch_missing_success_key_is_tolerated(self):
        # In sync mode the worker sends post_execute_in_worker for a failure before
        # task["success"] / task["result"] / task["stopped"] are set.
        task = self._build_task()

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task=task)

        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(consumer.status.status_code, StatusCode.UNSET)
        self.assertEqual(consumer.events, ())
        # No `django_q2.state` either — we don't have a terminal state to record,
        # and inventing one would mislead dashboards.
        self.assertNotIn("django_q2.state", consumer.attributes)

    def test_post_execute_without_prior_pre_execute_is_noop(self):
        task = self._build_task()
        task["success"] = True

        post_execute_in_worker.send(sender="django_q", func=None, task=task)

        self.assertEqual(self.memory_exporter.get_finished_spans(), ())

    def test_post_execute_reinjects_carrier_with_consumer_span_context(self):
        # Re-injection is the load-bearing piece of chain continuity:
        # the carrier on the task dict must end with a traceparent that points
        # at the CONSUMER span we just closed (not the PRODUCER one originally
        # injected at pre_enqueue time). When `pre_chain_progress` fires for the
        # next chain link it extracts THIS carrier, so the link parents under
        # the previous consumer.
        original_trace_id = 0x11112222333344445555666677778888
        original_span_id = 0xAAAABBBBCCCCDDDD
        task = {
            "id": "task-id-reinject",
            "name": "demo",
            "func": "tests.fixtures.noop",
            "args": (),
            "kwargs": {},
            "cluster": "test-cluster",
            OTEL_CARRIER_KEY: _carrier_from(original_trace_id, original_span_id),
        }
        original_traceparent = task[OTEL_CARRIER_KEY]["traceparent"]

        pre_execute.send(sender="django_q", func=lambda: None, task=task)
        post_execute_in_worker.send(sender="django_q", func=None, task={**task, "success": True, "result": None})

        # 1. The carrier was overwritten — comparing the two traceparents
        # surfaces any silent regression where re-injection stops happening.
        new_traceparent = task[OTEL_CARRIER_KEY]["traceparent"]
        self.assertNotEqual(new_traceparent, original_traceparent)

        # 2. The new traceparent's span_id portion is the CONSUMER span's id, and
        # the trace_id portion is preserved (same trace — that's the whole point).
        consumer = next(s for s in self.memory_exporter.get_finished_spans() if s.kind == trace.SpanKind.CONSUMER)
        consumer_ctx = consumer.get_span_context()
        # traceparent format: 00-<trace_id_32>-<span_id_16>-<flags_2>
        parts = new_traceparent.split("-")
        self.assertEqual(parts[1], format(consumer_ctx.trace_id, "032x"))
        self.assertEqual(parts[2], format(consumer_ctx.span_id, "016x"))
        # And explicitly NOT the producer's original span_id.
        self.assertNotEqual(parts[2], format(original_span_id, "016x"))

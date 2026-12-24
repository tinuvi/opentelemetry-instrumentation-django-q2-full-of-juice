"""What the cluster does for itself stays out of the traces; what the user's code does stays in."""

# The SQL here is compared with what Django sends, not run.
# ruff: noqa: S608

from __future__ import annotations

import multiprocessing
import queue
import threading
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

import django_q.scheduler
import django_q.tasks
from django.contrib.auth.models import Group, User
from django.db import OperationalError, connection
from django.db.backends.base.base import BaseDatabaseWrapper
from django.db.backends.signals import connection_created
from django.db.backends.utils import CursorWrapper
from django.db.models.signals import post_save
from django.test import SimpleTestCase, TransactionTestCase
from django.utils import timezone
from django_q.brokers import get_broker
from django_q.conf import Conf
from django_q.models import OrmQ, Schedule, Task
from django_q.monitor import monitor
from django_q.pusher import pusher
from django_q.status import Stat
from django_q.worker import worker
from opentelemetry import trace
from opentelemetry.instrumentation.utils import is_instrumentation_enabled
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.test.test_base import TestBase

from opentelemetry_instrumentation_django_q2 import DjangoQ2Instrumentor
from opentelemetry_instrumentation_django_q2.routine import _silence, _silence_django_q_query

QUEUE, SCHEDULE, TASK = (model._meta.db_table for model in (OrmQ, Schedule, Task))


def count_users() -> int:
    return User.objects.count()


def count_results() -> int:
    return Task.objects.count()


def count_groups_hook(task) -> None:
    Group.objects.count()


def count_results_hook(task) -> None:
    Task.objects.count()


def count_results_in_a_span_hook(task) -> None:
    with TracerProvider().get_tracer("user").start_as_current_span("hook"):
        Task.objects.count()


class _RoutineTestCase(TestBase):
    """Instruments, and names this process the way django-q2 names the ones of a cluster."""

    process_name = f"Process-{uuid4().hex}"

    def setUp(self):
        super().setUp()
        instrumentor = DjangoQ2Instrumentor()
        instrumentor.instrument(tracer_provider=self.tracer_provider)
        self.addCleanup(instrumentor.uninstrument)
        self.rename_process(self.process_name)

    def rename_process(self, name: str) -> None:
        process = multiprocessing.current_process()
        self.addCleanup(setattr, process, "name", process.name)
        process.name = name

    def span(self):
        return self.tracer_provider.get_tracer("user").start_as_current_span("user")


class ClusterRoundTests(_RoutineTestCase, TransactionTestCase):
    """
    Runs the functions of the cluster's processes, one after the other, on the real broker and models.

    Not within a transaction, which would be lost: those functions close the old connections.
    """

    def setUp(self):
        super().setUp()
        for name, value in {"SYNC": False, "POLL": 0, "SAVE_LIMIT": 1}.items():
            patcher = mock.patch.object(Conf, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        # The modules of the cluster are imported after `instrument()`, so what they
        # hold is the wrapper. This module imported them before.
        patcher = mock.patch.object(django_q.scheduler, "async_task", django_q.tasks.async_task)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.broker = get_broker()
        # Every query, and whether a database instrumentation would give it a span.
        self.queries: list[tuple[str, bool]] = []
        recorder = connection.execute_wrapper(self._record)
        recorder.__enter__()
        self.addCleanup(recorder.__exit__, None, None, None)

    def _record(self, execute, sql, params, many, context):
        self.queries.append((sql, is_instrumentation_enabled()))
        return execute(sql, params, many, context)

    def run_cluster(self) -> None:
        """Take what is queued through the pusher, a worker and the monitor."""
        tasks, results = queue.Queue(), queue.Queue()
        stop = threading.Event()
        stop.set()
        pusher(tasks, stop, broker=self.broker)
        tasks.put("STOP")
        worker(tasks, results, multiprocessing.Value("d", -1))
        results.put("STOP")
        monitor(results, self.broker)

    def visible(self) -> list[str]:
        return [sql for sql, enabled in self.queries if enabled]

    def assertHidden(self, *beginnings: str) -> None:
        """Check that some query began like each of these, and that none of those is visible."""
        for beginning in beginnings:
            found = [enabled for sql, enabled in self.queries if sql.startswith(beginning)]
            self.assertTrue(found, f"no query began with {beginning!r}")
            self.assertNotIn(True, found, beginning)

    def spans(self, kind: trace.SpanKind) -> list[str]:
        return [span.name for span in self.memory_exporter.get_finished_spans() if span.kind == kind]

    def test_idle_cluster(self):
        self.run_cluster()
        django_q.scheduler.scheduler(self.broker)

        self.assertHidden(f'SELECT "{QUEUE}"')
        self.assertTrue(any(f'FROM "{SCHEDULE}"' in sql for sql, _ in self.queries))
        self.assertEqual(self.visible(), [])

    def test_task_keeps_its_own_queries_and_the_ones_of_its_hook(self):
        django_q.tasks.async_task("tests.test_routine.count_users", hook="tests.test_routine.count_groups_hook")

        self.run_cluster()

        insert, users, groups = self.visible()
        self.assertTrue(insert.startswith(f'INSERT INTO "{QUEUE}"'), insert)
        self.assertIn('"auth_user"', users)
        self.assertIn('"auth_group"', groups)
        self.assertHidden(
            f'SELECT "{QUEUE}"',
            f'UPDATE "{QUEUE}"',
            f'DELETE FROM "{QUEUE}"',
            f'SELECT "{TASK}"',
            f'INSERT INTO "{TASK}"',
        )
        self.assertEqual(self.spans(trace.SpanKind.PRODUCER), ["async_task/tests.test_routine.count_users"])
        self.assertEqual(self.spans(trace.SpanKind.CONSUMER), ["run/tests.test_routine.count_users"])

    def test_oldest_result_deleted_past_the_limit(self):
        for _ in range(2):
            django_q.tasks.async_task("tests.fixtures.noop")
            self.queries.clear()
            self.run_cluster()

        self.assertHidden(f'DELETE FROM "{TASK}"')
        self.assertEqual(self.visible(), [])

    def test_failed_task(self):
        django_q.tasks.async_task("tests.fixtures.boom", ack_failure=True)
        self.queries.clear()

        self.run_cluster()

        self.assertEqual(self.visible(), [])
        self.assertFalse(Task.objects.get().success)

    def test_schedules(self):
        for kind in (Schedule.HOURLY, Schedule.ONCE):
            Schedule.objects.create(func="tests.fixtures.noop", schedule_type=kind, next_run=timezone.now())
        self.queries.clear()

        django_q.scheduler.scheduler(self.broker)

        inserts = self.visible()
        self.assertEqual(len(inserts), 2, inserts)
        for sql in inserts:
            self.assertTrue(sql.startswith(f'INSERT INTO "{QUEUE}"'), sql)
        self.assertHidden(f'UPDATE "{SCHEDULE}"', f'DELETE FROM "{SCHEDULE}"')
        self.assertEqual(self.spans(trace.SpanKind.PRODUCER), ["async_task/tests.fixtures.noop"] * 2)

    def test_next_link_of_a_chain(self):
        django_q.tasks.async_chain([("tests.fixtures.noop", (1,)), ("tests.fixtures.noop", (2,))], sync=False)
        self.queries.clear()

        self.run_cluster()

        (insert,) = self.visible()
        self.assertTrue(insert.startswith(f'INSERT INTO "{QUEUE}"'), insert)

    def test_sync_task_run_by_the_cluster(self):
        django_q.tasks.async_task("tests.test_routine.count_results", sync=True)

        # The one of the task has its CONSUMER span; the monitor's, which run
        # inside the same call, have the PRODUCER span.
        self.assertIn(f'SELECT COUNT(*) AS "__count" FROM "{TASK}"', self.visible())

    def test_hook_that_queries_the_tables_of_django_q(self):
        # Hidden like the routine it can't be told from, unless it has a span.
        for hook, expected in (("count_results_hook", 0), ("count_results_in_a_span_hook", 1)):
            with self.subTest(hook=hook):
                django_q.tasks.async_task("tests.fixtures.noop", hook=f"tests.test_routine.{hook}")
                self.queries.clear()

                self.run_cluster()

                count = f'SELECT COUNT(*) AS "__count" FROM "{TASK}"'
                self.assertIn(count, [sql for sql, _ in self.queries])
                self.assertEqual(self.visible(), [count] * expected)

    def test_receiver_of_the_saved_result(self):
        def receiver(sender, **kwargs):
            User.objects.count()

        post_save.connect(receiver, sender=Task)
        self.addCleanup(post_save.disconnect, receiver, sender=Task)
        django_q.tasks.async_task("tests.fixtures.noop")
        self.queries.clear()

        self.run_cluster()

        self.assertEqual(self.visible(), ['SELECT COUNT(*) AS "__count" FROM "auth_user"'])

    def test_status(self):
        enabled = []
        broker = mock.Mock(set_stat=lambda *args: enabled.append(is_instrumentation_enabled()))
        sentinel = SimpleNamespace(
            **dict.fromkeys(("parent_pid", "pid", "cluster_id"), 1),
            **dict.fromkeys(("monitor", "pusher")),
            broker=broker,
            tob=timezone.now(),
            reincarnations=0,
            status=lambda: Conf.IDLE,
            result_queue=queue.Queue(),
            task_queue=queue.Queue(),
            pool=[],
        )
        with mock.patch("django_q.status.SignedPackage.dumps"):
            Stat(sentinel).save()

        self.assertEqual(enabled, [False])
        self.assertTrue(is_instrumentation_enabled())


class QueryTests(_RoutineTestCase, SimpleTestCase):
    """Which queries are taken for routine. None of them reaches the database."""

    databases = {"default"}
    queue_query = f'SELECT * FROM "{QUEUE}"'

    def is_visible(self, sql) -> bool:
        enabled = []
        with connection.execute_wrapper(lambda *_: enabled.append(is_instrumentation_enabled())):
            CursorWrapper(mock.Mock(), connection).execute(sql)
        return enabled.pop()

    def test_tables_of_django_q(self):
        for table in (QUEUE, SCHEDULE, TASK, TASK.upper()):
            with self.subTest(table=table):
                self.assertFalse(self.is_visible(f'SELECT * FROM "{table}"'))

    def test_other_tables(self):
        for table in ("auth_user", f"my_{TASK}", f"{TASK}_extra", "django_q"):
            with self.subTest(table=table):
                self.assertTrue(self.is_visible(f'SELECT * FROM "{table}"'))

    def test_statement_that_is_not_a_string(self):
        self.assertTrue(self.is_visible(SimpleNamespace(sql=self.queue_query)))

    def test_statement_given_by_name(self):
        enabled = []
        with connection.execute_wrapper(lambda *_: enabled.append(is_instrumentation_enabled())):
            CursorWrapper(mock.Mock(), connection).execute(sql=self.queue_query)
        self.assertEqual(enabled, [False])

    def test_call_goes_through_as_it_came(self):
        for process_name in (self.process_name, "MainProcess"):
            self.rename_process(process_name)
            for wrapper in (_silence, _silence_django_q_query):
                for sql in (self.queue_query, "SELECT 1"):
                    with self.subTest(process_name=process_name, wrapper=wrapper.__name__, sql=sql):
                        wrapped = mock.Mock()
                        result = wrapper(wrapped, None, (sql,), {"params": [1]})
                        wrapped.assert_called_once_with(sql, params=[1])
                        self.assertIs(result, wrapped.return_value)

    def test_inside_a_span(self):
        with self.span():
            self.assertTrue(self.is_visible(self.queue_query))

    def test_processes_that_are_not_of_a_cluster(self):
        cluster = self.process_name
        for name in ("MainProcess", "Process-1", "Process-1:2", f"{cluster}:1", f"My{cluster}", cluster[:-1]):
            with self.subTest(name=name):
                self.rename_process(name)
                self.assertTrue(self.is_visible(self.queue_query))

    def test_context_is_restored_when_the_query_fails(self):
        def fail(*args):
            self.assertFalse(is_instrumentation_enabled())
            raise OperationalError

        with connection.execute_wrapper(fail), self.assertRaises(OperationalError):
            CursorWrapper(mock.Mock(), connection).execute(self.queue_query)

        self.assertTrue(is_instrumentation_enabled())


class ConnectionTests(_RoutineTestCase, SimpleTestCase):
    """What Django sends on its own to open and check a connection."""

    databases = {"default"}

    def setUp(self):
        super().setUp()
        self.enabled: list[bool] = []

    def record(self, *args, **kwargs) -> bool:
        self.enabled.append(is_instrumentation_enabled())
        return True

    def open(self) -> None:
        """Open another connection to the database, and see it from `connection_created`."""
        connection_created.connect(self.record)
        try:
            opened = connection.copy()
            opened.ensure_connection()
            opened.connection.close()
        finally:
            connection_created.disconnect(self.record)

    def check(self) -> None:
        checked = connection.copy()
        checked.connection = mock.Mock()
        checked.health_check_enabled = True
        checked.health_check_done = False
        with mock.patch.object(checked, "is_usable", self.record):
            checked.close_if_health_check_failed()

    def test_routine(self):
        for action in (self.open, self.check):
            with self.subTest(action=action.__name__):
                self.enabled.clear()
                action()
                self.assertEqual(self.enabled, [False])

    def test_inside_a_span(self):
        for action in (self.open, self.check):
            with self.subTest(action=action.__name__), self.span():
                self.enabled.clear()
                action()
                self.assertEqual(self.enabled, [True])

    def test_outside_the_cluster(self):
        self.rename_process("MainProcess")
        for action in (self.open, self.check):
            with self.subTest(action=action.__name__):
                self.enabled.clear()
                action()
                self.assertEqual(self.enabled, [True])

    def test_context_is_restored_when_the_connection_fails(self):
        def fail(*args):
            self.assertFalse(is_instrumentation_enabled())
            raise OperationalError

        failing = connection.copy()
        with mock.patch.object(failing, "connect", fail), self.assertRaises(OperationalError):
            failing.ensure_connection()
        self.assertTrue(is_instrumentation_enabled())

        failing.connection = mock.Mock()
        failing.health_check_enabled = True
        failing.health_check_done = False
        with mock.patch.object(failing, "is_usable", fail), self.assertRaises(OperationalError):
            failing.close_if_health_check_failed()
        self.assertTrue(is_instrumentation_enabled())


class UninstrumentTests(TestBase, SimpleTestCase):
    def test_the_four_methods_are_put_back(self):
        methods = (
            (Stat, "save"),
            (CursorWrapper, "execute"),
            (BaseDatabaseWrapper, "ensure_connection"),
            (BaseDatabaseWrapper, "close_if_health_check_failed"),
        )
        before = [vars(owner)[name] for owner, name in methods]

        instrumentor = DjangoQ2Instrumentor()
        instrumentor.instrument(tracer_provider=self.tracer_provider)
        self.addCleanup(instrumentor.uninstrument)
        for (owner, name), original in zip(methods, before, strict=True):
            self.assertIsNot(vars(owner)[name], original, name)

        instrumentor.uninstrument()
        for (owner, name), original in zip(methods, before, strict=True):
            self.assertIs(vars(owner)[name], original, name)

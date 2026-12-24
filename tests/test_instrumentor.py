import sys
from importlib.metadata import requires
from importlib.metadata import version as _pkg_version
from types import ModuleType
from unittest import mock

import django_q.signals
import django_q.tasks
from django.test import TestCase
from django_q.conf import Conf
from opentelemetry import trace
from opentelemetry.test.test_base import TestBase
from opentelemetry.util._importlib_metadata import PackageNotFoundError
from packaging.requirements import Requirement

from opentelemetry_instrumentation_django_q2 import DjangoQ2Instrumentor, __version__
from opentelemetry_instrumentation_django_q2.instrumentor import (
    _SCHEMA_URL,
    _read_configured_timeout,
)
from opentelemetry_instrumentation_django_q2.package import _instruments


class VersionTests(TestCase):
    """
    Guard the version.py → importlib.metadata wiring.

    Background: pyproject.toml's `version` is rewritten by `poetry version $TAG_NAME`
    at publish time, so the only source of truth at runtime is the installed dist
    metadata. If anything regresses (a placeholder string, a try/except fallback,
    a missing editable install), the tracer/meter would silently stamp the wrong
    value on every emitted span/metric.
    """

    def test_version_matches_installed_package_metadata(self):
        # Both sides read from the same dist-info entry — this asserts that
        # version.py is using importlib.metadata and not a hard-coded literal.
        self.assertEqual(__version__, _pkg_version("opentelemetry-instrumentation-django-q2-full-of-juice"))

    def test_version_is_nonempty_string(self):
        self.assertIsInstance(__version__, str)
        self.assertTrue(__version__)


class DjangoQ2InstrumentorTests(TestCase):
    def test_instrument_and_uninstrument_smoke(self):
        instrumentor = DjangoQ2Instrumentor()
        instrumentor.instrument()
        instrumentor.uninstrument()


class DependencyCheckTests(TestCase):
    """
    `django-q2-full-of-juice` is the one distribution that is instrumented.

    `django-q2` ships the same `django_q` import package, without the signals the
    instrumentor connects to: with it, `instrument()` has to report the conflict
    and leave everything alone, not raise.
    """

    def _with_installed(self, **versions: str):
        """Stand in for the metadata of the installed distributions, given as name_with_underscores="version"."""
        installed = {name.replace("_", "-"): version for name, version in versions.items()}

        def fake_version(name: str) -> str:
            if name not in installed:
                raise PackageNotFoundError(name)
            return installed[name]

        return mock.patch("opentelemetry.instrumentation.dependencies.version", side_effect=fake_version)

    def test_fork_that_is_installed_is_accepted(self):
        self.assertIsNone(DjangoQ2Instrumentor()._check_dependency_conflicts())

    def test_oldest_supported_release_is_accepted(self):
        with self._with_installed(django_q2_full_of_juice="0.5.0"):
            self.assertIsNone(DjangoQ2Instrumentor()._check_dependency_conflicts())

    def test_the_instruments_extra_asks_for_the_same_release(self):
        # What `opentelemetry-instrument` reads, from the metadata of this package.
        extra = [
            requirement
            for requirement in map(Requirement, requires("opentelemetry-instrumentation-django-q2-full-of-juice") or [])
            if requirement.marker and "extra" in str(requirement.marker)
        ]
        self.assertEqual(
            [(requirement.name, requirement.specifier) for requirement in extra],
            [(requirement.name, requirement.specifier) for requirement in map(Requirement, _instruments)],
        )

    def test_anything_else_is_a_conflict_and_nothing_is_instrumented(self):
        original_async_task = django_q.tasks.async_task
        cases: dict[str, dict[str, str]] = {
            "only django-q2": {"django_q2": "1.10.0"},
            "an older fork": {"django_q2_full_of_juice": "0.4.0"},
            "neither": {},
        }
        for case, installed in cases.items():
            with self.subTest(case):
                instrumentor = DjangoQ2Instrumentor()
                self.addCleanup(instrumentor.uninstrument)

                with (
                    self._with_installed(**installed),
                    self.assertLogs("opentelemetry.instrumentation.instrumentor", level="ERROR") as logs,
                ):
                    instrumentor.instrument()

                self.assertIn("django-q2-full-of-juice >= 0.5.0", logs.output[0])
                self.assertFalse(instrumentor.is_instrumented_by_opentelemetry)
                self.assertIs(django_q.tasks.async_task, original_async_task)

    def test_files_that_django_q2_overwrote_or_removed_are_a_conflict_too(self):
        # The metadata of django-q2-full-of-juice is there, its signals aren't.
        original_async_task = django_q.tasks.async_task
        without_post_enqueue = ModuleType("django_q.signals")
        without_post_enqueue.post_chain_progress = django_q.signals.post_chain_progress
        without_post_chain_progress = ModuleType("django_q.signals")
        without_post_chain_progress.post_enqueue = django_q.signals.post_enqueue
        without_package = ModuleType("django_q.signals")
        without_package.__getattr__ = mock.Mock(side_effect=ModuleNotFoundError("No module", name="django_q"))
        cases = {
            "overwritten, no post_enqueue": without_post_enqueue,
            "overwritten, no post_chain_progress": without_post_chain_progress,
            "removed, the directory is still there": None,
            "removed, directory included": without_package,
        }
        for case, module in cases.items():
            with self.subTest(case):
                instrumentor = DjangoQ2Instrumentor()
                self.addCleanup(instrumentor.uninstrument)

                with (
                    mock.patch.dict(sys.modules, {"django_q.signals": module}),
                    self.assertLogs("opentelemetry.instrumentation.instrumentor", level="ERROR") as logs,
                ):
                    instrumentor.instrument()

                self.assertIn("django-q2-full-of-juice >= 0.5.0", logs.output[0])
                self.assertIn("overwritten or removed by django-q2", logs.output[0])
                self.assertFalse(instrumentor.is_instrumented_by_opentelemetry)
                self.assertIs(django_q.tasks.async_task, original_async_task)

    def test_import_error_that_is_not_about_django_q_is_raised(self):
        # Such as a typo in DJANGO_SETTINGS_MODULE, or a settings file that
        # imports a package that isn't installed. Not a conflict with django-q2.
        for error in (ModuleNotFoundError("No module named 'missing'", name="missing"), ImportError("no name")):
            with self.subTest(error=error):
                module = ModuleType("django_q.signals")
                module.__getattr__ = mock.Mock(side_effect=error)
                instrumentor = DjangoQ2Instrumentor()
                self.addCleanup(instrumentor.uninstrument)

                with (
                    mock.patch.dict(sys.modules, {"django_q.signals": module}),
                    self.assertRaises(ImportError) as raised,
                ):
                    instrumentor.instrument()

                self.assertIs(raised.exception, error)
                self.assertFalse(instrumentor.is_instrumented_by_opentelemetry)


class SchemaURLTests(TestBase, TestCase):
    """
    Guard the schema URL stamped on the tracer/meter scope.

    Backends like the OTel collector use `instrumentation_scope.schema_url` to
    translate attributes between schema versions. Bumping the constant without
    a regression test would let a typo (e.g. `1.34` vs `1.34.0`) ship silently.
    """

    def test_emitted_spans_carry_the_declared_schema_url(self):
        instrumentor = DjangoQ2Instrumentor()
        instrumentor.instrument(tracer_provider=self.tracer_provider)
        try:
            django_q.tasks.async_task("tests.fixtures.noop", sync=True)
        finally:
            instrumentor.uninstrument()

        spans = self.memory_exporter.get_finished_spans()
        producer = next(s for s in spans if s.kind == trace.SpanKind.PRODUCER)
        consumer = next(s for s in spans if s.kind == trace.SpanKind.CONSUMER)
        self.assertEqual(producer.instrumentation_scope.version, __version__)
        self.assertEqual(producer.instrumentation_scope.schema_url, _SCHEMA_URL)
        self.assertEqual(consumer.instrumentation_scope.schema_url, _SCHEMA_URL)
        # The constant itself must be a real opentelemetry.io schema URL; this
        # catches a bare-version typo (`1.34.0` instead of the full URL).
        self.assertTrue(_SCHEMA_URL.startswith("https://opentelemetry.io/schemas/"))


class ReadConfiguredTimeoutTests(TestCase):
    """Unit tests for the Q_CLUSTER timeout reader — guards the positive-int policy."""

    def test_returns_positive_integer_from_conf(self):
        # testapp settings declare `"timeout": 60` ⇒ helper surfaces it for the
        # consumer-side fallback in `_on_pre_execute`.
        self.assertEqual(_read_configured_timeout(), 60)

    def test_returns_none_when_conf_timeout_is_none(self):
        # django-q2's default when `Q_CLUSTER["timeout"]` is unset. The helper must
        # NOT surface None as an attribute (would mislead alerting queries).
        with mock.patch.object(Conf, "TIMEOUT", None):
            self.assertIsNone(_read_configured_timeout())

    def test_returns_none_when_conf_timeout_is_zero(self):
        # `0` would be picked up as a "valid int" by a naive truthy check, but it's
        # not a real budget — guard explicitly.
        with mock.patch.object(Conf, "TIMEOUT", 0):
            self.assertIsNone(_read_configured_timeout())

    def test_returns_none_when_conf_timeout_is_bool(self):
        # bool is an int subclass — `True` reads as 1, which is technically positive.
        # Explicitly excluded so a misconfigured `timeout=True` doesn't land as `1s`.
        with mock.patch.object(Conf, "TIMEOUT", True):
            self.assertIsNone(_read_configured_timeout())

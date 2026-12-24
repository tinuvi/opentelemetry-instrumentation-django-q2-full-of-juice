from __future__ import annotations

from functools import partial
from types import SimpleNamespace

from django.test import SimpleTestCase

from opentelemetry_instrumentation_django_q2.utils import describe_func
from tests.fixtures import noop


class DescribeFuncTests(SimpleTestCase):
    """The name of a task's function, which is part of the name of every span."""

    def test_names(self):
        without_a_name = partial(noop)
        cases = (
            ("a dotted path", "some.module.function", "some.module.function"),
            ("a function", noop, "tests.fixtures.noop"),
            ("a method", SimpleTestCase.setUp, f"{SimpleTestCase.setUp.__module__}.TestCase.setUp"),
            ("no __qualname__", SimpleNamespace(__module__="some.module", __name__="function"), "some.module.function"),
            ("no module", SimpleNamespace(__module__=None, __name__="function"), "function"),
            ("no name at all", without_a_name, repr(without_a_name)),
        )
        for case, func, expected in cases:
            with self.subTest(case):
                self.assertEqual(describe_func(func), expected)

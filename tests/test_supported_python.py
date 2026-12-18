"""The package has to parse on the oldest Python it declares support for."""

from __future__ import annotations

import ast
import tomllib
from pathlib import Path
from unittest import TestCase

import opentelemetry_instrumentation_django_q2

PACKAGE_DIR = Path(opentelemetry_instrumentation_django_q2.__file__).parent
PYPROJECT = PACKAGE_DIR.parent / "pyproject.toml"


def _oldest_supported_python() -> tuple[int, int]:
    requires_python = tomllib.loads(PYPROJECT.read_text())["project"]["requires-python"]
    major, minor = requires_python.removeprefix(">=").split(".")[:2]
    return int(major), int(minor)


class OldestSupportedPythonTests(TestCase):
    """The suite runs on a newer interpreter, which accepts syntax the oldest supported one rejects."""

    def test_requires_python_is_a_lower_bound(self):
        self.assertEqual(_oldest_supported_python(), (3, 12))

    def test_every_module_parses_with_the_oldest_supported_grammar(self):
        modules = sorted(PACKAGE_DIR.rglob("*.py"))
        self.assertTrue(modules)
        for module in modules:
            with self.subTest(module=module.name):
                # Raises SyntaxError for syntax newer than `feature_version`,
                # such as `except A, B:` without parentheses (Python 3.14).
                ast.parse(module.read_text(), filename=str(module), feature_version=_oldest_supported_python())

    def test_formatter_targets_the_oldest_supported_python(self):
        # The formatter rewrites code into the newest syntax its target allows.
        ruff = tomllib.loads(PYPROJECT.read_text())["tool"]["ruff"]
        major, minor = _oldest_supported_python()
        self.assertEqual(ruff["target-version"], f"py{major}{minor}")

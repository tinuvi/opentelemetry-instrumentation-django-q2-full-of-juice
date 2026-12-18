"""
Test support: decide, per test class, which enqueue signals the `django_q` provider offers.

The instrumentor times a publish in one of two ways, picked at `instrument()`
by whether `django_q.signals` exposes `post_enqueue`:

- it does (`django-q2-full-of-juice` >= 0.4.0): between the `pre_enqueue` and
  `post_enqueue` signals;
- it doesn't (upstream `django-q2`, older fork releases): in the `async_task`
  wrapper.

Both have to hold whichever provider the suite runs against, so a test class
states the provider it needs by mixing in `ProviderWithPostEnqueue` or
`ProviderWithoutPostEnqueue`, and this module bends the installed one to it:

- wants the signal, provider has it: nothing to do — the real pair is under test;
- wants the signal, provider lacks it: `post_enqueue` is added to
  `django_q.signals` and `django_q.tasks.async_task` is replaced by a function
  that sends it under the fork's contract (see `_EmulatedPostEnqueue`);
- doesn't want it, provider has it: the name is hidden from `django_q.signals`,
  which is all the instrumentor's detection looks at (the provider keeps
  sending its own signal object, to no receiver of ours);
- doesn't want it, provider lacks it: nothing to do.

A class with neither mixin runs against the provider as installed.
"""

from __future__ import annotations

import sys
import threading
from collections.abc import Callable
from typing import Any

import django_q.signals
import django_q.tasks
from django.dispatch import Signal
from django_q.signals import pre_enqueue

# Read once at import, before any test hides or emulates the signal.
PROVIDER_SENDS_POST_ENQUEUE = hasattr(django_q.signals, "post_enqueue")
PROVIDER_SENDS_CHAIN_PROGRESS = hasattr(django_q.signals, "pre_chain_progress")


class _EmulatedPostEnqueue:
    """
    Makes a provider without `post_enqueue` send it the way the fork does.

    The contract being reproduced, from `django-q2-full-of-juice`:

    - sent once for every `async_task` call that reached `pre_enqueue.send`, as
      the last thing before the call returns or raises, in the same thread;
    - not sent when the call fails before `pre_enqueue`;
    - sent even when a `pre_enqueue` receiver raises;
    - `task` is the very dict `pre_enqueue` received; `exc_info` is `None`, or
      the `sys.exc_info()` triple of the `BaseException` leaving the call;
    - dispatched with `send_robust`.

    Only calls that resolve `django_q.tasks.async_task` when they are made go
    through the emulation (django-q2's own `async_chain` / `async_iter` do). A
    reference bound earlier to the provider's function doesn't — test code that
    needs one takes it after the emulation is in place.
    """

    def __init__(self) -> None:
        self.signal = Signal()
        self._provider_async_task = django_q.tasks.async_task
        # One bound method object, kept: `remove()` tells by identity whether
        # the module attribute is still the function put there by `install()`.
        self._emulated_async_task = self.async_task
        self._local = threading.local()

    def install(self) -> None:
        if hasattr(self._provider_async_task, "__wrapped__"):
            raise AssertionError("django_q.tasks.async_task is still wrapped: a previous test didn't uninstrument")
        django_q.signals.post_enqueue = self.signal  # type: ignore[attr-defined]
        # Connected before the instrumentor (and before any receiver a test adds),
        # so it runs first and sees the task even when a later receiver raises.
        pre_enqueue.connect(self._remember, weak=False)
        django_q.tasks.async_task = self._emulated_async_task

    def remove(self) -> None:
        current = django_q.tasks.async_task
        django_q.tasks.async_task = self._provider_async_task
        pre_enqueue.disconnect(self._remember)
        if getattr(django_q.signals, "post_enqueue", None) is self.signal:
            del django_q.signals.post_enqueue  # type: ignore[attr-defined]
        # Identity: a wrapt proxy compares equal to the function it wraps.
        if current is not self._emulated_async_task:
            raise AssertionError("django_q.tasks.async_task was left wrapped: the test didn't uninstrument")

    def _reached(self) -> list[dict]:
        if not hasattr(self._local, "reached"):
            self._local.reached = []
        return self._local.reached

    def _remember(self, sender: Any, task: dict, **_: Any) -> None:
        self._reached().append(task)

    def async_task(self, func: Any, *args: Any, **kwargs: Any) -> Any:
        reached = self._reached()
        mark = len(reached)
        exc_info = None
        try:
            return self._provider_async_task(func, *args, **kwargs)
        except BaseException:
            exc_info = sys.exc_info()
            raise
        finally:
            # Calls nest in sync mode; the first task remembered since `mark` is
            # this call's own, anything after it belongs to calls it made.
            if len(reached) > mark:
                task = reached[mark]
                del reached[mark:]
                try:
                    self.signal.send_robust(sender="django_q", task=task, exc_info=exc_info)
                finally:
                    exc_info = None


def _shape_provider(post_enqueue_available: bool | None) -> Callable[[], None]:
    """Bend the installed provider to what the test class asked for; return the undo."""
    has_signal = hasattr(django_q.signals, "post_enqueue")
    if post_enqueue_available is None or post_enqueue_available == has_signal:
        return lambda: None
    if post_enqueue_available:
        emulation = _EmulatedPostEnqueue()
        emulation.install()
        return emulation.remove
    hidden = django_q.signals.post_enqueue  # type: ignore[attr-defined]
    del django_q.signals.post_enqueue  # type: ignore[attr-defined]

    def restore() -> None:
        django_q.signals.post_enqueue = hidden  # type: ignore[attr-defined]

    return restore


class _ProviderMixin:
    """
    Shapes the provider before the test's own `setUp` body runs `instrument()`.

    Has to come before the `TestCase` bases: `setUp` shapes the provider and
    only then defers to them, `tearDown` restores it after them.
    """

    post_enqueue_available: bool | None = None

    def setUp(self) -> None:
        self._restore_provider = _shape_provider(self.post_enqueue_available)
        super().setUp()  # type: ignore[misc]

    def tearDown(self) -> None:
        try:
            super().tearDown()  # type: ignore[misc]
        finally:
            self._restore_provider()


class ProviderWithPostEnqueue(_ProviderMixin):
    """The provider pairs `pre_enqueue` with `post_enqueue` (real on the fork, emulated on upstream)."""

    post_enqueue_available = True


class ProviderWithoutPostEnqueue(_ProviderMixin):
    """The provider has no `post_enqueue` (upstream as it is, the fork with the name hidden)."""

    post_enqueue_available = False


def send_post_enqueue(task: dict, exc_info: Any = None) -> list:
    """Send `post_enqueue` for `task` the way the provider does; return `send_robust`'s responses."""
    signal = django_q.signals.post_enqueue  # type: ignore[attr-defined]
    return signal.send_robust(sender="django_q", task=task, exc_info=exc_info)

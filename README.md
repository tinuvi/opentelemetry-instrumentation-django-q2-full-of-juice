# OpenTelemetry instrumentation for django-q2

[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=tinuvi_opentelemetry-instrumentation-django-q2-full-of-juice&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=tinuvi_opentelemetry-instrumentation-django-q2-full-of-juice)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=tinuvi_opentelemetry-instrumentation-django-q2-full-of-juice&metric=coverage)](https://sonarcloud.io/summary/new_code?id=tinuvi_opentelemetry-instrumentation-django-q2-full-of-juice)

Transparent OpenTelemetry instrumentation for [`django-q2`](https://github.com/django-q2/django-q2). Propagates trace context through the producer → broker → worker chain so cascading task graphs (HTTP request → task A → task B → task C) appear as one continuous distributed trace.

## Installation

This package does **not** pull in a `django_q` provider of its own. Install the
instrumentation plus exactly **one** provider — either upstream `django-q2` or the
`django-q2-full-of-juice` fork:

```bash
# Upstream django-q2
pip install opentelemetry-instrumentation-django-q2-full-of-juice django-q2

# …or the juice fork (adds publish-timing / chain-continuity / attempt / exc_info signals)
pip install opentelemetry-instrumentation-django-q2-full-of-juice django-q2-full-of-juice
```

Or, with Poetry:

```bash
poetry add opentelemetry-instrumentation-django-q2-full-of-juice django-q2
```

Both providers ship the **same** `django_q` import package under different PyPI
distribution names, so only one may be installed at a time. Installing both silently
clobbers files in `site-packages` (pip does not detect the conflict; last install wins)
— that's why the instrumentation declares neither as a runtime dependency.

> **⚠️ Do not run `pip install opentelemetry-instrumentation-django-q2-full-of-juice[instruments-any]`.**
> The package exposes an `instruments-any` extra listing *both* providers, but the extra
> exists as **machine-readable metadata** for OpenTelemetry tooling
> (`opentelemetry.instrumentation.dependencies` reads the `extra == "instruments-any"`
> markers to know which distributions satisfy this instrumentation) — installing it would
> pull in *both* providers and recreate the clobbering. Pick one provider by name instead.

Requires Python ≥ 3.12, Django ≥ 5.2.11, and django-q2 ≥ 1.10.0 (or django-q2-full-of-juice ≥ 0.1.0). Publish timing from the `pre_enqueue` / `post_enqueue` signal pair needs django-q2-full-of-juice ≥ 0.4.0; older releases of the fork keep working, on the `async_task` wrapper.

## Quick start

```python
from opentelemetry_instrumentation_django_q2 import DjangoQ2Instrumentor

DjangoQ2Instrumentor().instrument()
```

Call this once, when Django has loaded its apps and before workers fork: your project's `AppConfig.ready()` is the place. Zero-code activation through the `opentelemetry-instrument` CLI is not supported — see [Setup options](#setup-options).

## Capabilities

A scan-map of what the instrumentor emits and how you turn each piece on. Legend: ✅ supported · ⚙️ automatic, zero config · ⚠️ supported, with a caveat · ❌ not supported · `—` no dedicated end-to-end spec yet (still covered by the Python suite).

| Capability | Status | How you get it | E2E proof |
|---|:---:|---|---|
| Producer (`PUBLISH`) span bracketing `async_task` — real broker-publish latency | ✅ | call `instrument()` before workers fork | `producer-consumer`, `durations` |
| The same publish timing for callers that imported `async_task` **before** `instrument()`&nbsp;† | ✅ | automatic | `early-import` |
| Consumer (`PROCESS`) span around task execution | ⚙️ | automatic | `producer-consumer` |
| Trace-context propagation producer → worker (carrier rides the signed payload) | ⚙️ | automatic | `producer-consumer` |
| **Baggage** propagation across the queue boundary | ⚙️ | automatic (composite propagator) | `baggage` |
| **Cascading** tasks — a nested `async_task` parents under the consumer span | ✅ | automatic | `cascading` |
| **Chain** (`async_chain`) continuity — every link lands on one trace&nbsp;† | ✅ | automatic | `chain-continuity` |
| **Scheduled / cron** tasks (`schedule`) | ⚠️ instrumented, but each run roots a fresh trace (the scheduler has no inbound parent) | automatic | `—` |
| **Sync mode** (`sync=True`) | ✅ | automatic | `—` |
| Error status + `exception` events — including cause-chains (`raise B from A` → two events) and `add_note()`&nbsp;† | ✅ | automatic | `error-handling`, `exception-passthrough` |
| **Retry / attempt** tracking (`django_q2.attempt`)&nbsp;† | ✅ | automatic | `retry` |
| Producer **and** consumer duration histograms, bounded cardinality | ✅ | `meter_provider=` or the global meter | `metrics`, `durations` |
| **Quiet cluster** — no span for the queue poll (ORM broker), the status, the schedule search and the bookkeeping of each task | ⚙️ | automatic — see [What the cluster does for itself](#what-the-cluster-does-for-itself) | `cluster-routine` |
| Messaging semconv + `broker.type` + `timeout` + worker / `client.id` attributes | ✅ | automatic | `attributes`, `iter` |
| Bring-your-own providers (`tracer_provider=` / `meter_provider=`) | ✅ | pass them to `instrument()` | `—` |
| Zero-code activation via the `opentelemetry-instrument` CLI | ❌ | not supported: call `instrument()` yourself — see [Setup options](#setup-options) | `—` |
| `uninstrument()` — full, idempotent teardown | ✅ | `DjangoQ2Instrumentor().uninstrument()` | `—` |

&nbsp;† Available with the [`django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) runtime — the pairing this package is built for. On a stock `django-q2` install these degrade gracefully rather than break; see [Caveats](#caveats).

End-to-end specs live under `playwright/tests/` and `playwright/tests-juice/`; the names above are the spec files (minus the `.spec.ts` suffix).

## Setup options

Pick whichever fits your bootstrap — the instrumentor behaves identically either way.

**Programmatic (default).** Call `instrument()` once before any worker forks; `AppConfig.ready()` is the canonical spot:

```python
from opentelemetry_instrumentation_django_q2 import DjangoQ2Instrumentor

DjangoQ2Instrumentor().instrument()
```

**Bring your own providers.** Skip the global lookup and hand the instrumentor explicit providers — handy when you build the SDK yourself (e.g. per worker after `os.fork`):

```python
DjangoQ2Instrumentor().instrument(
    tracer_provider=my_tracer_provider,
    meter_provider=my_meter_provider,
)
```

**Zero code via the CLI: not supported.** The package registers an `opentelemetry_instrumentor` entry point, but the `opentelemetry-instrument` CLI activates instrumentors before Django has loaded its apps, and this one imports `django_q.signals`, which needs them. The activation fails there: with `ImproperlyConfigured` when `DJANGO_SETTINGS_MODULE` is not in the environment yet (the usual case, since `manage.py` sets it later), with `AppRegistryNotReady` when it is. The CLI records `Instrumenting of django_q2 failed` in its log, which may not reach your console, nothing of django-q2 is instrumented, and the CLI gives up on the instrumentations it had not loaded yet (seen with `opentelemetry-instrumentation` 0.63b0). Call `instrument()` yourself, as above; that call works the same in a process started by the CLI. If you run under the CLI for the sake of other instrumentations, keep it from trying this one:

```bash
OTEL_PYTHON_DISABLED_INSTRUMENTATIONS=django_q2 opentelemetry-instrument python manage.py qcluster
```

**Teardown.** `DjangoQ2Instrumentor().uninstrument()` unwinds everything — the `async_task` wrap, every signal connection, and any per-task context — and is idempotent, so it's safe to call from a test `tearDown`.

## How it works

The instrumentor connects to django-q2's signal lifecycle. What opens and closes the PRODUCER span depends on the installed `django_q`, checked once at `instrument()`:

- **It sends `post_enqueue`** ([`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) ≥ 0.4.0): the span opens on `pre_enqueue` and closes on `post_enqueue`. Both fire inside `async_task`, around the signing and the broker call, so every caller is timed — including a module that imported `async_task` before `instrument()` ran.
- **It doesn't** (upstream `django-q2`, older releases of the fork): the span is opened by a `wrapt` wrapper around `django_q.tasks.async_task` (so it brackets the broker call) and `pre_enqueue` enriches it.

Either way the span has the same name, kind and attributes, and the same signals bridge to the consumer side.

| Signal | Process | Role |
|---|---|---|
| `pre_enqueue(task)` | Producer | With `post_enqueue` available: open the PRODUCER span, make it the current OTel context and inject it into `task["otel_carrier"]`. Without it: enrich the active PRODUCER span (opened by the `async_task` wrap) with task-dict attributes, then inject the carrier — falling back to a near-zero-duration span if the wrap was bypassed (see Caveats). |
| `post_enqueue(task, exc_info)` | Producer (juice fork ≥ 0.4.0 only) | Restore the context that was current before `pre_enqueue`, end the PRODUCER span (`ERROR` status plus an `exception` event when `exc_info` carries an `Exception`) and record the `django_q2.publish.duration` histogram. Silently absent on upstream `django-q2`. |
| `post_spawn(proc_name)` | Worker | Capture the worker `proc_name` so later consumer spans can stamp `django_q2.worker` / `messaging.client.id`. |
| `pre_execute(func, task)` | Worker | Extract carrier, start CONSUMER span as child of the extracted context, attach as the current OTel context. |
| `post_execute_in_worker(func, task)` | Worker | Set span status from `task["success"]`, re-inject the carrier with the CONSUMER span's traceparent (so the next chain link can parent under it on the juice fork), end CONSUMER span, detach context, record the `django_q2.task.duration` histogram. |
| `pre_chain_progress(task)` | Monitor (juice fork only) | Extract the just-finished task's re-injected carrier and attach it as the current OTel context so the next `async_chain` link's PRODUCER span parents under the previous CONSUMER span. Silently absent on upstream `django-q2`. |
| `post_chain_progress(task)` | Monitor (juice fork only) | Detach the context attached by `pre_chain_progress`. |

Because the consumer span is the current OTel context **during** task execution, any nested `async_task(...)` call inside a task automatically parents under it — that's how the cascading chain composes.

`post_enqueue` and the chain-progress hooks above are only fired by the [`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) fork, which adds those `Signal()` instances on top of upstream: `post_enqueue` is sent when `async_task` is about to return or raise, and `async_chain(...)` is wrapped with the other two inside `django_q.monitor`. The instrumentor connects opportunistically: when the fork is installed it lights up; on upstream `django-q2` the imports fail silently, the publish is timed by the wrapper and chain links 2..N keep starting fresh traces (the existing caveats).

The carrier travels inside the pickled, signed payload (not in broker headers), so it's confidentiality-bound to producers/workers that share `Q_CLUSTER`'s `SECRET_KEY`. Fine for django-q2↔django-q2 propagation; not suitable for non-django-q2 observers reading the broker directly.

## Baggage propagation

The carrier the instrumentor injects is the full W3C context, so OpenTelemetry **Baggage** rides across the queue alongside the trace — there's no separate switch to flip. Whatever you set at the HTTP edge (the usual `user.id` / `tenant.id` / `request.id` correlation keys) is in scope on the producer span, the consumer span, and every cascaded producer/consumer below it, without any layer restamping it by hand.

It works because the instrumentor uses OpenTelemetry's default composite propagator (`tracecontext,baggage`) to write the carrier and re-attach it before the task runs. Swap in a TraceContext-only propagator and baggage stops flowing — the `baggage` E2E spec pins exactly that contract so a future carrier refactor can't silently drop it.

Two cautions:

- **No PII in Baggage.** The values travel inside the signed task payload, and — if you also run the HTTP/`requests` instrumentations — Baggage propagates on outbound calls to third parties too. Keep it to non-sensitive, non-joinable correlation keys.
- Baggage is bound to the same `SECRET_KEY` confidentiality boundary as the rest of the carrier (described just above).

## Span attributes

Every emitted span carries OpenTelemetry messaging semantic-convention attributes:

| Attribute | Value | Notes |
|---|---|---|
| `messaging.system` | `"django_q2"` | |
| `messaging.operation.type` | `"publish"` (producer) / `"process"` (consumer) | |
| `messaging.destination.name` | `task["cluster"]`, else the configured cluster name, else `"default"` | Two PRODUCER spans skip the configured name and go from the call's `cluster` straight to `"default"`: the near-zero fallback span (see Caveats) and the span the wrapper reports for a call that failed before `pre_enqueue`. |
| `messaging.message.id` | `task["id"]` | |
| `messaging.message.conversation_id` | `task["group"]` | when set; mirrors Celery's `correlation_id` |
| `messaging.client.id` | django-q2 worker `proc_name` | consumer span only; populated after `post_spawn` |
| `django_q2.func` | dotted path or `repr` of the callable | |
| `django_q2.task.name` | `task["name"]` | |
| `django_q2.group` | `task["group"]` | when set |
| `django_q2.worker` | django-q2 worker `proc_name` | consumer span only; populated after `post_spawn` |
| `django_q2.cached` | `True` | only when `task["cached"]` is truthy |
| `django_q2.sync` | `True` | only when `task["sync"]` is truthy |
| `django_q2.ack_failure` | `True` | only when `task["ack_failure"]` is truthy |
| `django_q2.hook` | dotted-path string | only when `task["hook"]` is a string (callable hooks are skipped — see caveats) |
| `django_q2.iter_count` | positive int | only when `task["iter_count"] > 0` |
| `django_q2.chain_length` | int | when `task["chain"]` is a list — `len(chain)` |
| `django_q2.timeout` | positive int (seconds) | per-task budget the Sentinel will enforce. Producer side: only when caller passed `timeout=`. Consumer side: caller value if present, otherwise `Conf.TIMEOUT` from Q_CLUSTER. Absent when neither source has a positive value — `None`/`0` are never stamped. |
| `django_q2.broker.type` | `"orm"` / `"redis"` / `"mongo"` / `"sqs"` / `"iron_mq"` / dotted path | resolved once at `instrument()` from `Conf.BROKER_CLASS` → `IRON_MQ` → `SQS` → `ORM` → `MONGO` → `redis` default. Span-side only — see "Metrics" notes for why it's not a histogram label. |
| `django_q2.state` | `"success"` / `"error"` | consumer span only; absent in the sync-error branch where `task["success"]` is unset — mirror of Celery's `celery.state` |
| `django_q2.attempt` | positive int | only when `task["attempt"]` is set — the [`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) fork's pusher stamps this on every dequeue (`1` on first delivery, `N >= 2` on re-deliveries). Absent on upstream `django-q2` and in sync mode (the pusher is bypassed) — that absence is itself the cleanest "no retry instrumentation available" signal. Stamped on attempt 1 too so dashboards can express `attempt > 1` without disambiguating "no retries" from "no instrumentation". Not added to histogram labels (same cardinality argument as `django_q2.broker.type`). |

Consumer spans inherit `Status(ERROR)` with the underlying error message when `task["success"]` is `False`, and gain one or more standard `exception` events. The shape depends on which django-q2 build is installed: on upstream `django-q2 1.10.x` the live exception object is discarded before `post_execute_in_worker` fires, so we parse `task["result"]`'s `"{e} : {traceback}"` string into `exception.type` / `exception.message` / `exception.stacktrace` and emit a single event. On the [`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) fork the worker forwards `sys.exc_info()` to the signal, so we call `span.record_exception(exc)` per link in the `__cause__` / `__context__` chain — `raise B from A` lands two events (one each for `B` and `A`), each addressable by `exception.type` in dashboards. Python 3.11+ `add_note()` annotations are surfaced in `exception.stacktrace`. `otel.status_description` carries `str(exc)` on the outermost exception (juice path) or the formatted prefix from `task["result"]` (upstream path). Backends like Jaeger, Tempo, and Grafana render these events as the span's error details.

## Metrics

| Metric | Type | Unit | Labels | Recorded by |
|---|---|---|---|---|
| `django_q2.task.duration` | histogram | `s` (seconds) | `messaging.destination.name`, `django_q2.func`, `status` (`"success"` / `"error"`) | Consumer — wall-clock time inside the worker (the user's function). |
| `django_q2.publish.duration` | histogram | `s` (seconds) | same as above | Producer — wall-clock time of the publish (`broker.enqueue` + signing in async mode; full inline run in sync mode). Measured from `pre_enqueue` to `post_enqueue` when the installed `django_q` sends the latter, inside the `async_task` wrapper otherwise. |

Plumb a meter provider with `DjangoQ2Instrumentor().instrument(meter_provider=...)`, or rely on the global one set by `opentelemetry.metrics.set_meter_provider(...)`. Cardinality is bounded intentionally: task name and task id are deliberately **not** labels — they would explode any non-trivial workload. Operators can split a slow broker (`publish.duration` rising, `task.duration` flat) from slow workers (the inverse) without leaving the same dashboard.

`django_q2.broker.type` is also deliberately **not** a metric label. django-q2 has a single broker per cluster, so most fleets would carry a constant value on every histogram series — pure noise with no analytical payoff. Adding a label later is a backward-compatible change; removing one is breaking. The attribute is still emitted on every PRODUCER and CONSUMER span, so operators running multiple cluster types can split traces by backend via span queries.

## Scheduled & cron tasks

`schedule(...)` (one-off `ONCE`, minutely/hourly/daily, `CRON`, …) is dispatched by django-q2's scheduler, which calls `async_task` for each due run (`django_q/scheduler.py`). So scheduled and cron tasks are instrumented exactly like a direct call — producer span, consumer span, the full attribute pack, and both duration histograms all apply.

The one difference is trace shape. The scheduler runs in the cluster process, which has no inbound request context, so **each scheduled run roots its own fresh trace** rather than hanging off an HTTP request. `django_q2.group` and `django_q2.chain_length` are still stamped, so a scheduled task that fans out into a chain stays pivotable by group.

## What the cluster does for itself

With a database or a Redis instrumentation active, everything a cluster does on its own would become a trace: the queue poll, the status, the search for due schedules, and the queries that save and acknowledge each task. The instrumentor keeps those out. With the ORM broker on a database such as PostgreSQL, an idle cluster emits no span, and a busy one emits the PRODUCER and CONSUMER spans, what runs beneath them, and what your code does. Other brokers and SQLite are not as quiet: see the end of this section before you drop a filter of your own.

In the processes of a cluster, and only while no span is current, the other OpenTelemetry instrumentations are suppressed during:

- a query that names `django_q_ormq`, `django_q_schedule` or `django_q_task`;
- the opening of a database connection, and the `SELECT 1` of `CONN_HEALTH_CHECKS`;
- the saving of the cluster's status, wherever it is kept (the cache, or Redis with that broker).

The broker's `INSERT` stays, under the PRODUCER span, and so do the queries that run under a task's CONSUMER span, whichever table they are on. The queries a hook or a receiver makes on any other table stay too. In every other process (web, management commands) nothing is hidden.

To do this, the instrumentor wraps three methods of Django's database layer in every instrumented process. Outside a cluster they check the name of the process and nothing else, and `routine.py` can appear in the traceback of a database error. `uninstrument()` puts them back, unless something else has patched the same method since.

What this hides from you, inside the cluster and while no span is current:

- **A query of your own that names one of those three tables**: `Task.objects.filter(...)` in a hook or in a `post_save` receiver of `Task`, but also a `JOIN` from a model of yours, or the name in a comment. It applies to a thread that a task starts too, since the CONSUMER span is usually not current there. On a `django_q` without `post_enqueue` it includes the broker's `INSERT`, when a hook enqueues through a reference to `async_task` bound before `instrument()`. To keep such a query in your traces, make a span current around it.
- **What your code runs while the cluster opens a connection**: `connection_created` receivers, or a custom database backend that fetches its password. If contexts propagate to threads (`ThreadingInstrumentor`, or Python's `thread_inherit_context`), a thread started there loses the spans of every instrumentation for as long as it lives.
- **What your `execute_wrapper` functions run** around one of the cluster's own queries.

What still shows up:

- the polling of the brokers other than the ORM one, such as the `BLPOP` of the Redis broker;
- on SQLite, the `BEGIN` of each transaction and, with `DEBUG=True`, the `SELECT QUOTE(...)` that Django sends to log each query;
- the saving of a `cached` task's result, if the cache is instrumented;
- the `SELECT 1` that Django sends after a query fails;
- the `statement_timeout` commands that `django-q2-full-of-juice` ≥ 0.5.0 sends on PostgreSQL when someone else holds a schedule's lock.

## Caveats

- **Publish timing without `post_enqueue`** (upstream `django-q2`, `django-q2-full-of-juice` < 0.4.0): the PRODUCER span is opened by a `wrapt` wrapper around `django_q.tasks.async_task` so it brackets `broker.enqueue` and reports real publish latency. If user code does `from django_q.tasks import async_task` at module-import time **before** `DjangoQ2Instrumentor().instrument()` runs, that reference bypasses the wrapper; in that case the `pre_enqueue` handler falls back to emitting a near-zero-duration PRODUCER span so the trace shape stays correct, and no `django_q2.publish.duration` point is recorded for the call. Calling `instrument()` from `AppConfig.ready()` avoids this for views and URLconfs — Django imports them after `ready()` — but not for modules Django imports earlier, such as an app's `models.py`. One case of that fallback gets no span at all: in sync mode, a call through such a reference made by a task that is running inline inside a call that went through the wrapper is taken for that enclosing call. It gets no PRODUCER span and no histogram point of its own, and its task attributes (`messaging.message.id`, `django_q2.task.name`, …) replace the enclosing task's on the enclosing PRODUCER span.
- **Publish timing with `post_enqueue`** ([`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) ≥ 0.4.0): the limitation above is lifted — the span and the histogram come from the `pre_enqueue` / `post_enqueue` pair, whichever reference to `async_task` the caller holds. What to know about that mode:
  - The measured interval starts at `pre_enqueue`, not at the entry of `async_task`: what the function does before the signal (building the task dict, `get_broker`) is outside the span and the histogram.
  - `exc_info` reports whatever exception is leaving `async_task`. In sync mode that includes a failure of the inline run and of anything it enqueued inline in turn, so a PRODUCER span can end with `ERROR` for a failure further down — the same reading the wrapper's span has always had.
  - **Receiver order.** Django calls the receivers of both signals in connection order. The instrumentor's `pre_enqueue` receiver stays where `instrument()` connected it, and its `post_enqueue` receiver is moved ahead of the ones already connected, so the pair sits as close to the publish as it can. What follows for receivers of your own:
    - A `pre_enqueue` receiver connected before `instrument()` runs before the PRODUCER span exists: the current span there is the caller's. (Without `post_enqueue` it is the PRODUCER span for calls that go through the wrapper.) Connected after `instrument()`, it sees the PRODUCER span.
    - `post_enqueue` receivers run after the PRODUCER span has ended, with the caller's context current.
    - A receiver that brackets the publish with a context of its own (attach on `pre_enqueue`, detach on `post_enqueue`) has to be connected **before** `instrument()`. Connected later, it detaches after the instrumentor did and brings the ended PRODUCER span back as the current one. The wrapper (next item) undoes that when the call returns. For a caller that bypasses the wrapper it lasts until the scope around the call ends and puts its own context back; with no scope around the call (a management command, a thread of your own) it lasts for as long as the thread lives, and each publish that follows hangs from the one before.
  - **The wrapper stays installed, as a safety net.** It opens no span in this mode. When a call that went through it ends, it puts the caller's context back whatever happened in between, and it closes a publish whose `post_enqueue` never arrived (an exception raised asynchronously while the signal was being dispatched): that span ends with no status, no histogram point is recorded and a warning is logged. A caller that bypasses the wrapper has no such net. In that rare case the span is not ended and no histogram point is recorded for that publish. The span remains the current one until the scope around the call ends and puts its own context back — the span of the request, the CONSUMER span of the task that made the call — and what is started in between hangs from it. With no scope around the call, it remains current for as long as the thread (or asyncio task) lives. A copy of the context taken while it is current (an asyncio task created there, a thread started with that context) keeps it for as long as the copy is in use. Publishes that follow in the same thread are not affected otherwise: each is paired, timed and closed on its own. The instrumentor keeps the unended span and its reference to the task dict until the publish that encloses it closes or `uninstrument()` runs in that thread.
  - `uninstrument()` closes the publishes that are open in the thread that calls it. One that another thread has open at that moment through a reference that bypasses the wrapper stays open, since nothing is connected to close it anymore: don't tear the instrumentation down while other threads are enqueuing.
  - A call that fails before the instrumentor's `pre_enqueue` receiver sees it (`async_task` raising before it sends the signal, a receiver connected earlier raising) is reported by the wrapper, as it always was: an `ERROR` PRODUCER span with the static attributes and a `status="error"` histogram point, created when the call ends. A caller that bypasses the wrapper gets nothing for such a call, also as before.
- django-q2 forks workers; OpenTelemetry SDK background threads (e.g. `BatchSpanProcessor`) do not survive `os.fork`. Either bootstrap the SDK with the `opentelemetry-instrument` CLI (each worker initializes its own SDK on import; this instrumentor still needs your own `instrument()` call there — see [Setup options](#setup-options)) or configure your tracer provider from a `post_spawn` handler.
- `task["hook"]` is only stamped as `django_q2.hook` when it's a dotted-path string. django-q2 also accepts a callable hook, but `repr`-ing a function pointer leaks a memory address that's useless for grouping or filtering, so the callable case is intentionally skipped.
- The `django_q2.worker` / `messaging.client.id` attribute is captured from the first `post_spawn` signal in each worker process. django-q2 fires that signal at the top of the worker loop (both for forked workers and `sync=True`), so the attribute is present on every consumer span in normal use. It is absent only if `pre_execute` is fired manually (e.g. by tests) before any `post_spawn` ran.
- **`async_chain` continuity:** django-q2 progresses a chain by having its `monitor` process call `async_chain(task["chain"], ...)` after each link completes. On upstream `django-q2` the `monitor` has no ambient OTel context, so only the *first* chain link sits under the trace that started it; subsequent links land in fresh traces. `django_q2.chain_length` and `django_q2.group` are still stamped on every span so dashboards can pivot the rest of the pipeline by group. On the [`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) fork the limitation is lifted: the fork wraps `async_chain` with `pre_chain_progress` / `post_chain_progress` signals, the instrumentor restores the just-finished task's consumer-side trace context in the monitor process, and every chain link lands on the same trace as the chain head (`PRODUCER_A → CONSUMER_A → PRODUCER_B → CONSUMER_B → ...`). No configuration toggle is required — the instrumentor opportunistically connects to the fork-only signals when they're importable and falls back to the upstream behavior otherwise.

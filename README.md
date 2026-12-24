# OpenTelemetry instrumentation for django-q2-full-of-juice

[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=tinuvi_opentelemetry-instrumentation-django-q2-full-of-juice&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=tinuvi_opentelemetry-instrumentation-django-q2-full-of-juice)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=tinuvi_opentelemetry-instrumentation-django-q2-full-of-juice&metric=coverage)](https://sonarcloud.io/summary/new_code?id=tinuvi_opentelemetry-instrumentation-django-q2-full-of-juice)

Transparent OpenTelemetry instrumentation for [`django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice), called django-q2 below. Propagates trace context through the producer → broker → worker chain so cascading task graphs (HTTP request → task A → task B → task C) appear as one continuous distributed trace.

## Installation

```bash
pip install opentelemetry-instrumentation-django-q2-full-of-juice django-q2-full-of-juice
```

Or, with Poetry:

```bash
poetry add opentelemetry-instrumentation-django-q2-full-of-juice django-q2-full-of-juice
```

Requires Python ≥ 3.12, Django ≥ 5.2.11, and django-q2-full-of-juice ≥ 0.5.0.

The original [`django-q2`](https://github.com/django-q2/django-q2) is not supported: with it, or with an older django-q2-full-of-juice, `instrument()` logs an error and instruments nothing. If you are moving from it, uninstall it **before** you install django-q2-full-of-juice. Both ship the same `django_q` package, and pip lets one overwrite the files of the other without a warning.

## Quick start

```python
from opentelemetry_instrumentation_django_q2 import DjangoQ2Instrumentor

DjangoQ2Instrumentor().instrument()
```

Call this in your project's `AppConfig.ready()`: the processes of the cluster inherit it when they are forked, and run it themselves when they aren't (the default on Linux from Python 3.14 on). Zero-code activation through the `opentelemetry-instrument` CLI is not supported — see [Setup options](#setup-options).

## Capabilities

A scan-map of what the instrumentor emits and how you turn each piece on. Legend: ✅ supported · ⚙️ automatic, zero config · ⚠️ supported, with a caveat · ❌ not supported · `—` no dedicated end-to-end spec yet (still covered by the Python suite).

| Capability | Status | How you get it | E2E proof |
|---|:---:|---|---|
| Producer (`PUBLISH`) span bracketing `async_task` — real broker-publish latency | ✅ | call `instrument()` in `AppConfig.ready()` | `producer-consumer`, `durations` |
| The same publish timing for callers that imported `async_task` **before** `instrument()` | ✅ | automatic | `early-import` |
| Consumer (`PROCESS`) span around task execution | ⚙️ | automatic | `producer-consumer` |
| Trace-context propagation producer → worker (carrier rides the signed payload) | ⚙️ | automatic | `producer-consumer` |
| **Baggage** propagation across the queue boundary | ⚙️ | automatic (composite propagator) | `baggage` |
| **Cascading** tasks — a nested `async_task` parents under the consumer span | ✅ | automatic | `cascading` |
| **Chain** (`async_chain`) continuity — every link lands on one trace | ✅ | automatic | `chain` |
| **Scheduled / cron** tasks (`schedule`) | ⚠️ instrumented, but each run roots a fresh trace (the scheduler has no inbound parent) | automatic | `—` |
| **Sync mode** (`sync=True`) | ✅ | automatic | `—` |
| Error status + `exception` events — including cause-chains (`raise B from A` → two events) and `add_note()` | ✅ | automatic | `error-handling`, `exception-passthrough` |
| **Retry / attempt** tracking (`django_q2.attempt`) | ✅ | automatic | `retry` |
| Producer **and** consumer duration histograms, bounded cardinality | ✅ | `meter_provider=` or the global meter | `metrics`, `durations` |
| **Quiet cluster** — no span for the queue poll, the status, the schedule search and the bookkeeping of each task | ⚙️ | automatic — see [What the cluster does for itself](#what-the-cluster-does-for-itself) | `cluster-routine` |
| Messaging semconv + `broker.type` + `timeout` + worker / `client.id` attributes | ✅ | automatic | `attributes`, `iter` |
| Bring-your-own providers (`tracer_provider=` / `meter_provider=`) | ✅ | pass them to `instrument()` | `—` |
| Zero-code activation via the `opentelemetry-instrument` CLI | ❌ | not supported: call `instrument()` yourself — see [Setup options](#setup-options) | `—` |
| `uninstrument()` — full, idempotent teardown | ✅ | `DjangoQ2Instrumentor().uninstrument()` | `—` |

End-to-end specs live under `playwright/tests/`; the names above are the spec files (minus the `.spec.ts` suffix).

## Setup options

Pick whichever fits your bootstrap — the instrumentor behaves identically either way.

**Programmatic (default).** Call `instrument()` in `AppConfig.ready()`:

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

The instrumentor connects to django-q2's signal lifecycle. The PRODUCER span opens on `pre_enqueue` and closes on `post_enqueue`. Both fire inside `async_task`, around the signing and the broker call, so every caller is timed — including a module that imported `async_task` before `instrument()` ran.

| Signal | Process | Role |
|---|---|---|
| `pre_enqueue(task)` | Producer | Open the PRODUCER span, make it the current OTel context and inject it into `task["otel_carrier"]`. |
| `post_enqueue(task, exc_info)` | Producer | Restore the context that was current before `pre_enqueue`, end the PRODUCER span (`ERROR` status plus an `exception` event when `exc_info` carries an `Exception`) and record the `django_q2.publish.duration` histogram. |
| `post_spawn(proc_name)` | Worker | Capture the worker `proc_name` so later consumer spans can stamp `django_q2.worker` / `messaging.client.id`. |
| `pre_execute(func, task)` | Worker | Extract carrier, start CONSUMER span as child of the extracted context, attach as the current OTel context. |
| `post_execute_in_worker(func, task, exc_info)` | Worker | Set span status from `task["success"]`, record the exception of `exc_info`, re-inject the carrier with the CONSUMER span's traceparent (so the next chain link can parent under it), end CONSUMER span, detach context, record the `django_q2.task.duration` histogram. |
| `pre_chain_progress(task)` | Monitor | Extract the just-finished task's re-injected carrier and attach it as the current OTel context so the next `async_chain` link's PRODUCER span parents under the previous CONSUMER span. |
| `post_chain_progress(task)` | Monitor | Detach the context attached by `pre_chain_progress`. |

Because the consumer span is the current OTel context **during** task execution, any nested `async_task(...)` call inside a task automatically parents under it — that's how the cascading chain composes.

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
| `messaging.destination.name` | `task["cluster"]`, else the configured cluster name, else `"default"` | The PRODUCER span that reports a call which failed before `pre_enqueue` (see Caveats) skips the configured name and goes from the call's `cluster` straight to `"default"`. |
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
| `django_q2.timeout` | positive int (seconds) | per-task budget the Sentinel will enforce. Producer side: only when caller passed `timeout=`. Consumer side: caller value if present, otherwise `Conf.TIMEOUT` from Q_CLUSTER. Only a positive value is stamped: absent when the caller passed another one, such as `-1`, which is no timeout, and when neither source has any. |
| `django_q2.broker.type` | `"orm"` | the only broker django-q2-full-of-juice has. Span-side only — see "Metrics" notes for why it's not a histogram label. |
| `django_q2.state` | `"success"` / `"error"` | consumer span only; absent in the sync-error branch where `task["success"]` is unset — mirror of Celery's `celery.state` |
| `django_q2.attempt` | positive int | only when `task["attempt"]` is set — django-q2 stamps it on every delivery: `1` plus the attempts it has saved for the task. A task that fails and is delivered again goes `1`, `2`, `3`…; after an attempt that saved no row (the worker died before reporting it, the task is `cached`) it is `1` again. Absent in sync mode, where nothing goes through the broker. Stamped on attempt 1 too so dashboards can express `attempt > 1` without disambiguating "no retries" from "never delivered". Not added to histogram labels (same cardinality argument as `django_q2.broker.type`). |

Consumer spans get `Status(ERROR)` when `task["success"]` is `False`, with `str(exc)` of the outermost exception as `otel.status_description`, and one standard `exception` event per link in the `__cause__` / `__context__` chain. `raise B from A` lands two events (one each for `B` and `A`), each addressable by `exception.type` in dashboards. `add_note()` annotations are surfaced in `exception.stacktrace`. Backends like Jaeger, Tempo, and Grafana render these events as the span's error details.

## Metrics

| Metric | Type | Unit | Labels | Recorded by |
|---|---|---|---|---|
| `django_q2.task.duration` | histogram | `s` (seconds) | `messaging.destination.name`, `django_q2.func`, `status` (`"success"` / `"error"`) | Consumer — wall-clock time inside the worker (the user's function). |
| `django_q2.publish.duration` | histogram | `s` (seconds) | same as above | Producer — wall-clock time of the publish (`broker.enqueue` + signing in async mode; full inline run in sync mode). Measured from `pre_enqueue` to `post_enqueue`. |

Plumb a meter provider with `DjangoQ2Instrumentor().instrument(meter_provider=...)`, or rely on the global one set by `opentelemetry.metrics.set_meter_provider(...)`. Cardinality is bounded intentionally: task name and task id are deliberately **not** labels — they would explode any non-trivial workload. Operators can split a slow broker (`publish.duration` rising, `task.duration` flat) from slow workers (the inverse) without leaving the same dashboard.

`django_q2.broker.type` is also deliberately **not** a metric label: every histogram series would carry the same value.

## Scheduled & cron tasks

`schedule(...)` (one-off `ONCE`, minutely/hourly/daily, `CRON`, …) is dispatched by django-q2's scheduler, which calls `async_task` for each due run (`django_q/scheduler.py`). So scheduled and cron tasks are instrumented exactly like a direct call — producer span, consumer span, the full attribute pack, and both duration histograms all apply.

The one difference is trace shape. The scheduler runs in the cluster process, which has no inbound request context, so **each scheduled run roots its own fresh trace** rather than hanging off an HTTP request. `django_q2.group` and `django_q2.chain_length` are still stamped, so a scheduled task that fans out into a chain stays pivotable by group.

## What the cluster does for itself

With a database or a cache instrumentation active, everything a cluster does on its own would become a trace: the queue poll, the status, the search for due schedules, and the queries that save and acknowledge each task. The instrumentor keeps those out. On PostgreSQL, an idle cluster emits no span, and a busy one emits the PRODUCER and CONSUMER spans, what runs beneath them, and what your code does. Before you drop a filter of your own, see the end of this section.

In the processes of a cluster, and only while no span is current, the other OpenTelemetry instrumentations are suppressed during:

- a query that names `django_q_ormq`, `django_q_schedule` or `django_q_task`;
- the opening of a database connection, and the `SELECT 1` of `CONN_HEALTH_CHECKS`;
- the saving of the cluster's status in the cache.

The broker's `INSERT` stays, under the PRODUCER span, and so do the queries that run under a task's CONSUMER span, whichever table they are on. The queries a hook or a receiver makes on any other table stay too. In every other process (web, management commands) nothing is hidden.

To do this, the instrumentor wraps three methods of Django's database layer in every instrumented process. Outside a cluster they check the name of the process and nothing else, and `routine.py` can appear in the traceback of a database error. `uninstrument()` puts them back, unless something else has patched the same method since.

What this hides from you, inside the cluster and while no span is current:

- **A query of your own that names one of those three tables**: `Task.objects.filter(...)` in a hook or in a `post_save` receiver of `Task`, but also a `JOIN` from a model of yours, or the name in a comment. It applies to a thread that a task starts too, since the CONSUMER span is usually not current there. To keep such a query in your traces, make a span current around it.
- **What your code runs while the cluster opens a connection**: `connection_created` receivers, or a custom database backend that fetches its password. If contexts propagate to threads (`ThreadingInstrumentor`, or Python's `thread_inherit_context`), a thread started there loses the spans of every instrumentation for as long as it lives.
- **What your `execute_wrapper` functions run** around one of the cluster's own queries.

What still shows up:

- the saving of a `cached` task's result, if the cache is instrumented;
- the `SELECT 1` that Django sends after a query fails;
- the `statement_timeout` commands that django-q2 sends when someone else holds a schedule's lock.

## Caveats

- **Publish timing.** The span and the histogram come from the `pre_enqueue` / `post_enqueue` pair, whichever reference to `async_task` the caller holds. What to know about it:
  - The measured interval starts at `pre_enqueue`, not at the entry of `async_task`: what the function does before the signal (building the task dict, `get_broker`) is outside the span and the histogram.
  - `exc_info` reports whatever exception is leaving `async_task`. In sync mode that includes a failure of the inline run and of anything it enqueued inline in turn, so a PRODUCER span can end with `ERROR` for a failure further down.
  - **Receiver order.** Django calls the receivers of both signals in connection order. The instrumentor's `pre_enqueue` receiver stays where `instrument()` connected it, and its `post_enqueue` receiver is moved ahead of the ones already connected, so the pair sits as close to the publish as it can. What follows for receivers of your own:
    - A `pre_enqueue` receiver connected before `instrument()` runs before the PRODUCER span exists: the current span there is the caller's. Connected after `instrument()`, it sees the PRODUCER span.
    - `post_enqueue` receivers run after the PRODUCER span has ended, with the caller's context current.
    - A receiver that brackets the publish with a context of its own (attach on `pre_enqueue`, detach on `post_enqueue`) has to be connected **before** `instrument()`. Connected later, it detaches after the instrumentor did and brings the ended PRODUCER span back as the current one. The wrapper (next item) undoes that when the call returns. For a caller that bypasses the wrapper it lasts until the scope around the call ends and puts its own context back; with no scope around the call (a management command, a thread of your own) it lasts for as long as the thread lives, and each publish that follows hangs from the one before.
  - **A wrapper around `async_task` is the safety net.** It opens no span around the call. When a call that went through it ends, it puts the caller's context back whatever happened in between, and it closes a publish whose `post_enqueue` never arrived (an exception raised asynchronously while the signal was being dispatched): that span ends with no status, no histogram point is recorded and a warning is logged. A caller that imported `async_task` before `instrument()` bypasses the wrapper and has no such net. In that rare case the span is not ended and no histogram point is recorded for that publish. The span remains the current one until the scope around the call ends and puts its own context back — the span of the request, the CONSUMER span of the task that made the call — and what is started in between hangs from it. With no scope around the call, it remains current for as long as the thread (or asyncio task) lives. A copy of the context taken while it is current (an asyncio task created there, a thread started with that context) keeps it for as long as the copy is in use. Publishes that follow in the same thread are not affected otherwise: each is paired, timed and closed on its own. The instrumentor keeps the unended span and its reference to the task dict until the publish that encloses it closes or `uninstrument()` runs in that thread.
  - `uninstrument()` closes the publishes that are open in the thread that calls it. One that another thread has open at that moment through a reference that bypasses the wrapper stays open, since nothing is connected to close it anymore: don't tear the instrumentation down while other threads are enqueuing.
  - A call that fails before the instrumentor's `pre_enqueue` receiver sees it (`async_task` raising before it sends the signal, a receiver connected earlier raising) is reported by the wrapper: an `ERROR` PRODUCER span with the static attributes and a `status="error"` histogram point, created when the call ends. A caller that bypasses the wrapper gets nothing for such a call.
- django-q2 forks workers; OpenTelemetry SDK background threads (e.g. `BatchSpanProcessor`) do not survive `os.fork`. Either bootstrap the SDK with the `opentelemetry-instrument` CLI (each worker initializes its own SDK on import; this instrumentor still needs your own `instrument()` call there — see [Setup options](#setup-options)) or configure your tracer provider from a `post_spawn` handler.
- `task["hook"]` is only stamped as `django_q2.hook` when it's a dotted-path string. django-q2 also accepts a callable hook, but `repr`-ing a function pointer leaks a memory address that's useless for grouping or filtering, so the callable case is intentionally skipped.
- The `django_q2.worker` / `messaging.client.id` attribute is captured from the first `post_spawn` signal in each worker process. django-q2 fires that signal at the top of the worker loop (both for forked workers and `sync=True`), so the attribute is present on every consumer span in normal use. It is absent only if `pre_execute` is fired manually (e.g. by tests) before any `post_spawn` ran.

# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.6.0] - 2026-12-24

**Breaking:** Python 3.14 is now the oldest version supported. What is emitted is the same as with 0.5.0.

### Added
- Support for Django 6. Django 5.2 is still supported, from 5.2.11 on.

### Removed
- Support for Python 3.12 and 3.13. On them, pip keeps installing 0.5.0.

## [0.5.0] - 2026-12-24

**Breaking:** the only library supported is [`django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice), from 0.5.0 on. With such a release installed, what is emitted is the same as with 0.4.0, except for the fix below. If you come from `django-q2`, or from a `django-q2-full-of-juice` older than 0.4.0, the changes in publish timing listed under 0.3.0 now apply to you. From `django-q2`, so does what 0.2.0 lists for the fork: the links of a chain in one trace, one `exception` event per cause, and `django_q2.attempt`.

### Removed
- **Support for the original `django-q2` and for `django-q2-full-of-juice` < 0.5.0.** With either of them, or when `django-q2` has overwritten or removed the files of the fork, `instrument()` logs an error and instruments nothing. To move from `django-q2`, uninstall it before you install `django-q2-full-of-juice`: both ship the same `django_q` package.
- What existed only for them: the PRODUCER span opened by the `async_task` wrapper, the near-zero-duration fallback span, and the exception read out of the text of `task["result"]`. A receiver of `post_execute_in_worker` gets the exception itself, and so does the instrumentor. The wrapper stays, as the safety net it has been since 0.3.0.
- The values of `django_q2.broker.type` other than `"orm"`, which is the only broker `django-q2-full-of-juice` 0.5.0 has. The attribute is still on every span.

### Changed
- The `instruments-any` extra is now `instruments` and lists only `django-q2-full-of-juice>=0.5.0`. It is still not a runtime dependency: install it yourself.

### Fixed
- `django_q2.timeout` is no longer on the CONSUMER span of a task enqueued with a `timeout` that isn't positive, such as `-1`, which is no timeout. It carried the timeout of the cluster, and still does on the tasks that an older release has already queued.

## [0.4.0] - 2026-12-22

### Changed
- **The cluster's own routine no longer produces spans.** With a database or a Redis instrumentation active, the queue poll, the cluster's status, the search for due schedules and the bookkeeping of each task and schedule were root CLIENT spans, hundreds per minute on an idle cluster. They are now suppressed: with the ORM broker on a database such as PostgreSQL, an idle cluster emits nothing. The PRODUCER and CONSUMER spans, what runs beneath them (the broker's `INSERT`, the queries of a task) and the queries of hooks and receivers on other tables are unchanged. It is automatic, on upstream `django-q2` and on the fork, and there is no option to set.
- **Some of it still shows up**, above all the polling of the other brokers (the `BLPOP` of the Redis one) and a few statements on SQLite. Before you drop a filter of your own, check the list in [What the cluster does for itself](https://github.com/tinuvi/opentelemetry-instrumentation-django-q2-full-of-juice/blob/0.4.0/README.md#what-the-cluster-does-for-itself), in the README.
- **Some spans of yours are hidden along with it**, only in the processes of a cluster and only while no span is current:
  - a query that names `django_q_ormq`, `django_q_schedule` or `django_q_task`, such as one made by a hook;
  - what your code runs while the cluster opens a connection, such as a `connection_created` receiver;
  - what an `execute_wrapper` function of yours runs around one of the cluster's own queries.

## [0.3.0] - 2026-12-18

### Added
- Publish timing from the `pre_enqueue` / `post_enqueue` signal pair. When the installed `django_q` exposes `post_enqueue` ([`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) ≥ 0.4.0), the PRODUCER span opens on `pre_enqueue` and ends on `post_enqueue`, and `django_q2.publish.duration` is recorded there. Both signals fire inside `async_task`, so the publish is timed whichever reference to the function the caller holds — a module that ran `from django_q.tasks import async_task` before `instrument()` no longer gets a near-zero-duration span and no histogram point. Nested publishes (a task run inline in sync mode that enqueues another, the monitor enqueuing the next `async_chain` link) each pair their own two signals. Span name, kind and attributes, and the metric's name, unit and labels are unchanged.
- Without `post_enqueue` (upstream `django-q2`, `django-q2-full-of-juice` < 0.4.0) nothing changes: the span and the histogram keep coming from the `async_task` wrapper, exactly as in 0.2.1.

### Changed
All of the following applies only when the installed `django_q` sends `post_enqueue`.
- **Callers that hold a reference to `async_task` taken before `instrument()`** (the near-zero-duration fallback span until now):
  - The PRODUCER span covers the publish and is the current context while it lasts. Spans created directly during the publish, such as the broker's `INSERT`, are now its children; they used to be its siblings. (The task run inline in sync mode already hung from it, through the carrier.)
  - A failed enqueue ends the span with `ERROR` status and an `exception` event. The fallback span carried no status.
  - `django_q2.publish.duration` gets a point for the call (`status="error"` on failure). There was none.
  - `messaging.destination.name` is resolved as for calls that go through the wrapper: `task["cluster"]`, else the configured cluster name, else `"default"`. The fallback span reported `"default"` whenever the call named no cluster.
- **Callers that go through the wrapper**: the span and the histogram now start at `pre_enqueue` instead of at the entry of `async_task`, so what the function does before the signal (building the task dict, `get_broker`) is no longer part of either, nor a child of the span.
- **A call that fails before the instrumentor's `pre_enqueue` receiver sees it** (`async_task` raising before it sends the signal, a receiver connected earlier raising) is still reported by the wrapper with an `ERROR` span and a `status="error"` point, but the span is now created when the call ends. It used to be the current context during the call.
- `pre_enqueue` receivers connected before `instrument()` run before the PRODUCER span exists: the current span there is the caller's. For calls that went through the wrapper it used to be the PRODUCER span. Receivers connected after `instrument()` see the PRODUCER span, as before.
- The instrumentor's `post_enqueue` receiver is placed ahead of the receivers already connected to that signal, so a receiver that raises can't keep the span open. Other `post_enqueue` receivers run after the PRODUCER span has ended, with the caller's context current. A receiver that attaches a context of its own on `pre_enqueue` and detaches it on `post_enqueue` has to be connected before `instrument()` — see the README caveats.
- The `async_task` wrapper stays installed and no longer opens the span in this mode. It puts the caller's context back when the call ends and closes a publish whose `post_enqueue` never arrived: that span ends without a status, no histogram point is recorded and a warning is logged.

### Fixed
- The package failed to import on Python 3.12 and 3.13 with a `SyntaxError`, since 0.2.0: an `except` clause listed two exception types without parentheses, which only Python 3.14 parses. The formatter now targets the oldest supported Python, and a test parses the package with that grammar.
- The README presented zero-code activation through the `opentelemetry-instrument` CLI as working. It does not work, in this release or in the earlier ones: the CLI activates instrumentors before Django has loaded its apps, and this one fails there (`ImproperlyConfigured` or `AppRegistryNotReady`, depending on whether `DJANGO_SETTINGS_MODULE` is already in the environment). The README now says so and shows what to do instead (call `instrument()` from `AppConfig.ready()`, and set `OTEL_PYTHON_DISABLED_INSTRUMENTATIONS=django_q2` when the process runs under the CLI). The behaviour itself is unchanged.
- Constructing `DjangoQ2Instrumentor()` again no longer resets the state of the live instrumentation. `BaseInstrumentor` is a singleton whose `__init__` runs on every construction, so the documented `DjangoQ2Instrumentor().uninstrument()` teardown forgot that the chain-progress signals were connected and left their receivers behind, and any later `DjangoQ2Instrumentor()` dropped the resolved broker type, the worker name and the bookkeeping of the tasks in flight.

## [0.2.1] - 2026-07-17

### Changed
- Removed the hard runtime dependency on `django-q2`. The instrumented library is now declared only via the `instruments-any` extra (the upstream OpenTelemetry contrib convention — `opentelemetry.instrumentation.dependencies` reads the `extra == "instruments-any"` markers), so `django-q2` no longer ships in the wheel's `Requires-Dist`. Consumers must install exactly one `django_q` provider themselves — either upstream `django-q2` or the [`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) fork — because both ship the same `django_q` import package under different PyPI names and installing both silently clobbers `site-packages`. Releases up to and including `0.2.0` keep the old hard dependency in their published metadata (PyPI artifacts are immutable); upgrade to receive the fix. Fixes [#3](https://github.com/tinuvi/opentelemetry-instrumentation-django-q2-full-of-juice/issues/3).

## [0.2.0] - 2026-05-20

### Added
- Optional `async_chain` continuity for the [`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) fork. When the fork's `pre_chain_progress` / `post_chain_progress` signals are importable, the instrumentor connects to them so every chain link lands on the same trace as the chain head — the next link's PRODUCER span parents under the previous link's CONSUMER span, matching the in-task `async_task(...)` cascade shape. Each consumer's `post_execute_in_worker` re-injects `task["otel_carrier"]` with the consumer span's traceparent so the monitor process has the right context to restore on the next link. On upstream `django-q2` (no chain-progress signals) the import is skipped silently and behavior is unchanged: chain links 2..N still start fresh traces.
- Dependency check now accepts *either* `django-q2 >= 1.10.0` (upstream) *or* `django-q2-full-of-juice >= 0.1.0` (drop-in fork — same `django_q` import package under a different PyPI distribution name). `DjangoQ2Instrumentor` overrides `_check_dependency_conflicts` with an any-of list so installing the fork instead of upstream no longer trips `BaseInstrumentor`'s default all-of check and silently no-ops `instrument()`.
- `django_q2.attempt` attribute on producer and consumer spans when the [`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) fork's pusher stamps `task["attempt"]` on dequeue — `1` on first delivery, `N >= 2` on re-deliveries (the broker re-pops tasks whose lock expired without an ack). Stamped on attempt 1 too so dashboards can filter `attempt > 1` without confusing "no retries" with "no instrumentation"; absent on upstream `django-q2 1.10.x` and in sync mode (pusher is bypassed). Deliberately not added to the histogram labels: most tasks succeed on attempt 1 so the column would be a constant on every series, and removing a metric label later is a breaking change for downstream dashboards.

### Changed
- Failed-task `exception` events on the consumer span now prefer the live `sys.exc_info()` triple when the [`tinuvi/django-q2-full-of-juice`](https://github.com/tinuvi/django-q2-full-of-juice) fork forwards it as a kwarg on `post_execute_in_worker`. The instrumentor calls `span.record_exception(exc)` per link in the `__cause__` / `__context__` chain, so a `raise B from A` emits one event per cause (each addressable via `exception.type`) and Python 3.11+ `exc.add_note()` annotations surface in `exception.stacktrace`. `otel.status_description` is now `str(exc)` on the outermost exception. On upstream `django-q2` (no `exc_info` kwarg) and on malformed triples the existing single-event string-parse fallback (`parse_worker_result()`) runs unchanged, so the consumer span stays meaningful in both worlds. Dashboards keyed on the exact event count for failures may now see N events instead of 1 on the fork; queries filtering by `exception.type` still work.

## [0.1.0] - First release

### Added
- Initial project scaffolding for `opentelemetry-instrumentation-django-q2-full-of-juice`.
- `DjangoQ2Instrumentor` wired against django-q2's `pre_enqueue`, `pre_execute`, `post_execute_in_worker`, and `post_spawn` signals.
- Producer span (`async_task/<func>`, `SpanKind.PRODUCER`) opened by a `wrapt` wrapper around `django_q.tasks.async_task` so it brackets the whole call — including `broker.enqueue` and the signing roundtrip — and carries a real broker-publish duration. The trace context is injected into `task["otel_carrier"]` so it survives pickling and ships through the broker. A fallback path also emits a near-zero-duration PRODUCER span when the wrap was bypassed by a pre-instrument `from django_q.tasks import async_task` so trace shape stays correct.
- Consumer span (`run/<func>`, `SpanKind.CONSUMER`) started from `pre_execute` as a child of the extracted carrier context and activated as the current OTel context for the duration of the task — nested `async_task(...)` calls inside a task automatically parent under it, enabling end-to-end cascading.
- Consumer span status: `ERROR` with the underlying message when `task["success"]` is `False`; defensive about the sync-error branch in `django_q/worker.py` that emits `post_execute_in_worker` before `task["success"]`/`result` are set.
- Standard OTel `exception` event on the consumer span for failed tasks: parses the `"{e} : {traceback}"` string django-q2 stashes in `task["result"]` into `exception.type`, `exception.message`, and `exception.stacktrace` attributes so Jaeger/Tempo/Grafana surface the traceback natively.
- Messaging semantic-convention attributes on every span: `messaging.system="django_q2"`, `messaging.operation.type` (`publish` / `process` from `MessagingOperationTypeValues`), `messaging.destination.name` (cluster name or `"default"`), `messaging.message.id`, plus `django_q2.task.name`, `django_q2.func`, and `django_q2.group`.
- `messaging.message.conversation_id` attribute (semconv) on producer and consumer spans, mirroring `django_q2.group` so generic messaging dashboards group related messages without knowing the django-q2-specific key.
- `django_q2.*` attribute pack on producer and consumer spans, derived from the task dict: `django_q2.cached`, `django_q2.sync`, `django_q2.ack_failure`, `django_q2.hook` (only when it's a string — callables are skipped), `django_q2.iter_count` (positive int), `django_q2.chain_length` (from a list-shaped `chain`).
- `django_q2.worker` and `messaging.client.id` attributes on consumer spans, captured once per worker process from `post_spawn`'s `proc_name`. Not stamped on producer spans (the producer doesn't know which worker will pick the task up).
- `django_q2.timeout` attribute on producer and consumer spans, holding the per-task budget in seconds. Only stamped when the value is a positive integer — `None`/`0` are never written so dashboards can express `duration / timeout` headroom ratios and `duration ≥ timeout` "killed by timeout vs real error" filters without a NULL-handling clause. Producer side reads `task["timeout"]` only (the producer doesn't see worker config). Consumer side prefers `task["timeout"]` and falls back to `Conf.TIMEOUT` from the worker's Q_CLUSTER settings — the budget the Sentinel actually enforces when the caller didn't override.
- `django_q2.broker.type` attribute on every PRODUCER and CONSUMER span. Resolved once at `_instrument()` time from django-q2's broker-selection precedence (`Conf.BROKER_CLASS` → `IRON_MQ` → `SQS` → `ORM` → `MONGO` → `redis` default). Lets operators split observability by backend without out-of-band metadata. Deliberately not added to metric labels — single-broker fleets (the common case) would carry a constant column on every histogram series forever, and removing a label later is a breaking change for downstream dashboards.
- `django_q2.state` attribute on every CONSUMER span — `"success"` when `task["success"]` is `True`, `"error"` when it's `False`. Mirrors Celery's `celery.state` so dashboards can split terminal outcomes without parsing the OTel status code. Deliberately left absent in the sync-error branch (`task["success"]` not set) so the attribute never lies.
- `django_q2.task.duration` histogram metric (unit: seconds, labels: `messaging.destination.name`, `django_q2.func`, `status="success"|"error"`) recorded once per consumer task. `_instrument(meter_provider=...)` accepts a meter provider.
- `django_q2.publish.duration` histogram (unit: seconds, labels: `messaging.destination.name`, `django_q2.func`, `status="success"|"error"`) recorded from the `async_task` wrap. Producer-side counterpart of `django_q2.task.duration` — lets operators tell a slow broker (`publish.duration` high, `task.duration` normal) from slow workers.
- Tracer and meter both created with `schema_url="https://opentelemetry.io/schemas/1.34.0"` so collectors can resolve attribute transformations against a known semconv baseline.
- `__version__` resolved at import time via `importlib.metadata.version("opentelemetry-instrumentation-django-q2-full-of-juice")` so the value the tracer/meter stamp on every span and metric follows the installed wheel's metadata automatically. The publish workflow runs `poetry version $TAG_NAME` against `pyproject.toml` only; without `importlib.metadata` the runtime value would lag the release tag.
- `_uninstrument()` disconnects every signal handler, unwraps `async_task`, and clears the per-task context store.
- Per-task context storage helpers in `opentelemetry_instrumentation_django_q2.utils`.
- `parse_worker_result()` helper in `opentelemetry_instrumentation_django_q2.utils` for extracting `(message, exception_type, stacktrace)` from a worker failure string.
- Test scaffolding (`tests/testapp/`) with a minimal Django settings module wired to `django-q2` in `sync=True` mode, plus a regression test for `instrument()` idempotency — a second `instrument()` call must not double-fire signal handlers.

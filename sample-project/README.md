# sample-project

A minimal Django application that uses `django-q2` and the
`opentelemetry-instrumentation-django-q2-full-of-juice` library. It exists to be
driven by the Playwright E2E suite under `../playwright/` — never published, never
shipped.

Two variants share this project:

- The **default** stack (`web` + `worker`) builds from `Dockerfile` and runs
  the library against upstream `django-q2`. This is what `docker compose up`
  brings up by itself.
- The **juice** stack (`juice-web` + `juice-worker`, behind the `juice` Docker
  Compose profile) builds from `Dockerfile.juice` and swaps upstream
  `django-q2` for the `django-q2-full-of-juice` PyPI fork — which adds the
  signals the instrumentor relies on for publish timing (`post_enqueue`) and
  for cross-link `async_chain` continuity (`pre_chain_progress` /
  `post_chain_progress`). Activate it with `docker compose --profile juice up`.

## Layout

```
sample-project/
├── Dockerfile          # Upstream image — library + `django-q2` from PyPI
├── Dockerfile.juice    # Juice-fork image — same library, `django-q2-full-of-juice` from PyPI
├── docker-compose.yml  # jaeger + collector + web + worker (default); + juice-web + juice-worker behind the `juice` profile
├── manage.py
├── sample/             # Django project (settings, urls, wsgi, asgi)
├── tasks_app/          # Django app: tasks, views, OTel bootstrap
└── scripts/            # start-web.sh, start-worker.sh
```

The build context for both Dockerfiles is the **repo root** (one level up) so the
sample can install the library from source. See `docker-compose.yml`.

## Stack

- **Jaeger all-in-one** (`jaegertracing/all-in-one:1.63.0`) — runs the OTLP receivers
  (gRPC `:4317`, HTTP `:4318`) and the Query API + UI on `:16686`. No OTel Collector
  in between; the sample's web and worker push directly into Jaeger via OTLP gRPC.
- **web** — Django `runserver` on `:8000`, exposing `POST /api/enqueue/` and `GET
  /health/`.
- **worker** — `python manage.py qcluster` with 2 worker processes, and a SQLite
  instrumentation (`SAMPLE_INSTRUMENT_DATABASE`) that shows which queries of the
  cluster get a span.
- Shared sqlite at `/data/db.sqlite3` (WAL) for the django-q2 ORM broker.

## Run

From the `sample-project/` directory:

```bash
# Default — upstream `django-q2` stack only
docker compose up --build

# Default + juice-fork stack (sharing the same Jaeger + collector)
docker compose --profile juice up --build
```

The juice stack listens on `:8001` (vs `:8000` for upstream), writes to Jaeger
under service names `juice-web` / `juice-worker`, and keeps its own sqlite
volume so the two ORM brokers don't collide.

Then in another terminal:

```bash
# Enqueue a cascading chain (HTTP → producer → consumer → producer → consumer)
curl -X POST http://localhost:8000/api/enqueue/ \
  -H 'Content-Type: application/json' \
  -d '{"task": "cascade_two", "args": ["hello"], "trigger_span": "demo-cascade-two"}'

# Open Jaeger UI:
open http://localhost:16686
# Service = sample-web, Operation = demo-cascade-two

# Or query Jaeger's HTTP API directly:
curl "http://localhost:16686/api/traces?service=sample-web&operation=demo-cascade-two&limit=1" | jq
```

Tear down:

```bash
docker compose down --volumes
```

## HTTP surface

| Method | Path             | Body                                                                              | Purpose                                  |
|--------|------------------|-----------------------------------------------------------------------------------|------------------------------------------|
| GET    | `/health/`       | —                                                                                 | Compose healthcheck for the web service. |
| POST   | `/api/enqueue/`  | `{"task": "<name>", "args": [...], "kwargs": {...}, "trigger_span": "<name>"}`    | Enqueue a registered task. Returns `{"task_id", "task", "trace_id"}`. |
| POST   | `/api/enqueue-early-import/` | same as `/api/enqueue/`                                              | Enqueue through a reference to `async_task` bound before `instrument()` ran (see `tasks_app/models.py`). |

`trigger_span` becomes the operation name of the HTTP root span — Playwright passes a
unique value per scenario so it can query Jaeger for exactly that trace.

Registered task names: `noop`, `add`, `boom`, `cascade_two`, `cascade_three`. They mirror
`tests/fixtures.py` so the same scenarios exercised in the unit suite are reproducible
end-to-end against a real `django-q2` cluster.

## How spans get to Jaeger

`tasks_app.apps.TasksAppConfig.ready()` runs in every process (web and each forked
worker), configures a `TracerProvider` with a `SimpleSpanProcessor` + the OTLP gRPC
exporter, and calls `DjangoQ2Instrumentor().instrument()`. The exporter reads its
endpoint from `OTEL_EXPORTER_OTLP_ENDPOINT` (set in `docker-compose.yml`).

`SimpleSpanProcessor` is used deliberately — it flushes synchronously, so it has no
background thread to die during django-q2's `fork()`. Production code should use
`BatchSpanProcessor` and re-initialize the SDK inside the `post_spawn` signal handler
(see `HANDOFF.md §7`).

## Caveats

- sqlite + WAL is used so two processes can share `/data/db.sqlite3`. Fine for the
  harness — not a recommendation. Use PostgreSQL or Redis for anything real.
- `runserver`'s auto-reloader can fork twice; the AppConfig guard against re-init keeps
  that safe.
- Jaeger all-in-one's in-memory store loses traces when the container restarts. The
  Playwright suite uses per-test `trigger_span` names so test order is irrelevant.

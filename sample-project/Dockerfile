# Build context MUST be the repo root so we can install the library from source.
# See sample-project/docker-compose.yml for the wiring.
FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /lib

# --- Install the library (editable) from the workspace source ---
RUN pip install --upgrade pip && \
    pip install poetry==2.4.1 && \
    poetry config virtualenvs.create false --local

COPY pyproject.toml poetry.lock LICENSE README.md ./
COPY opentelemetry_instrumentation_django_q2 ./opentelemetry_instrumentation_django_q2

# The instrumented library isn't a runtime dependency (issue #3), so `--only main`
# doesn't bring it. Pinned to the oldest release supported.
RUN poetry install --no-root --only main && \
    pip install "django-q2-full-of-juice==0.5.0" && \
    pip install --no-deps -e .

# --- Sample-only runtime deps (OTLP gRPC exporter to Jaeger, and the worker's
# database instrumentation) ---
# Kept out of the library's pyproject — it's the sample that needs to ship spans,
# not the library itself. One command, so that pip picks releases that go together.
RUN pip install "opentelemetry-exporter-otlp-proto-grpc~=1.30" opentelemetry-instrumentation-psycopg "psycopg[binary]>=3.2,<4"

# --- Add the sample project on top ---
WORKDIR /app
COPY sample-project ./

RUN chmod +x ./scripts/*.sh

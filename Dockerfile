FROM python:3.14-slim

WORKDIR /app

RUN pip install --upgrade pip && \
    pip install poetry==2.4.1 && \
    poetry config virtualenvs.create false --local

COPY poetry.lock pyproject.toml LICENSE ./

RUN poetry install --no-root --with dev

# Which distribution provides `django_q` to the suite. Empty keeps the one
# Poetry's dev group installs, upstream `django-q2`. The
# `integration-tests-juice` service passes a `django-q2-full-of-juice`
# requirement instead; the two ship the same import package, so the first has to
# go before the second comes in.
ARG DJANGO_Q_PROVIDER=""
RUN if [ -n "$DJANGO_Q_PROVIDER" ]; then \
        pip uninstall --yes django-q2 && pip install "$DJANGO_Q_PROVIDER"; \
    fi

COPY . ./

# Install the project itself (editable, no deps) so importlib.metadata can resolve
# `__version__` at runtime. version.py reads the version via package metadata; without
# this step the dist-info wouldn't exist and import would raise PackageNotFoundError.
RUN pip install --no-deps -e .

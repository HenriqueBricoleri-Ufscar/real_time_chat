
# syntax=docker/dockerfile:1

ARG PYTHON_IMAGE=python:3.14.10-slim

# -----------------------------------------------------------------------------
# Dependencies
# -----------------------------------------------------------------------------

FROM ${PYTHON_IMAGE} AS dependencies

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /build

COPY requirements-runtime.txt ./requirements-runtime.txt

RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir \
        -r requirements-runtime.txt

# -----------------------------------------------------------------------------
# Runtime
# -----------------------------------------------------------------------------

FROM ${PYTHON_IMAGE} AS runtime

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app \
        --home-dir /app --create-home app

WORKDIR /app

COPY --from=dependencies /opt/venv /opt/venv

COPY --chown=app:app app ./app
COPY --chown=app:app frontend ./frontend
COPY --chown=app:app run.py ./run.py

USER app

EXPOSE 5000

# Readiness checks both Redis and the Redis Pub/Sub subscriber.
HEALTHCHECK --interval=10s --timeout=5s --start-period=20s --retries=5 \
    CMD python -c "from urllib.request import urlopen; urlopen('http://127.0.0.1:5000/health/ready', timeout=3).read()"

# run.py initializes:
# - Flask
# - RedisSubscriber
# - EventDispatcher
# - PresenceCleanupWorker

CMD ["python", "run.py", "5000"]

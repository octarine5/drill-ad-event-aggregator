# syntax=docker/dockerfile:1.6

# ---- Builder stage: install dependencies into a virtualenv ----
FROM python:3.12-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build

# Create a virtualenv we can copy into the final image.
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt \
 && pip install --no-cache-dir gunicorn==23.0.0

# ---- Runtime stage ----
FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH" \
    APP_HOME=/app \
    DATA_DIR=/var/lib/ad-aggregator \
    PORT=8080

# Create non-root user
RUN groupadd --system --gid 10001 app \
 && useradd --system --uid 10001 --gid app --home-dir /home/app --create-home app \
 && mkdir -p ${APP_HOME} ${DATA_DIR} \
 && chown -R app:app ${APP_HOME} ${DATA_DIR}

# Copy virtualenv from builder
COPY --from=builder /opt/venv /opt/venv

WORKDIR ${APP_HOME}

# Copy application source (owned by non-root user)
COPY --chown=app:app . ${APP_HOME}

USER app

EXPOSE 8080

# Healthcheck hitting the app's /v1/health endpoint.
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
  CMD python -c "import urllib.request,sys; \
import os; \
url=f'http://127.0.0.1:{os.environ.get(\"PORT\",\"8080\")}/v1/health'; \
sys.exit(0 if urllib.request.urlopen(url,timeout=3).status==200 else 1)" || exit 1

# Use gunicorn in production; app factory is `app:build_app`.
CMD ["sh", "-c", "exec gunicorn --bind 0.0.0.0:${PORT} --workers ${GUNICORN_WORKERS:-2} --threads ${GUNICORN_THREADS:-4} --timeout 60 'app:build_app()'"]

# File Sharing platform -- production container image.
#
# Runs the Flask coordinator (server_app.py) under gunicorn. The application
# factory create_app() is used via gunicorn's factory syntax. State is held
# in-process, so the server MUST run as a SINGLE worker (multiple workers
# would each keep their own, unshared client/transfer state); concurrency and
# long-lived SSE streams are served by threads instead.
FROM python:3.12-slim

# Keep Python lean and unbuffered for clean container logs.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    FILESHARE_ROOT=/data/shared_root

WORKDIR /app

# Runtime Python deps. Only what the coordinator server needs at runtime:
#   flask     -> the app + werkzeug (transitive)
#   psutil    -> richer admin storage panel (falls back to stdlib if absent)
#   gunicorn  -> production WSGI server
RUN pip install --no-cache-dir \
        "flask>=3.0" \
        "psutil>=5.9" \
        "gunicorn>=21.2"

# Application code (templates/ and static/ are needed for the web UI).
COPY server_app.py ./
COPY templates/ ./templates/
COPY static/ ./static/

# Runtime data lives under /data (shared root) and /app/reports; create them
# and run as an unprivileged user that owns the writable paths.
RUN mkdir -p /data/shared_root /app/reports \
    && useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /app /data
USER appuser

EXPOSE 8080

# Single worker (shared in-memory state) + threads for concurrent requests and
# SSE streams; timeout 0 keeps long-lived event streams alive.
CMD ["gunicorn", \
     "--workers", "1", \
     "--threads", "16", \
     "--worker-class", "gthread", \
     "--timeout", "0", \
     "--bind", "0.0.0.0:8080", \
     "server_app:create_app()"]

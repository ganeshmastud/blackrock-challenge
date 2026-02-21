# ─────────────────────────────────────────────────────────────────────────────
# Stage 1 – dependency builder
#   Installs packages into an isolated prefix so the final image copies only
#   the installed wheels, not the build toolchain.
# ─────────────────────────────────────────────────────────────────────────────
FROM python:3.11-slim AS builder

WORKDIR /build

# System-level build deps (needed by some wheels; stripped in final stage)
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

RUN pip install --upgrade pip \
 && pip install --prefix=/install --no-cache-dir -r requirements.txt


# ─────────────────────────────────────────────────────────────────────────────
# Stage 2 – final runtime image
# ─────────────────────────────────────────────────────────────────────────────
FROM python:3.11-slim AS runtime

LABEL maintainer="blackrock-challenge"
LABEL description="BlackRock Retirement Savings API with loguru request tracing"

# Non-root user for security best practice
RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

# Copy installed packages from builder
COPY --from=builder /install /usr/local

# ── Copy application source ──────────────────────────────────────────────────
# Project layout on host:
#   app/
#     main.py        ← FastAPI app
#     helpers.py     ← ceiling_100, parse_dt, calc_remanent
#     models.py      ← Pydantic models
#   test/
#     test_blackrock_api.py
#   Dockerfile
#   docker-compose.yml
#   requirements.txt
# ────────────────────────────────────────────────────────────────────────────
WORKDIR /app

COPY app/main.py    .
COPY app/helpers.py .
COPY app/models.py  .

# Logs directory – mounted as a volume in production so logs persist across
# container restarts. The app writes app.log here.
RUN mkdir -p /app/logs && chown appuser:appgroup /app/logs

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    LOG_LEVEL=INFO \
    PORT=8000

USER appuser

EXPOSE 8000

# Healthcheck – hits FastAPI's auto-generated OpenAPI JSON endpoint
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/docs')" \
    || exit 1

# main.py defines the FastAPI instance as `app`
CMD ["uvicorn", "main:app", \
     "--host", "0.0.0.0", \
     "--port", "8000", \
     "--workers", "2", \
     "--log-level", "warning"]
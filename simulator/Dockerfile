# FrostGuard telemetry simulator — container image
#
# Build (from this directory):
#   docker build -t frostguard-telemetry-simulator:1.0.0 .
#
# The image is stateless: all configuration is injected via environment
# variables (see env_variables.json) and no local disk state survives a
# restart. SIGTERM is handled in-app: stop emitting, flush, close producer.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple \
    PIP_TRUSTED_HOST=pypi.tuna.tsinghua.edu.cn

WORKDIR /app

# Dependencies first (layer caching): install from the mandatory mirror.
COPY requirements.txt ./
RUN pip install --no-cache-dir --upgrade pip -i https://pypi.tuna.tsinghua.edu.cn/simple \
    && pip install --no-cache-dir -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple

# Runtime files.
#   src/     — application package (entrypoint: python -m src.main)
#   scripts/ — offline test-data exporter; resolves the project root via
#              sys.path, so it must live at the same level as src/.
COPY src ./src
COPY scripts ./scripts

# Documentation / provenance (non-functional, keeps the image self-describing).
COPY README.md ./README.md

# Run as a non-root user (container-friendly, stateless).
RUN useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /app
USER appuser

# Health probe target for liveness/readiness (port from HEALTH_PORT).
EXPOSE 8080

# SIGTERM is handled in-app: stop emitting, flush, close producer.
ENTRYPOINT ["python", "-m", "src.main"]

FROM ghcr.io/astral-sh/uv:latest AS uv

FROM python:3.12-slim AS builder

COPY --from=uv /uv /uvx /bin/

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY blobforge/ ./blobforge/
COPY evaluators/marker1/pyproject.toml evaluators/marker1/uv.lock ./evaluators/marker1/
COPY evaluators/marker1/adapter.py ./evaluators/marker1/adapter.py

# The worker itself needs only BlobForge; Marker and its CPU torch live in the
# adapter's own locked environment, which the recipe command runs with uv.
RUN uv sync --frozen --no-dev --extra metrics \
    && uv sync --frozen --project evaluators/marker1

FROM python:3.12-slim

ARG BLOBFORGE_BUILD_REVISION=unknown

# poppler-utils provides pdftotext, which pdf-enrichment/v1 requires at exactly
# 25.03.0 (Debian 13's version); the rest are Marker's native dependencies.
RUN apt-get update && apt-get install -y --no-install-recommends \
    poppler-utils \
    libgl1 \
    libglib2.0-0 \
    libgomp1 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=uv /uv /uvx /bin/
WORKDIR /app
COPY --from=builder /app /app

# The adapter must import BlobForge and Marker from its own environment alone.
RUN /app/evaluators/marker1/.venv/bin/python -I -c \
    "import runpy; runpy.run_path('/app/evaluators/marker1/adapter.py', run_name='probe')" \
    && pdftotext -v 2>&1 | grep -q 'version 25.03.0'

ENV PATH="/app/.venv/bin:$PATH" \
    BLOBFORGE_BUILD_REVISION="${BLOBFORGE_BUILD_REVISION}" \
    PYTHONUNBUFFERED=1 \
    UV_CACHE_DIR=/tmp/uv-cache \
    HF_HOME=/var/cache/blobforge/huggingface \
    TORCH_HOME=/var/cache/blobforge/torch

VOLUME ["/var/cache/blobforge"]
ENTRYPOINT ["blobforge"]
CMD ["recipe-worker", "--provider", "marker"]

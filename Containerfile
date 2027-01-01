FROM ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f AS uv

FROM python:3.12-slim-trixie@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS builder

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

FROM python:3.12-slim-trixie@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76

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

# The worker runs with a read-only root filesystem, so every runtime download
# must land in the cache volume. XDG_CACHE_HOME moves Surya's model cache
# (platformdirs' user cache) there; HF and torch get theirs explicitly.
ENV PATH="/app/.venv/bin:$PATH" \
    BLOBFORGE_BUILD_REVISION="${BLOBFORGE_BUILD_REVISION}" \
    PYTHONUNBUFFERED=1 \
    UV_CACHE_DIR=/tmp/uv-cache \
    XDG_CACHE_HOME=/var/cache/blobforge \
    HF_HOME=/var/cache/blobforge/huggingface \
    TORCH_HOME=/var/cache/blobforge/torch

# The adapter must import BlobForge and Marker from its own environment alone.
# Marker fetches its rendering font into its own package directory on every
# converter construction unless it exists, so fetch it here, while that
# directory is still writable, and fail the build if any cache path would
# resolve outside the volume.
RUN /app/evaluators/marker1/.venv/bin/python -I -c \
    "import runpy; runpy.run_path('/app/evaluators/marker1/adapter.py', run_name='probe')" \
    && /app/evaluators/marker1/.venv/bin/python -I -c \
    "import os; from marker.util import download_font; from marker.settings import settings; from surya.settings import settings as surya; download_font(); assert os.path.getsize(settings.FONT_PATH) > 0, settings.FONT_PATH; assert surya.MODEL_CACHE_DIR.startswith('/var/cache/blobforge/'), surya.MODEL_CACHE_DIR" \
    && pdftotext -v 2>&1 | grep -q 'version 25.03.0'

VOLUME ["/var/cache/blobforge"]
ENTRYPOINT ["blobforge"]
CMD ["recipe-worker", "--provider", "marker"]

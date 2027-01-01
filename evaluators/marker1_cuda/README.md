# Marker 1.10.2 on CUDA

The adapter environment of the canonical `marker-1.10.2-enriched-v2` recipe:
Marker 1.10.2 with torch 2.10.0+cu128. Every package it shares with
`evaluators/marker1/uv.lock` (the CPU recipe) is held at that lock's version,
so the two recipes differ only in torch and CUDA. The adapter itself is
`evaluators/marker1/adapter.py`.

The recipe names this lock's BLAKE3 digest: any change to `uv.lock` needs a
new recipe. The adapter refuses a GPU below compute capability 8.0 or without
native bfloat16. See `docs/phase0_canonical_recipes.md`.

    uv sync --frozen --project evaluators/marker1_cuda

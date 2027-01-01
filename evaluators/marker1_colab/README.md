# Marker 1.10.2 on a Colab GPU (evaluation only)

Measures whether a Google Colab GPU is worth using as the host for BlobForge's
Marker jobs. The findings and the decision it feeds are in
`docs/marker_host_colab.md`.

The benchmark converts a **synthetic** PDF only: no real book, no coordinator,
no token.

| File | Purpose |
| --- | --- |
| `pyproject.toml`, `uv.lock` | Marker 1.10.2 with CUDA 12.8 torch 2.10.0. Every package shared with `evaluators/marker1/uv.lock` is held at that lock's version, so the two differ only in torch, Triton and the NVIDIA libraries. |
| `make_synthetic_pdf.py` | Writes a deterministic rulebook-like PDF: two columns, headings, lists, stat tables, sidebars, illustrations, and raster-only pages (meant to force OCR, but their digital footer makes Marker skip it). The default (`--pages 40`) gives 31 pages, 2 of them raster, `sha256:7c05d2cf…feee`. |
| `bench_marker.py` | Times model load, a cold and a warm conversion (seconds per page, peak VRAM and RSS) with the production adapter's Marker settings, and compares GPU and CPU Markdown page by page. |
| `colab_marker_benchmark.ipynb` | The Colab notebook that runs all of the above and, optionally, probes whether Poppler 25.03.0 can run in the Colab VM. |

The worker that converts the real backlog is `colab_marker_worker.ipynb`, with
`preflight.py` (a test conversion before any job is claimed) and
`netbird_forward.py` (access to the private coordinator). See "The worker
notebook" in `docs/marker_host_colab.md`.

## Running it

1. Open `colab_marker_benchmark.ipynb` in Colab (File → Open notebook →
   GitHub, `tionis/BlobForge`), or upload it.
2. Runtime → Change runtime type → **L4**. Run all cells. Repeat on a **T4**
   and, if compute units allow, an **A100**.
3. Each run ends by downloading `marker-colab-<gpu>-<UTC time>.zip`. Put the
   archives under `.blobforge-migration/evaluations/marker-colab/` and
   disconnect the runtime.

An L4 run takes about 20–30 minutes (install, model download, two GPU
conversions, a short CPU reference), about 0.6–0.9 compute units.

Locally (any CUDA machine):

```bash
uv sync --frozen --project evaluators/marker1_colab
uv run --project evaluators/marker1_colab python evaluators/marker1_colab/make_synthetic_pdf.py synthetic.pdf
uv run --project evaluators/marker1_colab python evaluators/marker1_colab/bench_marker.py synthetic.pdf --device cuda
```

## What it does not measure

- `pdf-enrichment/v1` alignment. It needs Poppler `pdftotext` 25.03.0 exactly;
  Colab's Ubuntu 24.04 ships 24.02, and conda-forge has no 25.03.0 build. The
  notebook's last optional cell tests a Debian 13 userland through `udocker`.
- Output quality. GPU output is a different recipe from the CPU recipe (see the
  doc); the comparison only shows how far the numerics move the Markdown.

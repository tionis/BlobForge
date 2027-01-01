# Phase 0 Canonical Recipes

Status: **Approved by Eric, 2027-01-01**, with the decisions recorded in
"Decisions" at the end. The Phase 0 recipe checkbox in `TODO.md` is ticked
once the approved `-v2` recipes are installed; until then the sections below
remain the analysis the decisions were made on.

Date: 2027-01-01

Related: `conversion_program_roadmap.md`, `pdf_enrichment_pipeline.md`,
`marker1_composite_recipe.md`, `recipe_lifecycle.md`,
`phase0_scoring_rubric.md`, `phase0_adjudication_set.md`

## Purpose

Phase 0 asks for canonical recipes for enrichment-only and composite
conversion: exact model and tool identities, and every output-affecting
setting. Both recipes already exist in `blobforge/recipes/` and run in
production. This draft does three things:

1. proposes which packaged recipes are the canonical ones for the evaluation;
2. lists every identity and setting they depend on, including those the
   recipe JSON leaves implicit;
3. proposes a revised composite recipe (a new major, `-v2`) that closes the
   gaps, and lists the decisions it needs.

Nothing here changes a packaged recipe. An approved revision becomes a new
file and digest; the frozen recipes and their artifacts stay as they are.

Items marked **[guess]** were inferred without running anything. Items marked
**[verify]** must be checked on the deployed worker image before approval.

## Proposed canonical set

| Role | Recipe | Digest | Proposal |
| --- | --- | --- | --- |
| Enrichment-only | `pdf-enrichment-v1.json` | `blake3:0e7e6c1b…a569` | Accept as canonical unchanged |
| Composite, local baseline | `marker-1.10.2-enriched-v1.json` | `blake3:8f299a92…976c` | Keep frozen; evaluate it, but promote a `-v2` for the canonical role |
| Composite, local extraction base | `marker-1.10.2-v1.json` | `blake3:621e4816…d6ee` | Extraction base of the above; not a standalone candidate |
| Hosted challenger | `mistral-ocr-4.1-wiki-v10.json` | `blake3:26e76b3c…c3b6` | Evaluate as a challenger, not a canonical recipe |
| Hosted challenger | `datalab-convert-accurate-wiki-v1.json` | `blake3:fcc851f8…a502` | Evaluate as a challenger, not a canonical recipe |

Full digests (recomputed from the packaged canonical JSON on 2027-01-01):

```text
pdf-enrichment-v1.json                blake3:0e7e6c1ba4bb6a8920a58cd08fe3c957bd48b729cbccc5733ffec3d47876a569
marker-1.10.2-v1.json                 blake3:621e4816ac7fdd2d730c7fbdc61b8a309cbf50f40c600e0455005bd25c63d6ee
marker-1.10.2-enriched-v1.json        blake3:8f299a9230dc20143695f0f67517e3ae1edd3f3a8b060f6aa6f418465662976c
mistral-ocr-4.1-v1.json               blake3:982a97ca1d45f5a0ac30dd8c7507efb594688d1b949f406ef4620f3352e723c7
mistral-ocr-4.1-wiki-v10.json         blake3:26e76b3c668006337f26347b04a4ba913ce6444d38d48905df08ca8ff76dc3b6
datalab-convert-accurate-v1.json      blake3:c1dc8c06bf29a7a5f1639a4a0bdfc8be1250745d5f6e13438c68b1e38df9bc6f
datalab-convert-accurate-wiki-v1.json blake3:fcc851f8e84d0c22e44200208ccd50d76319c5aec6d3bc1de6bc9b026d3ac502
```

"Canonical" here means the local, private, reproducible reference every other
candidate is compared against. The hosted recipes are provider-managed
(`mutable-alias` / `provider-managed` models) and cannot meet a pinned-model
bar, so they stay challengers whatever they score.

## Enrichment-only: `pdf-enrichment/v1`

The recipe is already frozen and fully specified; every output-affecting
threshold sits in its JSON (see `pdf_enrichment_pipeline.md`).

Identities:

| Component | Identity | Where it is pinned |
| --- | --- | --- |
| PDF evidence | Poppler `pdftotext -bbox-layout` 25.03.0 | Recipe JSON; execution fails closed on any other version |
| OCR | none | Recipe JSON (`ocr: false`) |
| Alignment | `poppler-anchor-bounded-word-alignment-v2`, generation 2 | Recipe JSON (named algorithm) |
| Segmentation | `markdown-blocks-v1` | Recipe JSON |
| Packaging | MDAF v1, shared builder | Recipe JSON (`artifact`) |

Gaps, none of which changes output today:

- The algorithm names are version labels, not code digests. A code change that
  alters output under the same name would go unnoticed except by the repeat-run
  identity checks. Proposal: keep the rule that any output change needs a new
  generation, and add a golden-output regression fixture per generation (the
  canary set already gives identical MDAF identities on repeat).
- Poppler comes from the Debian package of the unpinned `python:3.12-slim`
  base image. The fail-closed version check makes this safe (a base image
  update stops the worker instead of changing output), but it fails late.
  Proposal: pin the base image by digest in `Containerfile`.
- The Python and Poppler build details are runtime provenance, not recipe
  identity. That matches the contract and needs no change.

Proposal: accept `pdf-enrichment-v1.json` as the canonical enrichment-only
recipe as it stands.

## Composite: `marker-1.10.2-enriched-v1`

This is Marker 1.10.2 extraction (`marker-1.10.2-v1.json`) followed by the
frozen `pdf-enrichment/v1` alignment, described in
`marker1_composite_recipe.md`. It is the worker image's only conversion.

### Tool identities (from `evaluators/marker1/uv.lock`)

| Package | Version | Note |
| --- | --- | --- |
| `marker-pdf` | 1.10.2 | Direct pin in `pyproject.toml` and recipe JSON |
| `surya-ocr` | 0.17.1 | Lock only; not named in the recipe JSON |
| `torch` | 2.10.0+cpu (CPU index) | Direct pin; device decides the dtype, see below |
| `transformers` | 4.57.6 | Lock only |
| `pdftext` | 0.6.3 | Lock only; Marker's native text layer |
| `pypdfium2` | 4.30.0 | Lock only; renders the page images |
| `pillow` | 13.0.0 | Override (`pillow>=13.0.0`) for the security floor |
| Poppler | 25.03.0 | Via `pdf-enrichment/v1`, fails closed |

Only `marker-pdf` and Poppler are in the recipe JSON. The rest are fixed by
`uv sync --frozen` against the committed lock, so they are reproducible, but
the recipe digest does not change when the lock does.

### Model identities

The recipe records `marker-1.10.2-default-models` with resolution
`mutable-alias`, and each artifact carries a `mutable-model-alias` warning.
Surya 0.17.1's defaults (read from its `settings.py`) are dated checkpoint
paths on Datalab's model host:

| Model | Default checkpoint |
| --- | --- |
| Text detection | `s3://text_detection/2025_05_07` |
| Foundation / recognition | `s3://text_recognition/2025_09_23` |
| Layout | `s3://layout/2025_09_23` |
| Table recognition | `s3://table_recognition/2025_02_18` |
| OCR error detection | `s3://ocr_error_detection/2025_02_18` |

Marker also downloads its rendering font (`GoNotoCurrent-Regular.ttf`) from
`https://models.datalab.to/artifacts`.

The dated paths are much better than an alias, but Surya's downloader only
checks that the files in the remote `manifest.json` exist; it verifies no
checksum. A republished checkpoint under the same date would change output
silently. **[verify]** Whether Datalab has ever republished a dated
checkpoint is unknown.

### Output-affecting settings

Set explicitly by the adapter (`evaluators/marker1/adapter.py`):

- `paginate_output: true`, with BlobForge's page separator;
- `extract_images: true`.

Left at Marker 1.10.2 / Surya 0.17.1 defaults, and therefore not in the
recipe JSON (defaults read from the 1.10.2 and 0.17.1 wheels):

| Setting | Default | Why it matters |
| --- | --- | --- |
| `use_llm` | false | An LLM pass would change text and tables |
| `force_ocr` | false | Forces OCR on every page |
| `strip_existing_ocr` | false | Drops an existing OCR text layer |
| `disable_ocr` | false | Marker still OCRs pages whose text layer it judges bad, so the composite is **not** OCR-free, unlike `pdf-enrichment/v1` |
| `disable_ocr_math` | false | Inline math recognition in OCR |
| `drop_repeated_text` | false | OCR de-duplication |
| `lowres_image_dpi` / `highres_image_dpi` | 96 / 192 | Layout and OCR input resolution |
| `OUTPUT_IMAGE_FORMAT` | JPEG | Extracted asset bytes |
| `DETECTOR_TEXT_THRESHOLD` / `DETECTOR_BLANK_THRESHOLD` | 0.6 / 0.35 | Text detection |
| `LAYOUT_IMAGE_SIZE`, `LAYOUT_SLICE_MIN`, `LAYOUT_SLICE_SIZE` | 768², 1500², 1200² | Layout slicing |
| `RECOGNITION_PAD_VALUE`, `FOUNDATION_PAD_TO_NEAREST` | 255, 256 | Recognition input |
| `FOUNDATION_MULTI_TOKEN_MIN_CONFIDENCE` | 0.9 | Recognition decoding |
| `MODEL_DTYPE` / `MODEL_DTYPE_BFLOAT` | float32 on CPU; on CUDA float16, with the foundation model in bfloat16 on sm80+ GPUs (float16 on a T4) | **The device changes the numerics** |

The last row matters most. The worker image installs CPU torch, so its output
is float32 today; a future CUDA worker (no CUDA image is built now) running
the same recipe digest would compute in float16 and bfloat16 (float16 only
on a T4) and can emit different Markdown; see `marker_host_colab.md`. The recipe does not distinguish them.

Environment variables can override every Surya/Marker setting above
(`pydantic-settings`), and the worker image does not clear them. The Quadlet
examples in `deploy/quadlet/` set none of them. **[verify]** that the
deployed Marker worker unit (in Gandalf) sets none either.

Batch sizes, worker counts, compile flags and cache paths are
performance-only and stay out of the recipe. **[guess]** `COMPILE_*` is
treated as performance-only; `torch.compile` can in principle change float
results, and it is off by default.

## Proposed revision: `marker-1.10.2-enriched-v2` (draft, not installed)

A new extraction major, because the pinned model set and device class are
extraction identity. It changes no output on today's CPU workers; it makes the
identity explicit and checkable. The sketch below lists the fields to add to
`marker-1.10.2-v1.json`'s successor; the enriched composite then points at
that base exactly as v1 does.

```json
{
  "schema": "dev.tionis.blobforge.recipe/v2",
  "engine": "marker-pdf",
  "generation": 2,
  "parameters": {
    "marker_pdf": "1.10.2",
    "surya_ocr": "0.17.1",
    "extract_images": true,
    "paginate_output": true,
    "use_llm": false,
    "force_ocr": false,
    "strip_existing_ocr": false,
    "disable_ocr": false,
    "disable_ocr_math": false,
    "drop_repeated_text": false,
    "lowres_image_dpi": 96,
    "highres_image_dpi": 192,
    "output_image_format": "JPEG",
    "detector_text_threshold": "0.6",
    "detector_blank_threshold": "0.35",
    "layout_image_size": "768x768",
    "layout_slice_min": "1500x1500",
    "layout_slice_size": "1200x1200",
    "recognition_pad_value": 255,
    "foundation_pad_to_nearest": 256,
    "foundation_multi_token_min_confidence": "0.9"
  },
  "runtime": {
    "device_class": "cpu",
    "model_dtype": "float32",
    "lock": "evaluators/marker1/uv.lock",
    "lock_digest": "blake3:<digest of the committed lock>"
  },
  "model": {
    "provider": "datalab",
    "resolution": "checksummed-snapshot",
    "checkpoints": {
      "text_detection": {"path": "s3://text_detection/2025_05_07", "manifest_digest": "blake3:<…>"},
      "text_recognition": {"path": "s3://text_recognition/2025_09_23", "manifest_digest": "blake3:<…>"},
      "layout": {"path": "s3://layout/2025_09_23", "manifest_digest": "blake3:<…>"},
      "table_recognition": {"path": "s3://table_recognition/2025_02_18", "manifest_digest": "blake3:<…>"},
      "ocr_error_detection": {"path": "s3://ocr_error_detection/2025_02_18", "manifest_digest": "blake3:<…>"}
    },
    "font": {"name": "GoNotoCurrent-Regular.ttf", "digest": "blake3:<…>"}
  }
}
```

Fractional values are strings because recipe JSON allows only safe integers
(see `AGENTS.md`, 2026-08-21).

`manifest_digest` is the BLAKE3 of a BlobForge-computed listing of every file
in the downloaded checkpoint directory with its own BLAKE3, not Datalab's
`manifest.json` (which has no checksums). Before conversion the adapter would
hash the model cache once per process and fail closed on any mismatch, the
same way `pdf-enrichment/v1` treats a wrong Poppler version. Filling in the
digests requires one model download on the worker image, not a conversion.

The adapter would also pass every listed setting explicitly instead of relying
on defaults, and reject a run whose torch device disagrees with
`device_class`. A CUDA recipe would be a separate recipe (`device_class:
cuda`, the dtypes and the GPU class) with its own digest and its own evaluation.

Compatibility: the v2 composite keeps `pdf-enrichment-v1` post-processing, so
the alignment side is identical. v1 artifacts stay valid and selectable. The
1,377 legacy enrichment derivatives are untouched: they come from
`pdf-enrichment/v1`, not this composite.

## Decisions (approved by Eric, 2027-01-01)

1. **Enrichment-only:** `pdf-enrichment-v1.json` is the canonical
   enrichment-only recipe, unchanged.
2. **Composite:** promote `marker-1.10.2-enriched-v2` before any Phase 3
   evaluation: checksummed checkpoints (one model download to fill in the
   digests) and every output-affecting setting passed explicitly. The frozen
   `-v1` stays installed, valid and selectable.
3. **Device class:** CUDA is the canonical composite device, with the
   foundation model in bfloat16 and therefore an sm80+ GPU class (L4, A100;
   a T4 computes float16 and cannot run it). CPU/float32 gets its own recipe
   ID (working name `marker-1.10.2-cpu-enriched-v2`), evaluated separately
   and never sharing a digest with the CUDA recipe.
4. **Lock identity:** new recipes name the BLAKE3 digest of their uv lock, so
   a lock bump forces a new recipe digest.
5. **Base images:** the worker image pins `python:3.12-slim` and
   `ghcr.io/astral-sh/uv` by digest.
6. **Marker 2 and Docling** stay Phase 2 evaluation candidates; neither is a
   canonical recipe now.

The preparation of `-v2` (checkpoint digests, explicit settings, pinned
images, lock digest) is tracked in `TODO.md`.

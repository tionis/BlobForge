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
examples in `deploy/quadlet/` set none of them. Checked 2027-01-01: the
deployed Gandalf role sets only `BLOBFORGE_COORDINATOR_URL`/`TOKEN`,
`TMPDIR` and `UV_CACHE_DIR` (checked by the Gandalf agent); the image adds
only cache paths (`XDG_CACHE_HOME`, `HF_HOME`, `TORCH_HOME`,
`UV_CACHE_DIR`); and BlobForge itself adds nothing: the `-v1` recipe's
adapter environment is empty and the runner passes the worker's environment
through unchanged (`blobforge/converters/runner.py`, `_adapter_environment`).
So `-v1` runs at the defaults today, but only because no one sets a variable;
the `-v2` adapter pins the settings itself.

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

## Packaged `-v2` recipes (2027-01-01)

Following the decisions below, the `-v2` recipes are packaged in
`blobforge/recipes/` and buildable with
`blobforge.recipe_runtime.marker1_enriched_v2_recipe(device_class)`:

```text
marker-1.10.2-v2.json                 blake3:c2109b14dff0a16491c9cba96ad85b929a3cca70c378d16d685f9e608d0163c7  (CUDA extraction)
marker-1.10.2-enriched-v2.json        blake3:953f45399736c153abe0f51903f5f6a81faf9e3ba4c0997337efce97fb6ad87f  (canonical composite)
marker-1.10.2-cpu-v2.json             blake3:c389639dda5415d6fb3139e3a9570669bb7a72e61d8d565bf7c46b09b02842e0  (CPU extraction)
marker-1.10.2-cpu-enriched-v2.json    blake3:cab7e55574b6c8beb5efe2c553622dc070f83b25b513f535d861049bb506cdee  (CPU composite)
```

What they pin, compared with the sketch above:

- **Settings.** Every Marker option (`marker_config`) and every
  output-affecting Surya/Marker setting (`surya_settings`, `marker_settings`)
  is in the extraction recipe, including the checkpoint paths, the
  detection, recognition, layout and table settings, PDF flattening,
  `FOUNDATION_MODEL_QUANTIZE`, the unset `FOUNDATION_MAX_TOKENS` /
  `FOUNDATION_CHUNK_SIZE`, and every `COMPILE_*` flag (off). The adapter
  sets them in the environment before importing Marker, so inherited
  variables and a stray `local.env` cannot change them, then reads the loaded
  settings back and fails on any difference. The pinned values equal the
  Marker 1.10.2 / Surya 0.17.1 defaults (checked in the CPU adapter
  environment), so `-cpu-v2` should reproduce `-v1` output on CPU.
- **Device.** `runtime.device_class` is `cuda` (CUDA 12.8, torch
  2.10.0+cu128; foundation bfloat16, the other models float16; compute
  capability 8.0 or higher with native bfloat16) or `cpu` (torch 2.10.0+cpu,
  float32). The adapter refuses a host without that device class, and a GPU
  without native bfloat16 (a T4), instead of letting Surya fall back to
  float16.
- **Checkpoints and font.** Each checkpoint is pinned by the SHA-256 of a
  BlobForge listing (`dev.tionis.blobforge.checkpoint-listing/v1`) of every
  file in its downloaded directory, `manifest.json` included, with each
  file's SHA-256 and size. The listings behind the digests are in
  `evaluators/marker1/checkpoints.json`, computed by
  `scripts/marker_checkpoint_digests.py` from a single streamed download.
  SHA-256, not the BLAKE3 the sketch used, because the adapter environment
  has no blake3 and must verify without BlobForge's dependencies
  (`blobforge/marker_checkpoints.py` is standard-library only). After the
  models load and before converting, the adapter verifies every checkpoint
  directory and the font and fails closed on a missing, extra or changed
  file. MDAF provenance records each checkpoint as a `pinned` model with its
  listing digest as checksum, and the `mutable-model-alias` warning is gone.
- **Lock.** The extraction recipe names its adapter lock and the lock's
  BLAKE3: `evaluators/marker1_cuda/uv.lock` for CUDA (the Colab evaluation
  lock without `reportlab`, every shared package at the CPU lock's version)
  and `evaluators/marker1/uv.lock` for CPU. The runtime builder refuses a
  lock that does not match, and runs the adapter with `uv run --frozen`.
- **Base images.** All three Containerfiles pin
  `python:3.12-slim-trixie` and `ghcr.io/astral-sh/uv:0.14.0` by digest.

Still implicit, accepted by Eric:

- **Approved (Eric, 2027-01-01):** batch sizes stay unpinned as performance-only. On a GPU,
  batching can change float results slightly (the Unlimited-OCR-2 SGLang
  finding); if the Phase 3 repeat runs on one GPU class are not stable,
  pin the batch sizes in a `-v3`.
- **Approved (Eric, 2027-01-01):** the attention implementation Transformers picks on CUDA (SDPA
  by default) is not pinned.
- The `-v2` recipes are packaged with deployment status `candidate` and are
  not installed in the coordinator or the worker image: there is no CUDA
  worker image yet, and the current worker keeps `-v1`. Installing them is a
  deployment step, not part of Phase 0.

## The `-v3` recipes

The first GPU benchmark showed that Marker drops the text of a scanned page
with a digital footer. `LineBuilder.check_layout_coverage` accepts a page's
text layer when at least 25% of its layout blocks overlap a text line, and the
footer blocks count: two footers next to an empty heading and body give 50%,
so OCR is skipped and the body is published empty. The `-v2` recipes had not
run anywhere, so `-v3` replaces them for conversion; `-v2` stays frozen.

```text
marker-1.10.2-v3.json                 blake3:cf1fc44aaf33a0fb2ca1dfc3a7150ef664d206e422317e827ac5697629f7548a  (CUDA extraction)
marker-1.10.2-enriched-v3.json        blake3:be8f643a1c6e009752f5208bf68ff4769d2d4c8ef90766c7c93c9920bd2fa238  (CUDA composite)
marker-1.10.2-cpu-v3.json             blake3:6fbc2ba8ec4c9bc1781cc9255b1212f6f054517265dab920778cb7781083ea35  (CPU extraction)
marker-1.10.2-cpu-enriched-v3.json    blake3:e9b25d936b75d7f1f8cd2ecc6a385291cd0e87626182db90bd77d91fb38ec68b  (CPU composite)
```

- **The one setting that changes:** `marker_config.excluded_for_coverage` is
  pinned to Marker's default list plus `PageHeader` and `PageFooter`.
- **Lost-text check (every Marker recipe):** the adapter reports a `lost-text`
  diagnostic naming the pages where the layout model found running text on at
  least 2% of the page and Marker returned none. It does not fail the job. The
  worker logs it and the coordinator stores it with the artifact.
- **Poppler:** the `-v2` and `-v3` runtimes refuse to start unless `pdftotext`
  is 25.03.0.

The coordinator installs the CUDA composite at startup but assigns no job to
it.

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

The resulting recipes are described in "Packaged `-v2` recipes" above.

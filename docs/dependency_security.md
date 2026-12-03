# Dependency security policy

BlobForge uses a universal `uv.lock`, so every version retained for any supported
Python or platform must be outside applicable advisory ranges. Security floors
are centralized in `[tool.uv].constraint-dependencies` rather than duplicating
transitive packages as public runtime dependencies. The regression test in
`tests/test_dependency_security.py` rejects any locked resolution below those
floors.

## Supported Python versions

The minimum supported Python version is 3.10. Python 3.9 selected
`marker-pdf 0.2.17` plus old urllib3, Torch, filelock, scikit-learn, and related
packages. Keeping that resolution would make a clean universal lock impossible.

The Marker adapter (`evaluators/marker1`) requires Python 3.12, the worker
image's version. Pillow 13, the first release covering the December 2026
Pillow advisories, needs Python 3.11, and Soup Sieve 4 needs 3.12; a lower
floor leaves vulnerable resolutions in that lock for interpreters BlobForge
never runs it on.

## Marker compatibility overrides

The project no longer depends on Marker; the adapter pins
`marker-pdf==1.10.2`. Marker 2 changes the conversion architecture and adds an
external Surya inference-server contract, so adopting it needs its own recipe.
Marker, torch and Pillow now resolve only in the adapter lock
(`evaluators/marker1/uv.lock`), which the floor test also checks. See
[Conversion runtime compatibility](conversion_runtime.md) (historical) for the adoption
criteria and worker preflight behavior.

`marker-pdf 1.10.2` and `surya-ocr 0.17.1` declare Pillow `<11`, while the first
release covering all current Pillow advisories is 12.2. BlobForge overrides
that stale cap to Pillow 13.0 or newer. This is an intentional compatibility
boundary and must be revalidated on Marker upgrades. Validation includes the
normal Marker import path and a complete conversion of `assets/lorem.pdf`; the
initial remediation passed with Pillow 12.3, and the move to Pillow 13.0
reproduced the earlier MDAF identity byte for byte.

Do not override Marker's Transformers `<5` cap. Surya 0.17.1 imports removed
Transformers 4 APIs including `transformers.onnx`, pruning helpers, and private
tokenizer helpers. Transformers 5 therefore breaks Marker before conversion.

## Non-applicable open advisories

These advisories in the Marker adapter lock cannot be fixed without breaking
conversion, and none crosses a BlobForge trust boundary:

- Transformers alerts 65 (`Trainer`), 66 and 67 (code execution while loading
  attacker-supplied model definitions), 239 (`save_pretrained` path traversal
  through chat template names) and 272 (custom generation code fetched from
  the Hub). Marker runs inference with the fixed Surya models of its release;
  a submitted PDF cannot select a model, and BlobForge never trains, saves a
  model or passes `custom_generate`. The fixes are all in Transformers 5,
  which Surya 0.17.1 cannot import.
- Torch alert 68 affects `torch.jit.script`, which neither BlobForge nor
  Marker's conversion path calls. Torch 2.10 is retained for the CUDA 12
  worker fleet.

Dismiss these as `not_used` once this policy and the patched locks are on the
default branch. Re-evaluate the dismissal if BlobForge adds user-selectable
models, training, TorchScript, or changes its Marker/Surya stack.

## Evaluation-only environments

`evaluators/docling`, `evaluators/marker2` and `evaluators/unlimited_ocr2` are
local evaluation environments: no image or worker installs them, and the floor
test does not check them. Their alerts do not affect production, but they run
on the operator's machines against downloaded PDFs, so patch them when they are
next used rather than dismissing them.

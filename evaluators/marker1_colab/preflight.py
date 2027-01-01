"""Convert the synthetic PDF with the CUDA recipe before claiming real jobs.

Exercises what a job needs on this host: the GPU class, the pinned models,
Poppler 25.03.0, MDAF packaging, and OCR of scanned pages with a digital
footer. Publishes nothing.

    python preflight.py synthetic.pdf
"""

from __future__ import annotations

import sys
import tempfile
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blobforge.converters import run_converter  # noqa: E402
from blobforge.recipe_runtime import marker1_enriched_v3_recipe  # noqa: E402

RASTER_HEADING = "CHAPTER NOTES"
RASTER_PAGES = 2


def problems(text: str, diagnostics) -> list[str]:
    found = [f"{item['code']}: {item.get('pages') or item.get('message')}" for item in diagnostics]
    headings = text.upper().count(RASTER_HEADING)
    if headings != RASTER_PAGES:
        found.append(f"OCR returned {headings} of {RASTER_PAGES} scanned pages")
    return found


def main(source: str, device_class: str = "cuda") -> int:
    recipe = marker1_enriched_v3_recipe(device_class)
    with tempfile.TemporaryDirectory() as temporary:
        output = Path(temporary) / "preflight.mdaf"
        result = run_converter(
            recipe.command, source, output, parameters=recipe.parameters, recipe=recipe.recipe,
            original_name="synthetic.pdf", environment=recipe.environment, timeout_seconds=1800,
        )
        with zipfile.ZipFile(output) as archive:
            text = archive.read("text.md").decode("utf-8")
    found = problems(text, result.diagnostics)
    print(f"converted in {result.elapsed_seconds:.0f} s, {len(text)} characters")
    for problem in found:
        print(f"PROBLEM {problem}")
    print("preflight failed" if found else "preflight passed")
    return 1 if found else 0


if __name__ == "__main__":
    raise SystemExit(main(*sys.argv[1:]))

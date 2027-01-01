"""Time Marker 1.10.2 on one PDF, on the GPU or the CPU, for the Colab evaluation.

It converts with the production adapter's Marker settings
(`evaluators/marker1/adapter.py`: paginated output with BlobForge's page
separator, images extracted, every other setting at its default) and records:

- model load time, a cold and a warm conversion time, seconds per page;
- peak GPU memory and peak process RSS;
- the runtime (GPU, driver, torch, CUDA, Surya's model dtype, CPU count, RAM);
- the Markdown of each run, so GPU and CPU output can be compared.

It does not run `pdf-enrichment/v1` (that needs Poppler 25.03.0, which Colab
lacks) and it publishes nothing: no coordinator, no tokens.

    python bench_marker.py synthetic.pdf --device cuda --out results/
    python bench_marker.py synthetic.pdf --device cpu --max-pages 6 --out results/
    python bench_marker.py --compare results/cuda results/cpu
"""

from __future__ import annotations

import argparse
import difflib
import hashlib
import json
import os
import platform
import resource
import subprocess
import sys
import time
from pathlib import Path

SEPARATOR = "<!-- blobforge-marker-page -->"


def _gpu() -> str | None:
    try:
        return subprocess.run(
            ["nvidia-smi", "--query-gpu=name,compute_cap,memory.total,driver_version", "--format=csv,noheader"],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def _mem_total_gib() -> float | None:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                return round(int(line.split()[1]) / 1024 / 1024, 1)
    except OSError:
        pass
    return None


def run(args: argparse.Namespace) -> int:
    # Surya reads the device when its settings module is imported.
    os.environ["TORCH_DEVICE"] = args.device
    import torch
    from marker.converters.pdf import PdfConverter
    from marker.models import create_model_dict
    from marker.output import text_from_rendered
    from surya.settings import settings as surya_settings

    if args.device == "cuda" and not torch.cuda.is_available():
        sys.exit("CUDA requested but torch sees no GPU")

    source = args.pdf.resolve()
    out = args.out / args.device
    out.mkdir(parents=True, exist_ok=True)

    config = {"paginate_output": True, "page_separator": SEPARATOR, "extract_images": True}
    if args.max_pages:
        config["page_range"] = list(range(args.max_pages))

    started = time.perf_counter()
    models = create_model_dict()
    load_seconds = time.perf_counter() - started

    runs = []
    for index in range(args.repeat):
        if args.device == "cuda":
            torch.cuda.synchronize()
            torch.cuda.reset_peak_memory_stats()
        started = time.perf_counter()
        rendered = PdfConverter(artifact_dict=models, config=config)(str(source))
        markdown, _ext, images = text_from_rendered(rendered)
        if args.device == "cuda":
            torch.cuda.synchronize()
        seconds = time.perf_counter() - started
        pages = markdown.count(SEPARATOR)
        name = f"run{index + 1}.md"
        (out / name).write_text(markdown, encoding="utf-8")
        runs.append({
            "seconds": round(seconds, 2),
            "pages": pages,
            "seconds_per_page": round(seconds / pages, 3) if pages else None,
            "markdown": name,
            "markdown_sha256": hashlib.sha256(markdown.encode()).hexdigest(),
            "images": len(images),
            "peak_vram_gib": (round(torch.cuda.max_memory_allocated() / 2**30, 2)
                              if args.device == "cuda" else None),
        })
        print(f"run {index + 1}: {pages} pages in {seconds:.1f} s "
              f"({runs[-1]['seconds_per_page']} s/page)", flush=True)

    result = {
        "source": {"name": source.name, "sha256": hashlib.sha256(source.read_bytes()).hexdigest()},
        "device": args.device,
        "max_pages": args.max_pages,
        "model_load_seconds": round(load_seconds, 2),
        "runs": runs,
        "peak_rss_gib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**20, 2),
        "runtime": {
            "gpu": _gpu() if args.device == "cuda" else None,
            "python": platform.python_version(),
            "torch": torch.__version__,
            "torch_cuda": torch.version.cuda,
            # Surya 0.17.1 loads detection, table and OCR-error models in
            # MODEL_DTYPE (float16 on CUDA) and the foundation model in
            # bfloat16 where the GPU has native bf16 (sm80+), else float16.
            "surya_model_dtype": str(surya_settings.MODEL_DTYPE),
            "surya_foundation_dtype": str(
                surya_settings.MODEL_DTYPE_BFLOAT
                if args.device != "cuda" or torch.cuda.is_bf16_supported(including_emulation=False)
                else surya_settings.MODEL_DTYPE
            ),
            "surya_device": str(surya_settings.TORCH_DEVICE_MODEL),
            "cpu_count": os.cpu_count(),
            "mem_total_gib": _mem_total_gib(),
            "platform": platform.platform(),
        },
    }
    (out / "result.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0


def _pages(markdown: str) -> list[str]:
    return [page.strip() for page in markdown.split(SEPARATOR)]


def compare(left: Path, right: Path) -> int:
    """Per-page text similarity between two result directories' first runs."""
    a = json.loads((left / "result.json").read_text())
    b = json.loads((right / "result.json").read_text())
    pages_a = _pages((left / a["runs"][0]["markdown"]).read_text(encoding="utf-8"))
    pages_b = _pages((right / b["runs"][0]["markdown"]).read_text(encoding="utf-8"))
    count = min(len(pages_a), len(pages_b))
    rows = []
    for i in range(count):
        ratio = difflib.SequenceMatcher(None, pages_a[i], pages_b[i], autojunk=False).ratio()
        rows.append({"page_chunk": i, "identical": pages_a[i] == pages_b[i], "similarity": round(ratio, 4)})
    summary = {
        "left": str(left), "right": str(right), "compared_chunks": count,
        "identical_chunks": sum(r["identical"] for r in rows),
        "mean_similarity": round(sum(r["similarity"] for r in rows) / count, 4) if count else None,
        "chunks": rows,
    }
    print(json.dumps(summary, indent=2))
    (left.parent / f"compare-{left.name}-{right.name}.json").write_text(json.dumps(summary, indent=2) + "\n")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("pdf", nargs="?", type=Path)
    parser.add_argument("--device", choices=("cuda", "cpu"), default="cuda")
    parser.add_argument("--max-pages", type=int, help="convert only the first N pages")
    parser.add_argument("--repeat", type=int, default=2, help="conversions after one model load (default 2)")
    parser.add_argument("--out", type=Path, default=Path("results"))
    parser.add_argument("--compare", nargs=2, type=Path, metavar=("LEFT", "RIGHT"))
    args = parser.parse_args()
    if args.compare:
        return compare(*args.compare)
    if not args.pdf:
        parser.error("a PDF is required unless --compare is given")
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())

"""Pinned Marker 1.10 compatibility adapter with explicit page boundaries."""

from __future__ import annotations

import json
import os
import re
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
if str(REPOSITORY) not in sys.path:
    sys.path.insert(0, str(REPOSITORY))

from blobforge.enrichment.align import (  # noqa: E402
    align_markdown_to_pdf,
    validate_alignment_publication,
)
from blobforge.enrichment.pdf import extract_pdf_evidence, poppler_version  # noqa: E402
from blobforge.marker_checkpoints import verify_checkpoints, verify_file  # noqa: E402


def _blobforge_version() -> str:
    """BlobForge is imported from the checkout, not installed in this venv."""
    try:
        return version("blobforge")
    except PackageNotFoundError:
        text = (REPOSITORY / "pyproject.toml").read_text(encoding="utf-8")
        return re.search(r'(?m)^version\s*=\s*"([^"]+)"', text).group(1)


CONTRACT = "dev.tionis.blobforge.converter-bundle/v1"
SEPARATOR = "<!-- blobforge-marker-page -->"
PAGE_RE = re.compile(r"\{(\d+)\}" + re.escape(SEPARATOR))
MARKDOWN_LINK_RE = re.compile(r"(!?\[[^\]]*\]\()([^\)\s]+)(\))")


class HostMismatch(RuntimeError):
    """The host cannot run the recipe's pinned device class."""


def _setting_env(value) -> str:
    if isinstance(value, (dict, list, bool)):
        return json.dumps(value)
    return str(value)


def _apply_settings(settings: dict) -> None:
    """Set every pinned Marker/Surya setting before either package is imported.

    Both read their settings from the environment (pydantic-settings, which
    also reads a ``local.env`` found above the working directory). Explicit
    environment values win over that file; an unset (``None``) setting is
    removed so nothing inherited can set it.
    """
    for name, value in settings.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = _setting_env(value)


def _check_settings(loaded, pinned: dict, label: str) -> None:
    for name, expected in pinned.items():
        actual = getattr(loaded, name)
        if isinstance(expected, str) and isinstance(actual, float):
            matches = actual == float(expected)
        else:
            matches = actual == expected
        if not matches:
            raise HostMismatch(f"{label} setting {name} is {actual!r}, the recipe pins {expected!r}")


def _check_device(runtime: dict) -> None:
    import torch

    device_class = runtime["device_class"]
    if device_class == "cpu":
        return
    if device_class != "cuda" or not torch.cuda.is_available():
        raise HostMismatch(f"the recipe needs device class {device_class}; no CUDA device is available")
    gpu = runtime.get("gpu", {})
    minimum = tuple(int(part) for part in gpu.get("min_compute_capability", "0.0").split("."))
    capability = torch.cuda.get_device_capability()
    if capability < minimum:
        raise HostMismatch(
            f"GPU compute capability {capability} is below the recipe's {minimum}"
        )
    if gpu.get("bf16_native") and not torch.cuda.is_bf16_supported(including_emulation=False):
        raise HostMismatch("the recipe needs native bfloat16; this GPU would fall back to float16")


def _runtime_config(config: dict) -> dict:
    """Marker's in-process config; the recipe keeps block types as names."""
    runtime = dict(config)
    names = runtime.get("excluded_for_coverage")
    if names is not None:
        from marker.schema import BlockTypes

        runtime["excluded_for_coverage"] = tuple(BlockTypes[name] for name in names)
    return runtime


# Blocks that hold running text, and the page share below which an empty one
# is more likely a phantom layout box than lost text.
TEXT_BLOCKS = frozenset(
    {"Caption", "Code", "Footnote", "Handwriting", "ListItem", "SectionHeader", "Text", "TextInlineMath"}
)
MIN_LOST_TEXT_AREA = 0.02


def _lost_text_pages(document) -> list[int]:
    """Zero-based pages where the layout found running text but none came out.

    Marker publishes such a block as nothing, without an error.
    """
    lost = []
    for page in document.pages:
        area = sum(
            block.polygon.intersection_pct(page.polygon) * block.polygon.area
            for block in page.contained_blocks(document)
            if block.block_type is not None
            and block.block_type.name in TEXT_BLOCKS
            and not block.html
            and not block.raw_text(document).strip()
        )
        if page.polygon.area and area / page.polygon.area >= MIN_LOST_TEXT_AREA:
            lost.append(page.page_id)
    return lost


def _lost_text_diagnostics(pages: list[int]) -> list[dict]:
    if not pages:
        return []
    return [
        {
            "severity": "warning",
            "code": "lost-text",
            "message": "The layout model found text on these zero-based pages, but Marker returned none for it.",
            "pages": pages,
        }
    ]


def _pinned_models(recipe: dict) -> list[dict]:
    model = recipe["model"]
    return [
        {
            "provider": model["provider"],
            "identifier": entry["path"],
            "revision": entry["path"].rsplit("/", 1)[-1],
            "checksum": entry["listing_digest"],
            "resolution": "pinned",
        }
        for _role, entry in sorted(model["checkpoints"].items())
    ] + [
        {
            "provider": model["provider"],
            "identifier": model["font"]["name"],
            "checksum": model["font"]["sha256"],
            "resolution": "pinned",
        }
    ]


def _extract_marker_meta(rendered) -> dict:
    metadata = getattr(rendered, "metadata", {})
    if hasattr(metadata, "model_dump"):
        return metadata.model_dump(mode="json")
    if isinstance(metadata, dict):
        return metadata
    return {"value": str(metadata)}


def _strip_pages(markdown: str) -> tuple[str, list[dict]]:
    matches = list(PAGE_RE.finditer(markdown))
    if not matches:
        return markdown, []
    output = ""
    mappings = []
    cursor = 0
    current_page = None
    page_start = 0
    for match in matches:
        chunk = markdown[cursor : match.start()]
        output += chunk
        end = len(output.encode("utf-8"))
        if current_page is not None and end > page_start:
            mappings.append(_mapping(current_page, page_start, end))
        current_page = int(match.group(1))
        page_start = end
        cursor = match.end()
    output += markdown[cursor:]
    end = len(output.encode("utf-8"))
    if current_page is not None and end > page_start:
        mappings.append(_mapping(current_page, page_start, end))
    return output, mappings


def _mapping(page: int, start: int, end: int) -> dict:
    return {
        "document": {"start": start, "end": end},
        "source": {
            "source_id": "document",
            "selectors": [{"type": "interval", "unit": "page", "start": page, "end": page + 1}],
        },
        "confidence": 1,
        "method": "dev.tionis.blobforge/marker1-pagination",
    }


def _rewrite_assets(markdown: str, names: set[str]) -> str:
    def replace(match: re.Match[str]) -> str:
        prefix, target, suffix = match.groups()
        name = target.rsplit("/", 1)[-1]
        return f"{prefix}assets/{name}{suffix}" if name in names else match.group(0)

    return MARKDOWN_LINK_RE.sub(replace, markdown)


def main() -> int:
    request = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    if request.get("contract") != CONTRACT:
        raise ValueError("unsupported converter request contract")
    source = Path(request["source_path"])
    output = Path(request["output_dir"])
    data = output / "data"
    assets = data / "assets"
    native = data / "native"
    assets.mkdir(parents=True)
    native.mkdir()
    parameters = request.get("parameters", {})
    required_poppler = parameters.get("extractor_version")
    if required_poppler and poppler_version() != required_poppler:
        raise HostMismatch(f"the recipe needs pdftotext {required_poppler}, found {poppler_version()}")
    # A marker_recipe (the -v2 extraction recipes) pins every output-affecting
    # setting, the device class and the model checksums; without it the
    # adapter keeps the v1 behaviour of Marker's defaults.
    pinned = parameters.get("marker_recipe")
    if pinned:
        recipe_parameters = pinned["parameters"]
        _apply_settings({**recipe_parameters["surya_settings"], **recipe_parameters["marker_settings"]})
        config = {**recipe_parameters["marker_config"], "page_separator": SEPARATOR}
        if not (config["paginate_output"] and config["extract_images"]):
            raise ValueError("the adapter needs paginate_output and extract_images")
    else:
        config = {
            "paginate_output": True,
            "page_separator": SEPARATOR,
            "extract_images": bool(parameters.get("extract_images", True)),
        }
    from marker.converters.pdf import PdfConverter
    from marker.models import create_model_dict
    from marker.output import text_from_rendered

    if pinned:
        from marker.settings import settings as marker_settings
        from marker.util import download_font
        from surya.settings import settings as surya_settings

        _check_settings(surya_settings, recipe_parameters["surya_settings"], "Surya")
        _check_settings(marker_settings, recipe_parameters["marker_settings"], "Marker")
        _check_device(pinned["runtime"])
        download_font()
        verify_file(marker_settings.FONT_PATH, pinned["model"]["font"]["sha256"])
        models = create_model_dict()
        verify_checkpoints(surya_settings.MODEL_CACHE_DIR, pinned["model"]["checkpoints"])
    else:
        models = create_model_dict()

    lost_text_pages: list[int] = []

    class CheckedPdfConverter(PdfConverter):
        def build_document(self, filepath):
            document = super().build_document(filepath)
            lost_text_pages.extend(_lost_text_pages(document))
            return document

    rendered = CheckedPdfConverter(artifact_dict=models, config=_runtime_config(config))(str(source))
    markdown, _extension, images = text_from_rendered(rendered)
    markdown = _rewrite_assets(markdown, {Path(name).name for name in images})
    markdown, mappings = _strip_pages(markdown)
    (data / "text.md").write_text(markdown, encoding="utf-8")
    (native / "raw.md").write_text(markdown, encoding="utf-8")
    marker_meta = _extract_marker_meta(rendered)
    (native / "marker.json").write_text(
        json.dumps(marker_meta, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    evidence = extract_pdf_evidence(source)
    alignment = align_markdown_to_pdf(markdown, evidence, seed_mappings=mappings)
    enriched_mappings = [*mappings, *alignment.mappings]
    publication_errors = validate_alignment_publication(
        {"mappings": enriched_mappings}, alignment.report()
    )
    if publication_errors:
        raise ValueError(
            "Marker enrichment publication invariants failed: "
            + "; ".join(publication_errors)
        )
    (native / "pdf-evidence.json").write_text(
        json.dumps(evidence.as_json(), ensure_ascii=False, sort_keys=True, indent=2)
        + "\n",
        encoding="utf-8",
    )
    (native / "enrichment-report.json").write_text(
        json.dumps(alignment.report(), ensure_ascii=False, sort_keys=True, indent=2)
        + "\n",
        encoding="utf-8",
    )
    members = [
        {
            "path": "renditions/com.datalab.marker/metadata.json",
            "file": "data/native/marker.json",
            "role": "rendition",
            "media_type": "application/json",
            "namespace": "com.datalab.marker",
        },
        {
            "path": "renditions/com.datalab.marker/raw.md",
            "file": "data/native/raw.md",
            "role": "rendition",
            "media_type": "text/markdown",
            "namespace": "com.datalab.marker",
        },
        {
            "path": "renditions/org.freedesktop.poppler/pdf-evidence.json",
            "file": "data/native/pdf-evidence.json",
            "role": "rendition",
            "media_type": "application/json",
            "namespace": "org.freedesktop.poppler",
        },
        {
            "path": "extensions/dev.tionis.blobforge.pdf-enrichment/report.json",
            "file": "data/native/enrichment-report.json",
            "role": "extension",
            "media_type": "application/json",
            "namespace": "dev.tionis.blobforge.pdf-enrichment",
        },
    ]
    for name, image in sorted(images.items()):
        safe_name = Path(name).name
        image_path = assets / safe_name
        if hasattr(image, "mode") and image.mode != "RGB":
            image = image.convert("RGB")
        image.save(image_path)
        members.append(
            {
                "path": f"assets/{safe_name}",
                "file": f"data/assets/{safe_name}",
                "role": "asset",
                "media_type": "image/jpeg" if image_path.suffix.lower() in {".jpg", ".jpeg"} else "image/png",
            }
        )
    (data / "source-map.json").write_text(
        json.dumps({"mappings": enriched_mappings, "references": []}, indent=2)
        + "\n",
        encoding="utf-8",
    )
    bundle = {
        "contract": CONTRACT,
        "text_path": "data/text.md",
        "source_map": "data/source-map.json",
        "members": members,
        "tool": {"name": "marker-pdf", "version": version("marker-pdf")},
        "additional_tools": [
            {"name": "pdftotext", "version": evidence.extractor_version},
            {"name": "blobforge", "version": _blobforge_version()},
        ],
        "models": _pinned_models(pinned) if pinned else [
            {
                "provider": "datalab",
                "identifier": "marker-1.10.2-default-models",
                "resolution": "mutable-alias",
            }
        ],
        "parameters": {
            **config,
            "normalization_profile": "pdf-enrichment-v1",
            "recipe_digest": parameters.get("recipe_digest"),
        },
        "diagnostics": _lost_text_diagnostics(lost_text_pages) + ([] if pinned else [
            {
                "severity": "warning",
                "code": "mutable-model-alias",
                "message": "Marker/Surya model checkpoint checksums are not yet frozen.",
            }
        ]),
    }
    (output / "bundle.json").write_text(
        json.dumps(bundle, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

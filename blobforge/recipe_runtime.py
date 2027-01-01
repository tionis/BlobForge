"""Executable adapter metadata for exact, deployable conversion recipes."""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Mapping

from .mdaf import blake3_bytes, canonical_json_bytes


@dataclass(frozen=True)
class AdapterRecipe:
    key: str
    backend: str
    recipe: Mapping[str, Any]
    recipe_digest: str
    media_types: tuple[str, ...]
    artifact_type: str
    input_suffix: str
    command: tuple[str, ...]
    parameters: Mapping[str, Any]
    environment: Mapping[str, str]
    deployment_status: str
    input_kinds: tuple[str, ...] = ("source",)
    provider_account: str | None = None
    provider: str | None = None
    claim_unassigned: bool = True

    def capability(self) -> dict[str, Any]:
        value = {
            "backend": self.backend,
            "recipe_digest": self.recipe_digest,
            "recipe": dict(self.recipe),
            "media_types": list(self.media_types),
            "artifact_type": self.artifact_type,
            "input_kinds": list(self.input_kinds),
            "claim_unassigned": self.claim_unassigned,
        }
        if self.provider_account is not None:
            value["provider_account"] = self.provider_account
            value["provider"] = self.provider
        return value


def marker1_enriched_v1_recipe(
    *, repository: str | Path | None = None
) -> AdapterRecipe:
    """Build the pinned Marker 1 plus deterministic PDF-enrichment runtime."""
    root = Path(repository or Path(__file__).resolve().parent.parent).resolve()
    recipe_path = root / "blobforge" / "recipes" / "marker-1.10.2-enriched-v1.json"
    recipe = json.loads(recipe_path.read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    adapter = root / "evaluators" / "marker1" / "adapter.py"
    return AdapterRecipe(
        key="marker1-enriched-v1",
        backend="marker-pdf-enriched",
        recipe=recipe,
        recipe_digest=digest,
        media_types=("application/pdf",),
        artifact_type="mdaf/v1",
        input_suffix=".pdf",
        command=("uv", "run", "--project", str(adapter.parent), "python", str(adapter)),
        parameters={
            "extract_images": True,
            "normalization_profile": "pdf-enrichment-v1",
            "recipe_digest": digest,
        },
        environment={},
        deployment_status="ready",
        input_kinds=("source",),
        claim_unassigned=False,
    )


MARKER1_PROJECTS = {"cuda": "marker1_cuda", "cpu": "marker1"}


def _marker1_pinned_recipe(
    generation: int, device_class: str, repository: str | Path | None
) -> AdapterRecipe:
    """Build a pinned Marker 1 composite (``-v2`` or later) for one device class.

    The extraction recipe pins every output-affecting setting, the checkpoint
    and font checksums, and the adapter environment's uv lock by digest; the
    adapter fails closed on a device or checkpoint mismatch. CUDA (sm80+,
    bfloat16) is the canonical device class; CPU/float32 is a separate recipe.
    """
    if device_class not in MARKER1_PROJECTS:
        raise ValueError(f"unknown Marker 1 device class: {device_class}")
    root = Path(repository or Path(__file__).resolve().parent.parent).resolve()
    prefix = "" if device_class == "cuda" else f"{device_class}-"
    label = f"Marker 1 v{generation}"
    recipes = root / "blobforge" / "recipes"
    recipe = json.loads(
        (recipes / f"marker-1.10.2-{prefix}enriched-v{generation}.json").read_text(encoding="utf-8")
    )
    base = json.loads((recipes / recipe["base_recipe"]["path"]).read_text(encoding="utf-8"))
    if blake3_bytes(canonical_json_bytes(base)) != recipe["base_recipe"]["digest"]:
        raise ValueError(f"{label} extraction recipe does not match its digest")
    if base["runtime"]["device_class"] != device_class:
        raise ValueError(f"{label} extraction recipe names another device class")
    project = root / "evaluators" / MARKER1_PROJECTS[device_class]
    lock = base["runtime"]["lock"]
    if (root / lock["path"]).resolve() != project / "uv.lock":
        raise ValueError(f"{label} recipe names another adapter lock")
    if blake3_bytes((project / "uv.lock").read_bytes()) != lock["digest"]:
        raise ValueError(
            f"{lock['path']} does not match the digest its recipe pins; "
            "a lock change needs a new recipe"
        )
    digest = blake3_bytes(canonical_json_bytes(recipe))
    adapter = root / "evaluators" / "marker1" / "adapter.py"
    return AdapterRecipe(
        key=f"marker1-{prefix}enriched-v{generation}",
        backend="marker-pdf-enriched",
        recipe=recipe,
        recipe_digest=digest,
        media_types=("application/pdf",),
        artifact_type="mdaf/v1",
        input_suffix=".pdf",
        command=(
            "uv", "run", "--frozen", "--project", str(project), "python", str(adapter),
        ),
        parameters={
            "extract_images": True,
            "extractor_version": recipe["pdf_enrichment"]["extractor_version"],
            "marker_recipe": {
                "parameters": base["parameters"],
                "model": base["model"],
                "runtime": base["runtime"],
            },
            "normalization_profile": "pdf-enrichment-v1",
            "recipe_digest": digest,
        },
        environment={},
        deployment_status="candidate",
        input_kinds=("source",),
        claim_unassigned=False,
    )


def marker1_enriched_v2_recipe(
    device_class: str = "cuda", *, repository: str | Path | None = None
) -> AdapterRecipe:
    """The frozen ``-v2`` composite; superseded by ``-v3`` before any use."""
    return _marker1_pinned_recipe(2, device_class, repository)


def marker1_enriched_v3_recipe(
    device_class: str = "cuda", *, repository: str | Path | None = None
) -> AdapterRecipe:
    """``-v2`` with page headers and footers left out of Marker's text check.

    A digital footer no longer makes Marker skip OCR on a scanned page.
    """
    return _marker1_pinned_recipe(3, device_class, repository)


def mistral_wiki_v3_recipe(
    *,
    repository: str | Path | None = None,
    max_pages: int,
    max_cost_usd: float,
    response_cache: str | Path,
    api_rights_confirmed: bool,
    cache_only: bool = False,
    provider_account: str = "mistral:primary",
    billing_currency: str = "USD",
) -> AdapterRecipe:
    """Build the canary runtime without embedding credentials in metadata."""
    provider_account = provider_account.strip().lower()
    if not provider_account:
        raise ValueError("provider_account must be non-empty")
    billing_currency = billing_currency.strip().upper()
    if len(billing_currency) != 3 or not billing_currency.isalpha():
        raise ValueError("billing_currency must be a three-letter ISO 4217 code")
    if max_pages < 1:
        raise ValueError("max_pages must be positive")
    if max_cost_usd <= 0:
        raise ValueError("max_cost_usd must be positive")
    if not api_rights_confirmed:
        raise ValueError("hosted workers require explicit API-rights confirmation")
    root = Path(repository or Path(__file__).resolve().parent.parent).resolve()
    recipe_path = root / "blobforge" / "recipes" / "mistral-ocr-4.1-wiki-v3.json"
    raw_path = root / "blobforge" / "recipes" / "mistral-ocr-4.1-v1.json"
    recipe = json.loads(recipe_path.read_text(encoding="utf-8"))
    raw_recipe = json.loads(raw_path.read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    expected = "blake3:3f504116b8747b311f07310ea48b53eddaf4a37330ffe6c29e015f06d4185139"
    if digest != expected:
        raise RuntimeError(f"mistral-wiki-v3 recipe identity changed: {digest}")
    adapter = root / "evaluators" / "mistral" / "adapter.py"
    project = adapter.parent
    environment = {
        "BLOBFORGE_MISTRAL_RESPONSE_CACHE": str(Path(response_cache).expanduser())
    }
    if cache_only:
        environment["MISTRAL_API_KEY"] = ""
    return AdapterRecipe(
        key="mistral-wiki-v3",
        backend="mistral-ocr-wiki",
        recipe=recipe,
        recipe_digest=digest,
        media_types=("application/pdf",),
        artifact_type="mdaf/v1",
        input_suffix=".pdf",
        command=("uv", "run", "--project", str(project), "python", str(adapter)),
        parameters={
            "api_rights_confirmed": True,
            "do_ocr": True,
            "do_table_structure": True,
            "extract_images": True,
            "generate_picture_images": True,
            "max_cost_usd": max_cost_usd,
            "max_pages": max_pages,
            "model": None,
            "normalization_profile": "wiki-v2",
            "provider_request_digest": blake3_bytes(canonical_json_bytes(raw_recipe)),
            "recipe_digest": digest,
            "provider_account": provider_account,
            "billing_currency": billing_currency,
            "quota_managed": True,
        },
        environment=environment,
        deployment_status="canary",
        input_kinds=("source", "artifact"),
        provider_account=provider_account,
        provider="mistral-ai",
        claim_unassigned=False,
    )


def mistral_wiki_v4_recipe(**kwargs: Any) -> AdapterRecipe:
    """Opt-in book hierarchy recipe; reuse the exact frozen extraction runtime."""
    runtime = mistral_wiki_v3_recipe(**kwargs)
    root = Path(kwargs.get("repository") or Path(__file__).resolve().parent.parent)
    recipe = json.loads((root / "blobforge/recipes/mistral-ocr-4.1-wiki-v4.json").read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    if digest != "blake3:398abf64649330c58f1493898bd19c338e98d07aa3cd4459c965ebd384df3f6c":
        raise RuntimeError(f"mistral-wiki-v4 recipe identity changed: {digest}")
    return replace(runtime, key="mistral-wiki-v4", recipe=recipe, recipe_digest=digest,
                   parameters={**runtime.parameters, "recipe_digest": digest, "normalization_profile": "wiki-v3"})


def mistral_wiki_v5_recipe(**kwargs: Any) -> AdapterRecipe:
    """Opt-in TOC-led hierarchy, with the frozen extraction/cache identity."""
    runtime = mistral_wiki_v3_recipe(**kwargs)
    root = Path(kwargs.get("repository") or Path(__file__).resolve().parent.parent)
    recipe = json.loads((root / "blobforge/recipes/mistral-ocr-4.1-wiki-v5.json").read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    if digest != "blake3:6ca8dda0c845605dd969134e208bfea44988f8ca72ff85fceea428359bf41eec":
        raise RuntimeError(f"mistral-wiki-v5 recipe identity changed: {digest}")
    return replace(runtime, key="mistral-wiki-v5", recipe=recipe, recipe_digest=digest,
                   parameters={**runtime.parameters, "recipe_digest": digest, "normalization_profile": "wiki-v4"})


def mistral_wiki_v6_recipe(**kwargs: Any) -> AdapterRecipe:
    """Conflict-aware hierarchy; identical extraction and provider cache key."""
    runtime = mistral_wiki_v3_recipe(**kwargs)
    root = Path(kwargs.get("repository") or Path(__file__).resolve().parent.parent)
    recipe = json.loads((root / "blobforge/recipes/mistral-ocr-4.1-wiki-v6.json").read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    if digest != "blake3:2684bcccbb062f4ed78aeab8ad60945c4ef1a0132ab07224a30af841f41303ad":
        raise RuntimeError(f"mistral-wiki-v6 recipe identity changed: {digest}")
    return replace(runtime, key="mistral-wiki-v6", recipe=recipe, recipe_digest=digest,
                   parameters={**runtime.parameters, "recipe_digest": digest, "normalization_profile": "wiki-v5"})


def mistral_wiki_v7_recipe(**kwargs: Any) -> AdapterRecipe:
    """Detailed contents hierarchy; no extraction or provider-cache change."""
    runtime = mistral_wiki_v3_recipe(**kwargs)
    root = Path(kwargs.get("repository") or Path(__file__).resolve().parent.parent)
    recipe = json.loads((root / "blobforge/recipes/mistral-ocr-4.1-wiki-v7.json").read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    if digest != "blake3:276564fcde1f0a2b55b8dae785944e4cc8c1ba15fec4402f3f5b438a7094c4c4":
        raise RuntimeError(f"mistral-wiki-v7 recipe identity changed: {digest}")
    return replace(runtime, key="mistral-wiki-v7", recipe=recipe, recipe_digest=digest,
                   parameters={**runtime.parameters, "recipe_digest": digest, "normalization_profile": "wiki-v6"})


def mistral_wiki_v8_recipe(**kwargs: Any) -> AdapterRecipe:
    """Multi-evidence contents recovery; retained extraction remains reusable."""
    runtime = mistral_wiki_v3_recipe(**kwargs)
    root = Path(kwargs.get("repository") or Path(__file__).resolve().parent.parent)
    recipe = json.loads((root / "blobforge/recipes/mistral-ocr-4.1-wiki-v8.json").read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    if digest != "blake3:8498970c373b0ba187fd0620e9532ac848c8c107f82f6a02ee37733cbb903681":
        raise RuntimeError(f"mistral-wiki-v8 recipe identity changed: {digest}")
    return replace(runtime, key="mistral-wiki-v8", recipe=recipe, recipe_digest=digest,
                   parameters={**runtime.parameters, "recipe_digest": digest, "normalization_profile": "wiki-v7"})


def mistral_wiki_v9_recipe(**kwargs: Any) -> AdapterRecipe:
    """Bounded contents recovery; retained extraction remains reusable."""
    runtime = mistral_wiki_v3_recipe(**kwargs)
    root = Path(kwargs.get("repository") or Path(__file__).resolve().parent.parent)
    recipe = json.loads((root / "blobforge/recipes/mistral-ocr-4.1-wiki-v9.json").read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    if digest != "blake3:02e1757ce94449aa900bf984d9a44cdf1ced83516a0df0c06f6377da5f8e0894":
        raise RuntimeError(f"mistral-wiki-v9 recipe identity changed: {digest}")
    return replace(runtime, key="mistral-wiki-v9", recipe=recipe, recipe_digest=digest,
                   parameters={**runtime.parameters, "recipe_digest": digest, "normalization_profile": "wiki-v8"})


def mistral_wiki_v10_recipe(**kwargs: Any) -> AdapterRecipe:
    """Wrapped-title and frontmatter recovery; retained extraction stays reusable."""
    runtime = mistral_wiki_v3_recipe(**kwargs)
    root = Path(kwargs.get("repository") or Path(__file__).resolve().parent.parent)
    recipe = json.loads((root / "blobforge/recipes/mistral-ocr-4.1-wiki-v10.json").read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    if digest != "blake3:26e76b3c668006337f26347b04a4ba913ce6444d38d48905df08ca8ff76dc3b6":
        raise RuntimeError(f"mistral-wiki-v10 recipe identity changed: {digest}")
    return replace(runtime, key="mistral-wiki-v10", recipe=recipe, recipe_digest=digest,
                   parameters={**runtime.parameters, "recipe_digest": digest, "normalization_profile": "wiki-v9"})



def datalab_wiki_v1_recipe(
    *,
    repository: str | Path | None = None,
    max_pages: int,
    max_cost_usd: float,
    response_cache: str | Path,
    api_rights_confirmed: bool,
    cache_only: bool = False,
    provider_account: str = "datalab:primary",
    billing_currency: str = "USD",
) -> AdapterRecipe:
    """Build the quota-managed Datalab accurate wiki runtime."""
    provider_account = provider_account.strip().lower()
    if not provider_account:
        raise ValueError("provider_account must be non-empty")
    billing_currency = billing_currency.strip().upper()
    if len(billing_currency) != 3 or not billing_currency.isalpha():
        raise ValueError("billing_currency must be a three-letter ISO 4217 code")
    if max_pages < 1:
        raise ValueError("max_pages must be positive")
    if max_cost_usd <= 0:
        raise ValueError("max_cost_usd must be positive")
    if not api_rights_confirmed:
        raise ValueError("hosted workers require explicit API-rights confirmation")
    root = Path(repository or Path(__file__).resolve().parent.parent).resolve()
    recipe_path = root / "blobforge" / "recipes" / "datalab-convert-accurate-wiki-v1.json"
    raw_path = root / "blobforge" / "recipes" / "datalab-convert-accurate-v1.json"
    recipe = json.loads(recipe_path.read_text(encoding="utf-8"))
    raw_recipe = json.loads(raw_path.read_text(encoding="utf-8"))
    digest = blake3_bytes(canonical_json_bytes(recipe))
    expected = "blake3:fcc851f8e84d0c22e44200208ccd50d76319c5aec6d3bc1de6bc9b026d3ac502"
    if digest != expected:
        raise RuntimeError(f"datalab-wiki-v1 recipe identity changed: {digest}")
    adapter = root / "evaluators" / "datalab" / "adapter.py"
    environment = {
        "BLOBFORGE_DATALAB_RESPONSE_CACHE": str(Path(response_cache).expanduser())
    }
    if cache_only:
        environment["DATALAB_API_KEY"] = ""
    return AdapterRecipe(
        key="datalab-wiki-v1",
        backend="datalab-convert-wiki",
        recipe=recipe,
        recipe_digest=digest,
        media_types=("application/pdf",),
        artifact_type="mdaf/v1",
        input_suffix=".pdf",
        command=("uv", "run", "--project", str(adapter.parent), "python", str(adapter)),
        parameters={
            "api_rights_confirmed": True,
            "do_table_structure": True,
            "extract_images": True,
            "max_cost_usd": max_cost_usd,
            "max_pages": max_pages,
            "mode": "accurate",
            "normalization_profile": "wiki-v1",
            "provider_account": provider_account,
            "billing_currency": billing_currency,
            "provider_request_digest": blake3_bytes(canonical_json_bytes(raw_recipe)),
            "quota_managed": True,
            "recipe_digest": digest,
        },
        environment=environment,
        deployment_status="canary",
        input_kinds=("source",),
        provider_account=provider_account,
        provider="datalab",
        claim_unassigned=False,
    )

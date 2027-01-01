import json
import runpy
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from blobforge.mdaf.digest import blake3_bytes, canonical_json_bytes
from blobforge.recipe_lifecycle import parse_recipe_lifecycle
from blobforge.recipe_runtime import (
    marker1_enriched_v1_recipe,
    marker1_enriched_v2_recipe,
    marker1_enriched_v3_recipe,
)

REPOSITORY = Path(__file__).resolve().parents[1]
RECIPES = REPOSITORY / "blobforge" / "recipes"
ADAPTER = runpy.run_path(str(REPOSITORY / "evaluators" / "marker1" / "adapter.py"), run_name="probe")


@pytest.mark.parametrize("device_class", ["cuda", "cpu"])
def test_v2_recipe_pins_checkpoints_settings_and_lock(device_class):
    runtime = marker1_enriched_v2_recipe(device_class)
    lifecycle = parse_recipe_lifecycle(runtime.recipe)
    base = runtime.parameters["marker_recipe"]
    assert lifecycle.extraction_major == 2
    assert lifecycle.extraction_recipe_digest == runtime.recipe["base_recipe"]["digest"]
    assert runtime.recipe_digest != marker1_enriched_v1_recipe().recipe_digest
    assert base["runtime"]["device_class"] == device_class
    assert base["parameters"]["surya_settings"]["TORCH_DEVICE"] == device_class
    assert base["model"]["resolution"] == "pinned"
    recorded = json.loads((REPOSITORY / "evaluators/marker1/checkpoints.json").read_text())
    assert base["model"]["checkpoints"] == recorded["model"]["checkpoints"]
    assert base["model"]["font"] == recorded["model"]["font"]
    surya = base["parameters"]["surya_settings"]
    for role, key in {
        "text_detection": "DETECTOR_MODEL_CHECKPOINT",
        "foundation": "FOUNDATION_MODEL_CHECKPOINT",
        "layout": "LAYOUT_MODEL_CHECKPOINT",
        "table_recognition": "TABLE_REC_MODEL_CHECKPOINT",
        "ocr_error_detection": "OCR_ERROR_MODEL_CHECKPOINT",
    }.items():
        assert surya[key] == base["model"]["checkpoints"][role]["path"]
    assert "--frozen" in runtime.command


def test_cuda_and_cpu_recipes_differ_only_in_device_identity():
    cuda = json.loads((RECIPES / "marker-1.10.2-v2.json").read_text())
    cpu = json.loads((RECIPES / "marker-1.10.2-cpu-v2.json").read_text())
    assert cuda["runtime"]["dtypes"]["foundation"] == "bfloat16"
    assert cuda["runtime"]["gpu"] == {"bf16_native": True, "min_compute_capability": "8.0"}
    assert set(cpu["runtime"]["dtypes"].values()) == {"float32"}
    for recipe in (cuda, cpu):
        recipe.pop("runtime")
        recipe["parameters"]["marker_settings"].pop("TORCH_DEVICE")
        recipe["parameters"]["surya_settings"].pop("TORCH_DEVICE")
    assert cuda == cpu


def test_recipe_json_has_no_fractional_numbers():
    def walk(value):
        if isinstance(value, dict):
            for item in value.values():
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)
        else:
            assert not isinstance(value, float)

    for name in ("marker-1.10.2-v2.json", "marker-1.10.2-cpu-v2.json"):
        walk(json.loads((RECIPES / name).read_text()))


def test_lock_change_needs_a_new_recipe(tmp_path):
    for relative in ("blobforge/recipes", "evaluators/marker1", "evaluators/marker1_cuda"):
        shutil.copytree(REPOSITORY / relative, tmp_path / relative,
                        ignore=shutil.ignore_patterns(".venv"))
    marker1_enriched_v2_recipe("cpu", repository=tmp_path)
    lock = tmp_path / "evaluators/marker1/uv.lock"
    lock.write_text(lock.read_text() + "\n")
    with pytest.raises(ValueError, match="new recipe"):
        marker1_enriched_v2_recipe("cpu", repository=tmp_path)
    with pytest.raises(ValueError, match="unknown"):
        marker1_enriched_v2_recipe("mps", repository=tmp_path)


def test_adapter_applies_and_checks_pinned_settings(monkeypatch):
    monkeypatch.setenv("FOUNDATION_MAX_TOKENS", "99")
    monkeypatch.delenv("LAYOUT_SLICE_SIZE", raising=False)
    pinned = {"FOUNDATION_MAX_TOKENS": None, "LAYOUT_SLICE_SIZE": {"height": 1200, "width": 1200},
              "DETECTOR_TEXT_THRESHOLD": "0.6", "COMPILE_ALL": False}
    ADAPTER["_apply_settings"](pinned)
    import os

    assert "FOUNDATION_MAX_TOKENS" not in os.environ
    assert json.loads(os.environ["LAYOUT_SLICE_SIZE"]) == {"height": 1200, "width": 1200}
    assert os.environ["COMPILE_ALL"] == "false"
    loaded = SimpleNamespace(FOUNDATION_MAX_TOKENS=None, LAYOUT_SLICE_SIZE={"height": 1200, "width": 1200},
                             DETECTOR_TEXT_THRESHOLD=0.6, COMPILE_ALL=False)
    ADAPTER["_check_settings"](loaded, pinned, "Surya")
    loaded.DETECTOR_TEXT_THRESHOLD = 0.5
    with pytest.raises(ADAPTER["HostMismatch"], match="DETECTOR_TEXT_THRESHOLD"):
        ADAPTER["_check_settings"](loaded, pinned, "Surya")


def test_adapter_records_pinned_models_in_provenance():
    base = marker1_enriched_v2_recipe("cpu").parameters["marker_recipe"]
    models = ADAPTER["_pinned_models"](base)
    assert len(models) == 6
    assert all(model["resolution"] == "pinned" and model["checksum"] for model in models)
    assert {model["identifier"] for model in models} >= {"s3://layout/2025_09_23", "GoNotoCurrent-Regular.ttf"}


def test_v2_digests_are_recorded_in_the_recipe_document():
    text = (REPOSITORY / "docs/phase0_canonical_recipes.md").read_text()
    for name in ("marker-1.10.2-v2.json", "marker-1.10.2-enriched-v2.json",
                 "marker-1.10.2-cpu-v2.json", "marker-1.10.2-cpu-enriched-v2.json",
                 "marker-1.10.2-v3.json", "marker-1.10.2-enriched-v3.json",
                 "marker-1.10.2-cpu-v3.json", "marker-1.10.2-cpu-enriched-v3.json"):
        digest = blake3_bytes(canonical_json_bytes(json.loads((RECIPES / name).read_text())))
        assert digest in text, name


@pytest.mark.parametrize("device_class", ["cuda", "cpu"])
def test_v3_changes_only_the_coverage_exclusion(device_class):
    v2 = marker1_enriched_v2_recipe(device_class).parameters["marker_recipe"]
    runtime = marker1_enriched_v3_recipe(device_class)
    v3 = json.loads(json.dumps(runtime.parameters["marker_recipe"]))
    excluded = v3["parameters"]["marker_config"].pop("excluded_for_coverage")
    assert {"PageHeader", "PageFooter"} <= set(excluded)
    assert v3 == v2
    assert runtime.parameters["extractor_version"] == "25.03.0"
    assert parse_recipe_lifecycle(runtime.recipe).extraction_major == 3


def _block(kind, box, text="", html=None):
    x0, y0, x1, y1 = box
    return SimpleNamespace(
        block_type=SimpleNamespace(name=kind), html=html, raw_text=lambda _document: text,
        polygon=SimpleNamespace(area=(x1 - x0) * (y1 - y0), intersection_pct=lambda _page: 1),
    )


def _page(number, *blocks):
    return SimpleNamespace(page_id=number, polygon=SimpleNamespace(area=100 * 100),
                           contained_blocks=lambda _document: list(blocks))


def test_adapter_reports_pages_that_lost_their_text():
    document = SimpleNamespace(pages=[
        _page(0, _block("Text", (0, 0, 90, 80)), _block("PageFooter", (0, 95, 90, 99), "19")),
        _page(1, _block("Text", (0, 0, 90, 80), "prose")),
        _page(2, _block("Picture", (0, 0, 90, 80))),
        _page(3, _block("Text", (0, 0, 10, 10))),
        _page(4),
    ])
    assert ADAPTER["_lost_text_pages"](document) == [0]
    assert ADAPTER["_lost_text_diagnostics"]([]) == []
    assert ADAPTER["_lost_text_diagnostics"]([0])[0]["pages"] == [0]

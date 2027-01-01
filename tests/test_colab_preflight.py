import json
import runpy
from pathlib import Path

COLAB = Path(__file__).resolve().parents[1] / "evaluators/marker1_colab"
PREFLIGHT = runpy.run_path(str(COLAB / "preflight.py"), run_name="probe")


def test_preflight_accepts_both_scanned_pages():
    assert PREFLIGHT["problems"]("# CHAPTER NOTES 19\n# Chapter Notes 37\n", []) == []


def test_preflight_rejects_missing_pages_and_diagnostics():
    found = PREFLIGHT["problems"]("# CHAPTER NOTES 19\n", [{"code": "lost-text", "pages": [28]}])
    assert found == ["lost-text: [28]", "OCR returned 1 of 2 scanned pages"]


def test_worker_notebook_holds_no_token_and_pins_a_commit():
    notebook = json.loads((COLAB / "colab_marker_worker.ipynb").read_text())
    source = "".join("".join(cell["source"]) for cell in notebook["cells"])
    assert all(not cell.get("outputs") for cell in notebook["cells"])
    assert "git checkout -q " in source and "PIN_PLACEHOLDER" not in source

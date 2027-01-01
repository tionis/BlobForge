import json
import subprocess
import sys
from pathlib import Path

import pytest

from blobforge.marker_checkpoints import (
    CheckpointMismatch,
    listing_digest,
    local_checkpoint_digest,
    verify_checkpoints,
    verify_file,
)

REPOSITORY = Path(__file__).resolve().parents[1]


def _checkpoint(cache: Path, name: str = "layout/2025_09_23") -> Path:
    root = cache / name
    root.mkdir(parents=True)
    (root / "manifest.json").write_text(json.dumps({"files": ["config.json", "model.bin"]}))
    (root / "config.json").write_text("{}")
    (root / "model.bin").write_bytes(b"weights")
    return root


def test_listing_digest_is_order_independent():
    a = {"b": {"sha256": "sha256:1", "size": 1}, "a": {"sha256": "sha256:2", "size": 2}}
    assert listing_digest(a) == listing_digest(dict(reversed(a.items())))


def test_verify_checkpoints_accepts_pinned_and_rejects_changed(tmp_path):
    root = _checkpoint(tmp_path)
    digest = local_checkpoint_digest(root)
    pinned = {"layout": {"path": "s3://layout/2025_09_23", "listing_digest": digest}}
    verify_checkpoints(tmp_path, pinned)
    (root / "model.bin").write_bytes(b"republished")
    with pytest.raises(CheckpointMismatch, match="the recipe pins"):
        verify_checkpoints(tmp_path, pinned)


def test_local_listing_rejects_missing_and_extra_files(tmp_path):
    root = _checkpoint(tmp_path)
    (root / "stray.lock").write_text("")
    with pytest.raises(CheckpointMismatch, match="extra"):
        local_checkpoint_digest(root)
    (root / "stray.lock").unlink()
    (root / "model.bin").unlink()
    with pytest.raises(CheckpointMismatch, match="missing"):
        local_checkpoint_digest(root)
    with pytest.raises(CheckpointMismatch, match="not downloaded"):
        local_checkpoint_digest(tmp_path / "absent")


def test_manifest_rejects_unsafe_names(tmp_path):
    root = _checkpoint(tmp_path)
    (root / "manifest.json").write_text(json.dumps({"files": ["../escape"]}))
    with pytest.raises(CheckpointMismatch, match="unsafe"):
        local_checkpoint_digest(root)


def test_verify_file(tmp_path):
    path = tmp_path / "font.ttf"
    path.write_bytes(b"font")
    verify_file(path, "sha256:" + __import__("hashlib").sha256(b"font").hexdigest())
    with pytest.raises(CheckpointMismatch):
        verify_file(path, "sha256:" + "0" * 64)


def test_recorded_digests_match_recorded_listings():
    recorded = json.loads((REPOSITORY / "evaluators/marker1/checkpoints.json").read_text())
    for entry in recorded["model"]["checkpoints"].values():
        assert listing_digest(recorded["listings"][entry["path"]]) == entry["listing_digest"]


def test_module_imports_with_the_standard_library_only():
    subprocess.run(
        [sys.executable, "-I", "-S", "-c",
         "import sys; sys.path.insert(0, sys.argv[1]); import blobforge.marker_checkpoints",
         str(REPOSITORY)],
        check=True,
    )

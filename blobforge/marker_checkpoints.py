"""Dependency-free checksums for Surya/Marker model checkpoints.

Surya downloads each dated checkpoint (``s3://layout/2025_09_23``) from
``models.datalab.to`` into ``<MODEL_CACHE_DIR>/<name>/<date>/``: the files its
remote ``manifest.json`` lists, plus that manifest. It checks only that the
files exist. A recipe pins a checkpoint by the SHA-256 of a BlobForge listing
of every file in that directory with its own SHA-256, so a republished
checkpoint under the same date fails closed instead of changing output.

This module is imported by the Marker adapter from its own environment, so it
uses the standard library only (no blake3, no MDAF packaging).
"""

from __future__ import annotations

import hashlib
import json
import urllib.request
from pathlib import Path
from typing import Iterable, Mapping

LISTING_FORMAT = "dev.tionis.blobforge.checkpoint-listing/v1"
S3_PREFIX = "s3://"
DEFAULT_BASE_URL = "https://models.datalab.to"
CHUNK = 1024 * 1024


class CheckpointMismatch(RuntimeError):
    """A local checkpoint differs from the digest its recipe pins."""


def _sha256_stream(chunks: Iterable[bytes]) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    for chunk in chunks:
        digest.update(chunk)
        size += len(chunk)
    return "sha256:" + digest.hexdigest(), size


def _file_chunks(path: Path) -> Iterable[bytes]:
    with path.open("rb") as handle:
        while chunk := handle.read(CHUNK):
            yield chunk


def _manifest_names(manifest_bytes: bytes) -> list[str]:
    manifest = json.loads(manifest_bytes)
    names = manifest.get("files") if isinstance(manifest, dict) else None
    if not isinstance(names, list) or not all(isinstance(n, str) for n in names):
        raise CheckpointMismatch("checkpoint manifest.json has no file list")
    for name in names:
        if not name or name.startswith("/") or ".." in Path(name).parts:
            raise CheckpointMismatch(f"unsafe checkpoint file name: {name!r}")
    if len(set(names)) != len(names) or "manifest.json" in names:
        raise CheckpointMismatch("checkpoint manifest.json lists duplicate files")
    return sorted(names)


def listing_digest(files: Mapping[str, Mapping[str, object]]) -> str:
    """SHA-256 of the canonical listing ``{path: {sha256, size}}``."""
    body = {"format": LISTING_FORMAT, "files": {k: dict(files[k]) for k in sorted(files)}}
    encoded = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def local_checkpoint_listing(directory: str | Path) -> dict[str, dict[str, object]]:
    """List a downloaded checkpoint; fail on missing or unexpected files."""
    root = Path(directory)
    manifest_path = root / "manifest.json"
    if not manifest_path.is_file():
        raise CheckpointMismatch(f"checkpoint not downloaded: {root}")
    expected = {"manifest.json", *_manifest_names(manifest_path.read_bytes())}
    present = {
        path.relative_to(root).as_posix()
        for path in root.rglob("*")
        if path.is_file() or path.is_symlink()
    }
    if present != expected:
        missing = sorted(expected - present)
        extra = sorted(present - expected)
        raise CheckpointMismatch(
            f"checkpoint {root} differs from its manifest: missing {missing}, extra {extra}"
        )
    files = {}
    for name in sorted(expected):
        digest, size = _sha256_stream(_file_chunks(root / name))
        files[name] = {"sha256": digest, "size": size}
    return files


def local_checkpoint_digest(directory: str | Path) -> str:
    return listing_digest(local_checkpoint_listing(directory))


def checkpoint_directory(cache_dir: str | Path, checkpoint: str) -> Path:
    if not checkpoint.startswith(S3_PREFIX):
        raise ValueError(f"not a Surya s3:// checkpoint: {checkpoint}")
    return Path(cache_dir) / checkpoint[len(S3_PREFIX) :]


def verify_checkpoints(
    cache_dir: str | Path, pinned: Mapping[str, Mapping[str, str]]
) -> None:
    """Fail closed unless every pinned checkpoint matches its digest.

    ``pinned`` maps a role to ``{"path": "s3://…", "listing_digest": "sha256:…"}``.
    Roles sharing one path are checked once.
    """
    checked: dict[str, str] = {}
    for role in sorted(pinned):
        entry = pinned[role]
        path = entry["path"]
        if path not in checked:
            checked[path] = local_checkpoint_digest(checkpoint_directory(cache_dir, path))
        if checked[path] != entry["listing_digest"]:
            raise CheckpointMismatch(
                f"{role} checkpoint {path} is {checked[path]}, "
                f"the recipe pins {entry['listing_digest']}"
            )


def verify_file(path: str | Path, digest: str) -> None:
    actual, _size = _sha256_stream(_file_chunks(Path(path)))
    if actual != digest:
        raise CheckpointMismatch(f"{path} is {actual}, the recipe pins {digest}")


def _url_chunks(url: str) -> Iterable[bytes]:
    with urllib.request.urlopen(url, timeout=60) as response:  # noqa: S310
        while chunk := response.read(CHUNK):
            yield chunk


def remote_checkpoint_listing(
    checkpoint: str, *, base_url: str = DEFAULT_BASE_URL
) -> dict[str, dict[str, object]]:
    """Hash a published checkpoint by streaming it, without storing it."""
    if not checkpoint.startswith(S3_PREFIX):
        raise ValueError(f"not a Surya s3:// checkpoint: {checkpoint}")
    url = base_url.rstrip("/") + "/" + checkpoint[len(S3_PREFIX) :].strip("/")
    manifest_bytes = b"".join(_url_chunks(url + "/manifest.json"))
    files = {
        "manifest.json": {
            "sha256": "sha256:" + hashlib.sha256(manifest_bytes).hexdigest(),
            "size": len(manifest_bytes),
        }
    }
    for name in _manifest_names(manifest_bytes):
        digest, size = _sha256_stream(_url_chunks(url + "/" + name))
        files[name] = {"sha256": digest, "size": size}
    return files

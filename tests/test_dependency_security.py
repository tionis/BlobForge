"""Regression checks for dependency versions covered by Dependabot alerts."""

import re
from pathlib import Path

from packaging.version import Version

ROOT = Path(__file__).resolve().parents[1]

# Each floor is at or above every patched version in the corresponding open
# advisory. Alerts whose vulnerable code is not used by BlobForge are documented
# in docs/dependency_security.md and excluded from the floor check.
SECURE_FLOORS = {
    "authlib": "1.9.1",
    "certifi": "2026.10.18",
    "cryptography": "50.0.0",
    "filelock": "4.2.1",
    "idna": "3.15",
    "joserfc": "1.7.6",
    "opentelemetry-api": "1.45.2",
    "pillow": "13.0.0",
    "pyasn1": "0.6.5",
    "pydantic-settings": "2.14.2",
    "pygments": "2.20.0",
    "pypdf": "6.21.4",
    "pytest": "9.0.3",
    "python-dotenv": "1.2.2",
    "requests": "2.33.0",
    "scikit-learn": "1.5.0",
    "setuptools": "84.1.0",
    "soupsieve": "4.0.0",
    "torch": "2.10.0",
    "urllib3": "2.8.0",
    "virtualenv": "21.14.9",
}


# Every environment BlobForge ships: the project itself and each adapter.
LOCKS = (
    "uv.lock",
    "evaluators/marker1/uv.lock",
    "evaluators/mistral/uv.lock",
    "evaluators/datalab/uv.lock",
)


def locked_versions(lock: str = "uv.lock") -> dict[str, list[Version]]:
    text = (ROOT / lock).read_text(encoding="utf-8")
    versions: dict[str, list[Version]] = {}
    for block in re.findall(r"\[\[package\]\]\n(.*?)(?=\n\[\[package\]\]|\Z)", text, re.DOTALL):
        name = re.search(r'^name = "([^"]+)"$', block, re.MULTILINE)
        version = re.search(r'^version = "([^"]+)"$', block, re.MULTILINE)
        if name and version:
            versions.setdefault(name.group(1).lower(), []).append(Version(version.group(1)))
    return versions


def test_all_locked_resolutions_meet_security_floors():
    seen = set()
    for lock in LOCKS:
        versions = locked_versions(lock)
        for package, floor in SECURE_FLOORS.items():
            if package not in versions:
                continue
            seen.add(package)
            assert min(versions[package]) >= Version(floor), (
                f"{lock}: {package} retains vulnerable resolution(s): "
                f"{versions[package]} < {floor}"
            )
    # A floor no lock uses is stale; drop it rather than keep a dead check.
    assert seen == set(SECURE_FLOORS), sorted(set(SECURE_FLOORS) - seen)


def test_marker_lives_only_in_its_pinned_adapter_environment():
    pyproject_text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    adapter_text = (ROOT / "evaluators/marker1/pyproject.toml").read_text(encoding="utf-8")
    assert 'requires-python = ">=3.10"' in pyproject_text
    assert "marker-pdf" not in pyproject_text
    assert '"marker-pdf==1.10.2"' in adapter_text
    assert '"pillow>=13.0.0"' in adapter_text
    assert locked_versions("evaluators/marker1/uv.lock")["marker-pdf"] == [Version("1.10.2")]


def test_release_and_container_provenance_are_wired():
    pyproject_text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    lock_text = (ROOT / "uv.lock").read_text(encoding="utf-8")
    container_text = (ROOT / "Containerfile").read_text(encoding="utf-8")
    workflow_text = (ROOT / ".github/workflows/container.yml").read_text(
        encoding="utf-8"
    )

    assert 'version = "0.4.0"' in pyproject_text
    blobforge_lock = re.search(
        r'\[\[package\]\]\nname = "blobforge"\nversion = "([^"]+)"', lock_text
    )
    assert blobforge_lock and blobforge_lock.group(1) == "0.4.0"
    assert "ARG BLOBFORGE_BUILD_REVISION=unknown" in container_text
    assert 'BLOBFORGE_BUILD_REVISION="${BLOBFORGE_BUILD_REVISION}"' in container_text
    assert "BLOBFORGE_BUILD_REVISION=${{ github.sha }}" in workflow_text


def test_hosted_worker_runtime_is_non_root_and_writes_uv_cache_only_to_tmpfs():
    container_text = (ROOT / "Containerfile.hosted-worker").read_text(
        encoding="utf-8"
    )

    assert "USER 10001" in container_text
    assert "UV_CACHE_DIR=/tmp/uv-cache" in container_text
    assert "WORKDIR /app" in container_text

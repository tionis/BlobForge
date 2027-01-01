#!/usr/bin/env python3
"""Print pinned digests for Marker 1.10.2 / Surya 0.17.1 model checkpoints.

Streams each default checkpoint and the Marker rendering font from
models.datalab.to and hashes them without storing them. The output is the
``model`` block of a ``marker-1.10.2-*-v2`` recipe plus the per-file listing
behind each digest, so a later mismatch can be traced to a file.

    uv run python scripts/marker_checkpoint_digests.py > checkpoints.json
"""

from __future__ import annotations

import hashlib
import json
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from blobforge.marker_checkpoints import (  # noqa: E402
    listing_digest,
    remote_checkpoint_listing,
)

# Surya 0.17.1 defaults (surya/settings.py); the foundation model and the
# recognition model share one checkpoint.
CHECKPOINTS = {
    "text_detection": "s3://text_detection/2025_05_07",
    "foundation": "s3://text_recognition/2025_09_23",
    "layout": "s3://layout/2025_09_23",
    "table_recognition": "s3://table_recognition/2025_02_18",
    "ocr_error_detection": "s3://ocr_error_detection/2025_02_18",
}
FONT_URL = "https://models.datalab.to/artifacts/GoNotoCurrent-Regular.ttf"


def main() -> int:
    listings = {}
    checkpoints = {}
    for role, path in CHECKPOINTS.items():
        if path not in listings:
            print(f"hashing {path}", file=sys.stderr)
            listings[path] = remote_checkpoint_listing(path)
        checkpoints[role] = {"path": path, "listing_digest": listing_digest(listings[path])}
    print(f"hashing {FONT_URL}", file=sys.stderr)
    with urllib.request.urlopen(FONT_URL, timeout=60) as response:  # noqa: S310
        font = response.read()
    output = {
        "model": {
            "checkpoints": checkpoints,
            "font": {
                "name": "GoNotoCurrent-Regular.ttf",
                "sha256": "sha256:" + hashlib.sha256(font).hexdigest(),
                "size": len(font),
            },
        },
        "listings": listings,
    }
    json.dump(output, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

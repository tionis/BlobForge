#!/usr/bin/env python3
"""Compare an SGLang benchmark run with the cached Transformers outputs.

    python3 sglang_compare.py --run SGLANG_RUN_DIR --out CANARY_OUT_DIR [-o report.json]

For every benchmark request it reports text identity with box coordinates
blanked, word-level similarity, block and table counts against the
Transformers unit for the same pages, plus the benchmark's output flags
(empty pages, repetition loops) recomputed from the raw text. It also reports
whether repeated page-local requests gave the same text across concurrency
levels. Stdlib only.
"""

from __future__ import annotations

import argparse
import collections
import difflib
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_unlimited_ocr2 as r  # noqa: E402
from sglang_bench import output_flags  # noqa: E402

RUN_PREFIX = {"storypath": "storypath", "london-falling-tables": "london"}
BOX = re.compile(r"\[\s*\d+\s*,\s*\d+\s*,\s*\d+\s*,\s*\d+\s*\]")


def norm(text: str) -> str:
    return " ".join(BOX.sub("[]", text).split())


def words(text: str) -> list[str]:
    return re.sub(r"<[^>]+>", " ", BOX.sub(" ", text)).split()


def reference(out: Path, source: str, pages: list[int]) -> tuple[str, dict]:
    run = RUN_PREFIX[source] + ("-page-local" if len(pages) == 1 else "-multi-8")
    key = r.unit_key(pages)
    unit = out / "units" / run / "r1" / key
    return (unit / "raw.txt").read_text(encoding="utf-8"), json.loads((unit / "result.json").read_text())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="the Transformers canary's out/ directory")
    parser.add_argument("-o", "--output", type=Path)
    args = parser.parse_args()

    rows = []
    texts: dict[tuple[str, int], dict[str, str]] = collections.defaultdict(dict)
    for line in (args.run / "requests.jsonl").read_text(encoding="utf-8").splitlines():
        request = json.loads(line)
        if request["scenario"] == "warmup":
            continue
        text = (args.run / request["raw"]).read_text(encoding="utf-8")
        ref, result = reference(args.out, request["source"], request["pages"])
        a, b = words(ref), words(text)
        rows.append({
            "scenario": request["scenario"], "id": request["id"],
            "identical_text": norm(ref) == norm(text),
            "word_similarity": round(difflib.SequenceMatcher(None, a, b, autojunk=False).ratio(), 4),
            "words": [len(a), len(b)], "blocks": [ref.count("<BLOCK>"), text.count("<BLOCK>")],
            "tables": [ref.count("<table"), text.count("<table")],
            "transformers_ngram_interventions": result["analysis"].get("ngram_interventions"),
            "flags": output_flags(text, len(request["pages"])),
            "completion_tokens": request["completion_tokens"],
        })
        if len(request["pages"]) == 1:
            texts[(request["source"], request["pages"][0])][request["id"].split("-p")[-1] + "/" +
                                                           request["scenario"]] = norm(text)
    scenarios = {}
    for name in dict.fromkeys(row["scenario"] for row in rows):
        group = [row for row in rows if row["scenario"] == name]
        sims = sorted(row["word_similarity"] for row in group)
        scenarios[name] = {
            "requests": len(group), "identical_text": sum(row["identical_text"] for row in group),
            "median_word_similarity": sims[len(sims) // 2], "min_word_similarity": sims[0],
            "table_count_differences": sum(row["tables"][0] != row["tables"][1] for row in group),
            "flagged": {row["id"]: row["flags"] for row in group if row["flags"]},
        }
    stable = {f"{source} p{page}": len(set(variants.values())) == 1 for (source, page), variants in sorted(texts.items())}
    report = {"scenarios": scenarios, "page_local_stable_across_concurrency": stable,
              "stable_pages": f"{sum(stable.values())}/{len(stable)}", "requests": rows}
    if args.output:
        r.write_json(args.output, report)
    print(json.dumps({k: v for k, v in report.items() if k != "requests"}, indent=2))


if __name__ == "__main__":
    main()

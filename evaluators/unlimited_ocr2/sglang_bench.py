#!/usr/bin/env python3
"""Throughput benchmark for Unlimited-OCR-2 on the authors' SGLang build.

Launches the customized SGLang server from the pinned model revision with the
README's serving flags, then measures the same 16 canary pages the
Transformers run used:

  warmup  one page-local request (discarded from throughput)
  seq     16 page-local (gundam) requests, one at a time
  conc16  the same 16 requests at once
  conc64  each page four times, 64 requests at once (the server's batch cap)
  multi   each 8-page document in one base-mode request, one at a time

Every request's raw output, timings and token counts are cached under
OUT/<UTC timestamp>/ so quality can be compared with the Transformers outputs
locally afterwards. Runs inside the SGLang virtualenv; imports only the
runner's stdlib helpers (rendering, hashing, model verification).
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from importlib import metadata
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_unlimited_ocr2 as r  # noqa: E402

PORT = 10000
SERVER_URL = f"http://127.0.0.1:{PORT}"
WHEEL = "sglang-0.5.20.dev10+g8d62f5fb9c-py3-none-any.whl"
WHEEL_SHA256 = "a3f3e2c94e09de90b61b43d01475fd5d1aa818d16eec05204b8079c09c2ba70d"

# Server environment and flags copied from the model README at the pinned revision.
SERVER_ENV = {
    "SGLANG_UOCR_EANABLE_DOC_LIMIT": "1",  # sic: upstream spelling
    "SGLANG_UOCR_DOC_GUNDAM_PAGE_WINDOW": "10",
    "SGLANG_UOCR_DOC_BASE_PAGE_WINDOW": "10",
    "SGLANG_UOCR_MAX_PAGE_TOKENS": "20000",
    "SGLANG_OPT_UOCR_SAM_REL_POS_BIAS_MB": "64",
    "SGLANG_UOCR_SHM_WRAP_MODEL_DATA": "1",
    "SGLANG_UOCR_SHM_WRAP_MIN_MB": "1",
    "SGLANG_VLM_CACHE_SIZE_MB": "0",
    "PYTORCH_CUDA_ALLOC_CONF": "expandable_segments:True",
    "HF_HUB_OFFLINE": "1",
}


def server_args(model_dir: Path, profile: str) -> list[str]:
    batch = {"readme": 64, "half": 32}.get(profile, 32)
    args = [
        "--model-path", str(model_dir), "--served-model-name", "Unlimited-OCR-2",
        "--chat-template", "unlimited-ocr", "--tokenizer-backend", "fastokens",
        "--tokenizer-worker-num", "8", "--mem-fraction-static", "0.7",
        "--max-running-requests", str(batch), "--max-prefill-tokens", "2048",
        "--enable-custom-logit-processor", "--enable-streaming-session",
        "--allow-auto-truncate", "--disable-radix-cache", "--mm-preprocess-cache-size-mb", "0",
        "--host", "127.0.0.1", "--port", str(PORT),
    ]
    if profile == "no-cuda-graph":
        return args + ["--disable-cuda-graph"]
    return args + [
        "--cuda-graph-backend-decode", "full", "--cuda-graph-max-bs-decode", str(batch),
        "--cuda-graph-backend-prefill", "full", "--cuda-graph-max-bs-prefill", "16384",
        "--cuda-graph-bs-prefill", "1024", "2048",
        "--cuda-graph-config", json.dumps({"prefill": {"backend": "full", "full_prefill_max_req": batch}}),
    ]


PROFILES = ["readme", "half", "no-cuda-graph"]
OOM_MARKERS = ("out of memory", "OutOfMemoryError", "CUDA_ERROR_OUT_OF_MEMORY", "Not enough memory")
FAILURE_MARKERS = ("Scheduler hit an exception", "Initialization failed")


def server_env() -> dict[str, str]:
    """README environment plus a PATH that reaches the venv's tools and CUDA_HOME's nvcc.

    FlashInfer compiles some kernels on first use with ``ninja`` and ``nvcc``,
    both found through PATH; ``python -I`` does not activate the virtualenv.
    """
    env = dict(SERVER_ENV)
    cuda_home = os.environ.get("CUDA_HOME")
    path = [str(Path(sys.executable).parent)]
    if cuda_home:
        env["CUDA_HOME"] = cuda_home
        path.append(str(Path(cuda_home) / "bin"))
    env["PATH"] = os.pathsep.join([*path, os.environ.get("PATH", "")])
    return env


def preflight(allow_below_sm80: bool) -> dict[str, Any]:
    """Fail in seconds, not after a 30-minute startup timeout."""
    import shutil

    env = server_env()
    found = {tool: shutil.which(tool, path=env["PATH"]) for tool in ("ninja", "nvcc")}
    missing = [tool for tool, where in found.items() if not where]
    if missing:
        raise SystemExit(f"not on the server PATH: {missing}; FlashInfer's JIT needs both "
                         "(set CUDA_HOME to a CUDA 13 toolkit)")
    nvcc = subprocess.run([found["nvcc"], "--version"], capture_output=True, text=True).stdout
    if "release 13." not in nvcc:
        raise SystemExit(f"nvcc is not CUDA 13 (the wheel's torch/FlashInfer are cu13):\n{nvcc}")
    gpu = subprocess.run(["nvidia-smi", "--query-gpu=name,compute_cap,memory.total", "--format=csv,noheader"],
                         capture_output=True, text=True, check=True).stdout.strip().splitlines()[0]
    capability = float(gpu.split(",")[1])
    if capability < 8.0 and not allow_below_sm80:
        raise SystemExit(f"GPU {gpu!r} has no BF16 (needs compute capability 8.0+, e.g. A100 or L4); "
                         "SGLang would silently run float16, which is neither the model's dtype nor comparable")
    return {"gpu": gpu, "ninja": found["ninja"], "nvcc": nvcc.strip().splitlines()[-1]}


def http_json(path: str, timeout: float = 5.0) -> Any:
    import requests

    response = requests.get(SERVER_URL + path, timeout=timeout)
    response.raise_for_status()
    return response.json() if response.content else {}


def launch(model_dir: Path, run_dir: Path, profiles: list[str], startup_timeout: float) -> tuple[subprocess.Popen, str]:
    """Start the server, falling back to lighter profiles if startup fails."""
    import requests

    for profile in profiles:
        log = run_dir / f"server-{profile}.log"
        cmd = [sys.executable, "-m", "sglang.launch_server", *server_args(model_dir, profile)]
        env = server_env()
        (run_dir / f"server-{profile}.cmd.json").write_text(json.dumps({"cmd": cmd, "env": env}, indent=2))
        print(f"starting SGLang ({profile}); log: {log}", flush=True)
        stream = log.open("wb")
        proc = subprocess.Popen(cmd, stdout=stream, stderr=subprocess.STDOUT,
                                env={**os.environ, **env}, start_new_session=True)
        deadline = time.monotonic() + startup_timeout
        failed = False
        while time.monotonic() < deadline and proc.poll() is None:
            stream.flush()
            if any(marker in log.read_text("utf-8", "replace") for marker in FAILURE_MARKERS):
                failed = True
                break
            try:
                if requests.get(SERVER_URL + "/health", timeout=5).status_code == 200:
                    print(f"server ready ({profile}) after {startup_timeout - (deadline - time.monotonic()):.0f}s",
                          flush=True)
                    return proc, profile
            except requests.RequestException:
                pass
            time.sleep(5)
        stop(proc)
        text = log.read_text("utf-8", "replace")
        print(f"profile {profile} failed to start (exit {proc.returncode}, "
              f"{'error in log' if failed else 'exited or timed out'}); log tail:\n{text[-3000:]}", flush=True)
        if not any(marker in text for marker in OOM_MARKERS):
            raise SystemExit(f"SGLang failed for a reason other than memory; lighter profiles would not help. "
                             f"See {log}")
    raise SystemExit("SGLang did not start with any profile; see server-*.log")


def stop(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        os.killpg(proc.pid, 15)
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, 9)
            proc.wait()


class GpuSampler:
    """Samples nvidia-smi once a second; reports peak memory and mean utilization."""

    def __init__(self) -> None:
        self.samples: list[tuple[float, int, int]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                line = subprocess.run(["nvidia-smi", "--query-gpu=memory.used,utilization.gpu",
                                       "--format=csv,noheader,nounits"], capture_output=True, text=True,
                                      timeout=10).stdout.strip().splitlines()[0]
                used, util = (int(x) for x in line.split(","))
                self.samples.append((time.monotonic(), used, util))
            except (OSError, ValueError, IndexError, subprocess.SubprocessError):
                pass
            self._stop.wait(1.0)

    def start(self) -> "GpuSampler":
        self._thread.start()
        return self

    def window(self, start: float, end: float) -> dict[str, Any]:
        rows = [s for s in self.samples if start <= s[0] <= end]
        if not rows:
            return {"peak_mib": None, "mean_util_pct": None}
        return {"peak_mib": max(s[1] for s in rows), "mean_util_pct": round(statistics.mean(s[2] for s in rows), 1)}

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)


def encode_image(path: str) -> dict[str, Any]:
    import base64

    data = base64.b64encode(Path(path).read_bytes()).decode()
    return {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{data}"}}


LOOP_SPAN_WORDS = 12
LOOP_REPEATS = 20


def output_flags(text: str, pages: int) -> list[str]:
    """Failures a normal finish and a correct page count can hide.

    The page guard forces a break after 20,000 tokens, so a looping page is
    followed by a correct number of <PAGE> markers and often an empty page.
    """
    import collections

    flags = []
    segments = text.split(r.PAGE_TOKEN)[1:] if pages > 1 else [text]
    if any(not segment.strip() for segment in segments):
        flags.append("empty-page")
    words = text.split()
    spans = collections.Counter(tuple(words[i:i + LOOP_SPAN_WORDS]) for i in range(len(words) - LOOP_SPAN_WORDS))
    if spans and max(spans.values()) >= LOOP_REPEATS:
        flags.append("repetition-loop")
    return flags


def request_payload(images: list[str], crop_mode: bool, processor: str) -> dict[str, Any]:
    gen = r.GENERATION
    window = gen["ngram_window_multi"] if len(images) > 1 else gen["ngram_window_single"]
    prompt = "<PAGE><image>" * len(images) + gen["prompt"]
    return {
        "model": "Unlimited-OCR-2",
        "messages": [{"role": "user", "content": [*map(encode_image, images), {"type": "text", "text": prompt}]}],
        "max_tokens": gen["tokens_per_page"] * len(images),
        "temperature": gen["temperature"],
        "skip_special_tokens": False,
        "images_config": {"crop_mode": crop_mode},
        "custom_logit_processor": processor,
        "custom_params": {"ngram_size": gen["no_repeat_ngram_size"], "window_size": window,
                          "page_token_id": r.PAGE_TOKEN_ID, "eos_token_id": 1,
                          "max_page_tokens": gen["max_page_tokens"]},
        "stream": True,
        "stream_options": {"include_usage": True},
    }


def send(job: dict[str, Any], processor: str, raw_dir: Path) -> dict[str, Any]:
    import requests

    payload = request_payload(job["images"], job["crop_mode"], processor)
    session = requests.Session()
    session.trust_env = False
    chunks: list[str] = []
    usage: dict[str, Any] = {}
    finish = None
    first = None
    started = time.monotonic()
    error = None
    try:
        with session.post(f"{SERVER_URL}/v1/chat/completions", json=payload, timeout=6000, stream=True) as resp:
            resp.raise_for_status()
            for line in resp.iter_lines(decode_unicode=True):
                if not line or not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    break
                event = json.loads(data)
                usage = event.get("usage") or usage
                for choice in event.get("choices") or []:
                    delta = (choice.get("delta") or {}).get("content") or ""
                    if delta:
                        first = first or time.monotonic()
                        chunks.append(delta)
                    finish = choice.get("finish_reason") or finish
    except Exception as exc:  # recorded, never fatal for the batch
        error = f"{type(exc).__name__}: {exc}"
    ended = time.monotonic()
    text = "".join(chunks)
    raw_path = raw_dir / f"{job['id']}.txt"
    r.write_atomic(raw_path, text.encode())
    pages = len(job["images"])
    page_marks = text.count(r.PAGE_TOKEN)
    return {
        "id": job["id"], "source": job["source"], "pages": job["pages"], "crop_mode": job["crop_mode"],
        "started": started, "ended": ended, "wall_s": round(ended - started, 3),
        "ttft_s": round(first - started, 3) if first else None,
        "completion_tokens": usage.get("completion_tokens"), "prompt_tokens": usage.get("prompt_tokens"),
        "finish_reason": finish, "error": error, "raw": str(raw_path.relative_to(raw_dir.parent.parent)),
        "raw_sha256": r.sha256_bytes(text.encode()), "text_sha256": r.text_sha256(text),
        "page_markers": page_marks, "chars": len(text),
        "flags": [f for f, bad in [("error", error is not None), ("not-stopped", finish not in (None, "stop")),
                                   ("empty", not text.strip()),
                                   ("page-marker-mismatch", pages > 1 and page_marks != pages)] if bad]
        + output_flags(text, pages),
    }


def run_scenario(name: str, jobs: list[dict[str, Any]], concurrency: int, processor: str, run_dir: Path,
                 sampler: GpuSampler) -> dict[str, Any]:
    raw_dir = run_dir / "raw" / name
    raw_dir.mkdir(parents=True, exist_ok=True)
    print(f"[{name}] {len(jobs)} requests at concurrency {concurrency}", flush=True)
    start = time.monotonic()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        results = list(pool.map(lambda job: send(job, processor, raw_dir), jobs))
    end = time.monotonic()
    with (run_dir / "requests.jsonl").open("a", encoding="utf-8") as stream:
        for row in results:
            stream.write(json.dumps({"scenario": name, **row}, ensure_ascii=False) + "\n")
    ok = [x for x in results if not x["error"]]
    pages = sum(len(x["pages"]) for x in ok)
    tokens = sum(x["completion_tokens"] or 0 for x in ok)
    span = end - start
    summary = {
        "scenario": name, "requests": len(jobs), "ok": len(ok), "concurrency": concurrency,
        "wall_s": round(span, 1), "pages": pages,
        "pages_per_min": round(pages / span * 60, 2) if span else None,
        "output_tokens": tokens, "output_tokens_per_s": round(tokens / span, 1) if span else None,
        "median_request_s": round(statistics.median(x["wall_s"] for x in ok), 1) if ok else None,
        "median_ttft_s": round(statistics.median(x["ttft_s"] for x in ok if x["ttft_s"]), 2)
        if any(x["ttft_s"] for x in ok) else None,
        "flagged": {x["id"]: x["flags"] for x in results if x["flags"]},
        **sampler.window(start, end),
    }
    print(json.dumps(summary), flush=True)
    return summary


def environment(profile: str) -> dict[str, Any]:
    record = r.environment_record()
    record["packages"] = {d.metadata["Name"]: d.version for d in metadata.distributions()}
    record["runtime"] = {"engine": "sglang-custom", "wheel": WHEEL, "wheel_sha256": WHEEL_SHA256,
                         "server_profile": profile, "server_env": server_env()}
    return record


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--reference-render", type=Path,
                        help="the Transformers run's out/rendered, to confirm identical rasters")
    parser.add_argument("--scenarios", default="warmup,seq,conc16,conc64,multi")
    parser.add_argument("--profile", choices=PROFILES, help="start with this server profile")
    parser.add_argument("--startup-timeout", type=float, default=1800)
    parser.add_argument("--no-launch", action="store_true", help="use a server already listening on the port")
    parser.add_argument("--allow-below-sm80", action="store_true",
                        help="permit a GPU without BF16 (results are then float16 and not comparable)")
    args = parser.parse_args()

    r.verify_model(args.model_dir)
    checks = None if args.no_launch else preflight(args.allow_below_sm80)
    if checks:
        print("preflight:", json.dumps(checks), flush=True)
    plan = json.loads(args.plan.read_text(encoding="utf-8"))
    run_dir = args.out / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_dir.mkdir(parents=True)

    cache = Path("/content/sglang-render") if Path("/content").exists() else run_dir / "render"
    rendered: dict[str, dict[int, dict[str, Any]]] = {}
    mismatches = []
    for source in ("storypath", "london-falling-tables"):
        rendered[source] = r.render_source(source, plan["sources"][source], args.inputs, cache, plan["dpi"],
                                           list(range(1, 9)))
        for page, meta in rendered[source].items():
            ref = (args.reference_render / source / f"{plan['dpi']}dpi" / f"page-{page:04d}.json"
                   if args.reference_render else None)
            if ref and ref.exists():
                expected = json.loads(ref.read_text(encoding="utf-8"))["pixels_sha256"]
                if expected != meta["pixels_sha256"]:
                    mismatches.append(f"{source} p{page}")
    if mismatches:
        raise SystemExit(f"rasters differ from the Transformers run: {mismatches}")
    r.write_json(run_dir / "rendered.json", rendered)
    if checks:
        r.write_json(run_dir / "preflight.json", checks)

    def page_job(source: str, page: int, copy: int | None = None) -> dict[str, Any]:
        suffix = f"-c{copy}" if copy is not None else ""
        return {"id": f"{source}-p{page:04d}{suffix}", "source": source, "pages": [page],
                "images": [rendered[source][page]["image"]], "crop_mode": True}

    local = [page_job(s, p) for s in rendered for p in range(1, 9)]
    multi = [{"id": f"{s}-p0001-p0008", "source": s, "pages": list(range(1, 9)),
              "images": [rendered[s][p]["image"] for p in range(1, 9)], "crop_mode": False} for s in rendered]
    plans = {
        "warmup": ([page_job("storypath", 1)], 1),
        "seq": (local, 1),
        "conc16": (local, 16),
        "conc64": ([page_job(s, p, c) for c in range(4) for s in rendered for p in range(1, 9)], 64),
        "multi": (multi, 1),
    }
    wanted = [s for s in args.scenarios.split(",") if s]
    unknown = set(wanted) - set(plans)
    if unknown:
        raise SystemExit(f"unknown scenarios: {sorted(unknown)}")

    profiles = PROFILES[PROFILES.index(args.profile):] if args.profile else PROFILES
    sampler = GpuSampler().start()
    proc, profile = (None, "external") if args.no_launch else launch(args.model_dir, run_dir, profiles,
                                                                       args.startup_timeout)
    try:
        if profile in ("half", "no-cuda-graph") and "conc64" in wanted:
            print(f"profile {profile} caps the batch at 32; conc64 then queues half its requests", flush=True)
        r.write_json(run_dir / "environment.json", environment(profile))
        from sglang.srt.sampling.custom_logit_processor import DeepseekOCRNoRepeatNGramLogitProcessor

        processor = DeepseekOCRNoRepeatNGramLogitProcessor.to_str()
        summaries = []
        for name in wanted:
            jobs, concurrency = plans[name]
            summaries.append(run_scenario(name, jobs, concurrency, processor, run_dir, sampler))
            r.write_json(run_dir / "summary.json", {"server_profile": profile, "scenarios": summaries})
    finally:
        if proc:
            stop(proc)
        sampler.close()
    print(f"done: {run_dir}")


if __name__ == "__main__":
    main()

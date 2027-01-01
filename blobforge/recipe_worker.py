"""Coordinator worker for isolated, exact-recipe MDAF adapters."""

from __future__ import annotations

import concurrent.futures
import json
import logging
import os
import signal
import socket
import tempfile
import threading
import time
import traceback as traceback_module
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Sequence

from .converters import (
    AdapterCancelled,
    AdapterStillRunning,
    ConverterExecutionError,
    ConverterRunResult,
    ProviderProbe,
    probe_provider,
    run_converter,
)
from .coordinator_client import CoordinatorClient, CoordinatorError, CoordinatorTransferUnavailable
from .recipe_runtime import AdapterRecipe
from .reprocessing import ReprocessResult, reprocess_mdaf
from .worker_schedule import WorkerSchedule

logger = logging.getLogger(__name__)
RECIPE_PRIORITIES = ("1_urgent", "2_high", "3_normal", "4_low")
UPLOAD_RETRY_DELAYS = (5, 30, 120)
BACKGROUND_UPLOADS = 3
# Answers that mean the transfer broke: timeouts, throttling, and the 499 a
# proxy gives when the body ends early.
RETRIED_UPLOAD_STATUSES = {408, 429, 499}


@dataclass(frozen=True)
class JobOutcome:
    claimed: bool
    source_key: str | None = None
    recipe_digest: str | None = None
    success: bool | None = None
    error: str | None = None
    deferred: bool = False


class _LeaseHeartbeat:
    def __init__(self, client, job: dict, worker_id: str, interval: float, stage: str,
                 *, report_worker: bool = True):
        self.client = client
        self.job = job
        self.worker_id = worker_id
        self.interval = interval
        self.stage = stage
        # A background upload must not replace the job the worker reports.
        self.report_worker = report_worker
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self.stop_event.wait(self.interval):
            try:
                if self.report_worker:
                    self.client.worker_heartbeat(
                        self.worker_id,
                        current_job=self.job["hash"],
                        metrics={"stage": self.stage},
                    )
                self.client.heartbeat(
                    self.job["hash"],
                    worker_id=self.worker_id,
                    lease_token=self.job["lease_token"],
                    progress={"stage": self.stage},
                )
            except Exception as exc:  # The fenced upload remains authoritative.
                logger.warning("Lease heartbeat failed: %s", exc)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop_event.set()
        self.thread.join(timeout=max(1.0, min(self.interval, 5.0)))


class RecipeWorker:
    """Advertise many recipe/media capabilities and dispatch each lease exactly."""

    def __init__(
        self,
        coordinator: CoordinatorClient,
        recipes: Sequence[AdapterRecipe],
        *,
        timeout_seconds: int = 86_400,
        heartbeat_interval: float = 30.0,
        converter: Callable[..., ConverterRunResult] = run_converter,
        prober: Callable[..., ProviderProbe] = probe_provider,
        reprocessor: Callable[..., ReprocessResult] = reprocess_mdaf,
        schedule: WorkerSchedule | None = None,
        window_poll_seconds: float = 1.0,
        failure_threshold: int = 3,
        failure_backoff_seconds: float = 900.0,
        failure_backoff_max_seconds: float = 14_400.0,
    ):
        if not recipes:
            raise ValueError("at least one recipe is required")
        if heartbeat_interval <= 0:
            raise ValueError("heartbeat_interval must be positive")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be at least 1")
        by_digest = {recipe.recipe_digest: recipe for recipe in recipes}
        if len(by_digest) != len(recipes):
            raise ValueError("recipe digests must be unique")
        self.coordinator = coordinator
        self.recipes = by_digest
        self.timeout_seconds = timeout_seconds
        self.heartbeat_interval = heartbeat_interval
        self.converter = converter
        self.prober = prober
        self.reprocessor = reprocessor
        self.worker_id: str | None = None
        self.stop_event = threading.Event()
        self.schedule = schedule
        self.window_poll_seconds = window_poll_seconds
        # Cancels the running adapter on shutdown or, with abort_running, when
        # the run window closes; the worker keeps running in the second case.
        self.job_cancel = threading.Event()
        self.window_closed = threading.Event()
        # Set when an adapter survived SIGKILL. The worker then keeps the
        # job's lease, stops claiming and exits non-zero: releasing would let
        # the job start a second adapter beside the first, and exiting ends
        # the survivors with the container (or the unit's control group).
        self.orphaned_adapter: AdapterStillRunning | None = None
        # A host fault (a read-only cache, a missing model) fails every job
        # within seconds; without a pause one night can turn the whole queue
        # into failed jobs. After this many consecutive failures the worker
        # stops claiming for a doubling, capped pause, and one further
        # failure after the pause pauses it again.
        self.failure_threshold = failure_threshold
        self.failure_backoff_seconds = failure_backoff_seconds
        self.failure_backoff_max_seconds = failure_backoff_max_seconds
        self.consecutive_failures = 0
        self.failure_pauses = 0
        # Set by run(background_uploads=True).
        self.uploader: concurrent.futures.ThreadPoolExecutor | None = None
        self.upload_spool: tempfile.TemporaryDirectory | None = None
        self.uploads: set[concurrent.futures.Future] = set()

    @property
    def capabilities(self) -> list[dict]:
        return [recipe.capability() for recipe in self.recipes.values()]

    def register(self) -> str:
        worker_id = self.coordinator.worker_identity()
        self.coordinator.register_worker(
            worker_id,
            {
                "hostname": socket.gethostname(),
                "worker_kind": "isolated-recipe-worker/v1",
                "capabilities": self.capabilities,
                "recipe_statuses": {
                    digest: recipe.deployment_status
                    for digest, recipe in self.recipes.items()
                },
            },
        )
        self.worker_id = worker_id
        return worker_id

    def process_once(self) -> JobOutcome:
        if self.worker_id is None:
            raise RuntimeError("worker must be registered before claiming jobs")
        job = self.coordinator.claim_job(
            self.worker_id,
            RECIPE_PRIORITIES,
            capabilities=self.capabilities,
        )
        if job is None:
            return JobOutcome(claimed=False)
        logger.info(
            "Claimed %s (%s, recipe %s)",
            job.get("hash"),
            job.get("original_name") or "unnamed",
            str((job.get("capability") or {}).get("recipe_digest") or job.get("recipe_digest") or "")[:19],
        )
        self.job_cancel.clear()
        self.window_closed.clear()
        finished = threading.Event()
        watcher = threading.Thread(target=self._watch_cancellation, args=(finished,), daemon=True)
        watcher.start()
        try:
            return self._process_claimed(job)
        finally:
            finished.set()
            watcher.join()

    def _watch_cancellation(self, finished: threading.Event) -> None:
        while not finished.wait(self.window_poll_seconds):
            if self.stop_event.is_set():
                self.job_cancel.set()
                return
            if (
                self.schedule is not None
                and self.schedule.abort_running
                and not self.schedule.is_allowed()
            ):
                logger.info("Run window closed; cancelling the active job")
                self.window_closed.set()
                self.job_cancel.set()
                return

    def _upload(self, source_key: str, artifact: Path, lease: str) -> None:
        """Retry a broken connection: the finished conversion is worth more than the wait."""
        size = artifact.stat().st_size / 1e6
        for delay in (*UPLOAD_RETRY_DELAYS, None):
            started = time.monotonic()
            try:
                self.coordinator.upload_job_output(
                    source_key, str(artifact), worker_id=self.worker_id, lease_token=lease
                )
                logger.info("Uploaded %.1f MB in %.0f s", size, time.monotonic() - started)
                return
            except CoordinatorError as exc:
                if (
                    exc.status is not None
                    and exc.status < 500
                    and exc.status not in RETRIED_UPLOAD_STATUSES
                ):
                    raise
                logger.warning("Upload of %.1f MB broke after %.0f s: %s",
                               size, time.monotonic() - started, exc)
                if delay is None or self.stop_event.wait(delay):
                    raise

    def _publish(
        self, job: dict, artifact: Path, result: dict, elapsed_seconds: float,
        *, report_worker: bool = True,
    ) -> None:
        source_key, lease = str(job["hash"]), str(job["lease_token"])
        with _LeaseHeartbeat(
            self.coordinator, job, self.worker_id, self.heartbeat_interval, "uploading",
            report_worker=report_worker,
        ):
            self._upload(source_key, artifact, lease)
            self.coordinator.complete(
                source_key,
                worker_id=self.worker_id,
                lease_token=lease,
                result=result,
                metrics={"elapsed_seconds": elapsed_seconds},
            )
        logger.info("Completed %s in %.0f s", source_key, elapsed_seconds)
        for diagnostic in result["diagnostics"]:
            if diagnostic.get("code") == "lost-text":
                logger.warning("%s: no text on pages %s", source_key, diagnostic.get("pages"))

    def _publish_in_background(
        self, job: dict, artifact: Path, result: dict, elapsed_seconds: float
    ) -> JobOutcome:
        source_key, digest = str(job["hash"]), result["recipe_digest"]
        lease = {"worker_id": self.worker_id, "lease_token": str(job["lease_token"])}
        try:
            self._publish(job, artifact, result, elapsed_seconds, report_worker=False)
            return JobOutcome(True, source_key, digest, True)
        except Exception as exc:
            logger.warning("Publishing %s failed: %s", source_key, exc)
            stopping = self.stop_event.is_set()
            try:
                if stopping:
                    self.coordinator.release(
                        source_key, **lease, reason="worker shutdown requested"
                    )
                else:
                    self.coordinator.fail(
                        source_key, **lease, error=str(exc),
                        traceback=traceback_module.format_exc(),
                        context={"recipe_digest": digest, "stage": "uploading"},
                    )
            except Exception as report_error:
                logger.error("Could not report failed lease %s: %s", source_key, report_error)
            return JobOutcome(True, source_key, digest, None if stopping else False,
                              str(exc), stopping)
        finally:
            artifact.unlink(missing_ok=True)

    def _finished_upload(self, *, wait: bool) -> JobOutcome | None:
        done, _ = concurrent.futures.wait(
            self.uploads, timeout=None if wait else 0,
            return_when=concurrent.futures.FIRST_COMPLETED,
        )
        if not done:
            return None
        future = done.pop()
        self.uploads.discard(future)
        return future.result()

    def _next_outcome(self, *, may_claim: bool) -> JobOutcome:
        """Return an upload that ended, or else claim and convert a job.

        Claims wait while every upload slot is busy, so results cannot pile up.
        """
        if self.uploads:
            busy = len(self.uploads) >= BACKGROUND_UPLOADS or not may_claim
            if (finished := self._finished_upload(wait=busy)) is not None:
                return finished
        outcome = self.process_once()
        if not outcome.claimed and self.uploads:
            return self._finished_upload(wait=True) or outcome
        return outcome

    def _process_claimed(self, job: dict) -> JobOutcome:
        source_key = str(job["hash"])
        lease = str(job.get("lease_token") or "")
        capability = job.get("capability") or {}
        digest = str(capability.get("recipe_digest") or job.get("recipe_digest") or "")
        recipe = self.recipes.get(digest)
        if recipe is None or not lease:
            if lease:
                self.coordinator.release(
                    source_key,
                    worker_id=self.worker_id,
                    lease_token=lease,
                    reason="claimed capability is not executable by this worker",
                )
            return JobOutcome(
                claimed=True,
                source_key=source_key,
                recipe_digest=digest or None,
                success=False,
                error="unknown or malformed claimed capability",
            )
        input_kind = str(job.get("input_kind") or (job.get("input") or {}).get("kind") or "source")
        if input_kind not in recipe.input_kinds:
            self.coordinator.release(
                source_key,
                worker_id=self.worker_id,
                lease_token=lease,
                reason="claimed input kind does not match exact recipe capability",
            )
            return JobOutcome(
                claimed=True,
                source_key=source_key,
                recipe_digest=digest,
                success=False,
                error="input kind mismatch",
            )
        if str(job.get("media_type")) not in recipe.media_types:
            self.coordinator.release(
                source_key,
                worker_id=self.worker_id,
                lease_token=lease,
                reason="claimed media type does not match exact recipe",
            )
            return JobOutcome(
                claimed=True,
                source_key=source_key,
                recipe_digest=digest,
                success=False,
                error="media type mismatch",
            )

        quota_reservation_id: str | None = None
        quota_report_path: Path | None = None
        quota_probe: ProviderProbe | None = None
        quota_settled = False
        quota_report_state: str | None = None
        try:
            self.coordinator.worker_heartbeat(
                self.worker_id,
                current_job=source_key,
                metrics={"stage": "downloading"},
            )
            self.coordinator.heartbeat(
                source_key,
                worker_id=self.worker_id,
                lease_token=lease,
                progress={"stage": "downloading"},
            )
            with tempfile.TemporaryDirectory(prefix="blobforge-recipe-worker-") as temporary:
                root = Path(temporary)
                source = root / (
                    "parent.mdaf" if input_kind == "artifact" else f"source{recipe.input_suffix}"
                )
                artifact = root / "artifact.mdaf"
                try:
                    self.coordinator.download_job_input(job, str(source))
                except CoordinatorTransferUnavailable as exc:
                    self.coordinator.release(
                        source_key,
                        worker_id=self.worker_id,
                        lease_token=lease,
                        reason="source transfer network unavailable",
                    )
                    return JobOutcome(
                        True, source_key, digest, None, str(exc), True
                    )
                if input_kind == "source" and recipe.provider_account is not None:
                    self.coordinator.heartbeat(
                        source_key,
                        worker_id=self.worker_id,
                        lease_token=lease,
                        progress={"stage": "provider-preflight"},
                    )
                    quota_probe = self.prober(
                        recipe.command,
                        source,
                        parameters=recipe.parameters,
                        timeout_seconds=min(self.timeout_seconds, 300),
                        environment=recipe.environment,
                        cancel_event=self.job_cancel,
                    )
                    if (
                        quota_probe.account_key != recipe.provider_account
                        or quota_probe.provider != recipe.provider
                    ):
                        raise ValueError(
                            "provider probe does not match the exact recipe capability"
                        )
                    authorization = self.coordinator.reserve_quota(
                        source_key,
                        lease_token=lease,
                        probe=quota_probe.raw,
                    )
                    if not authorization.get("authorized"):
                        return JobOutcome(
                            True,
                            source_key,
                            digest,
                            None,
                            str(authorization.get("reason") or "quota deferred"),
                            True,
                        )
                    reservation = authorization.get("reservation") or {}
                    quota_reservation_id = str(reservation.get("id") or "")
                    if not quota_reservation_id:
                        raise RuntimeError("coordinator did not return a quota reservation")
                    quota_report_path = root / "provider-attempt.json"
                work_stage = "reprocessing" if input_kind == "artifact" else "converting"
                self.coordinator.heartbeat(
                    source_key,
                    worker_id=self.worker_id,
                    lease_token=lease,
                    progress={"stage": work_stage},
                )
                with _LeaseHeartbeat(
                    self.coordinator,
                    job,
                    self.worker_id,
                    self.heartbeat_interval,
                    work_stage,
                ):
                    started = time.monotonic()
                    if input_kind == "artifact":
                        metadata = {}
                        if recipe.recipe.get("normalization", {}).get("profile") in {"wiki-v3", "wiki-v4", "wiki-v5", "wiki-v6", "wiki-v7", "wiki-v8", "wiki-v9"} and job.get("original_name"):
                            metadata["source_name"] = job["original_name"]
                        result = self.reprocessor(source, recipe.recipe, artifact, **metadata)
                        elapsed_seconds = time.monotonic() - started
                        diagnostics: list[dict] = []
                        identity = str(result.identity)
                    else:
                        try:
                            result = self.converter(
                                recipe.command,
                                source,
                                artifact,
                                parameters=recipe.parameters,
                                recipe=recipe.recipe,
                                original_name=job.get("original_name"),
                                timeout_seconds=self.timeout_seconds,
                                environment=recipe.environment,
                                attempt_report_path=quota_report_path,
                                reservation_id=quota_reservation_id,
                                cancel_event=self.job_cancel,
                            )
                        except Exception:
                            # Settle durable provider evidence before leaving
                            # the temporary-directory context that owns it.
                            if (
                                quota_reservation_id
                                and quota_report_path
                                and quota_report_path.is_file()
                            ):
                                report = json.loads(
                                    quota_report_path.read_text(encoding="utf-8")
                                )
                                quota_report_state = str(report.get("state") or "")
                                self.coordinator.settle_quota(
                                    quota_reservation_id, report
                                )
                                quota_settled = True
                            raise
                        elapsed_seconds = result.elapsed_seconds
                        diagnostics = list(result.diagnostics)
                        identity = result.identity
                        if quota_reservation_id:
                            if result.provider_attempt is None:
                                raise RuntimeError(
                                    "quota-managed adapter omitted its attempt report"
                                )
                            quota_report_state = str(
                                result.provider_attempt.get("state") or ""
                            )
                            self.coordinator.settle_quota(
                                quota_reservation_id, result.provider_attempt
                            )
                            quota_settled = True
                self.coordinator.heartbeat(
                    source_key,
                    worker_id=self.worker_id,
                    lease_token=lease,
                    progress={"stage": "uploading"},
                )
                result_record = {
                    "artifact_type": recipe.artifact_type,
                    "converter_backend": recipe.backend,
                    "converter_version": str(
                        (recipe.recipe.get("adapter") or {}).get("version")
                        or "unavailable"
                    ),
                    "deployment_status": recipe.deployment_status,
                    "diagnostics": diagnostics,
                    "execution_mode": input_kind,
                    "legacy": False,
                    "logical_identity": identity,
                    "media_type": "application/zip",
                    "recipe_digest": digest,
                    **(
                        {"quota_reservation_id": quota_reservation_id}
                        if quota_reservation_id
                        else {}
                    ),
                }
                if self.uploader is not None:
                    kept = Path(self.upload_spool.name) / f"{source_key}.mdaf"
                    os.replace(artifact, kept)
                    self.uploads.add(self.uploader.submit(
                        self._publish_in_background, job, kept, result_record, elapsed_seconds
                    ))
                    logger.info("Converted %s in %.0f s; uploading in the background",
                                source_key, elapsed_seconds)
                    return JobOutcome(True, source_key, digest)
                self._publish(job, artifact, result_record, elapsed_seconds)
            return JobOutcome(True, source_key, digest, True)
        except Exception as exc:
            if quota_reservation_id and not quota_settled:
                try:
                    if (
                        isinstance(exc, ConverterExecutionError)
                        and exc.provider_attempt is not None
                    ):
                        report = exc.provider_attempt
                    elif quota_report_path and quota_report_path.is_file():
                        report = json.loads(
                            quota_report_path.read_text(encoding="utf-8")
                        )
                    elif quota_probe is not None:
                        report = {
                            "contract": "dev.tionis.blobforge.provider-attempt/v1",
                            "reservation_id": quota_reservation_id,
                            "provider": quota_probe.provider,
                            "account_key": quota_probe.account_key,
                            "currency": quota_probe.currency,
                            "list_currency": quota_probe.estimate_currency,
                            "checkpoint_key": quota_probe.checkpoint_key,
                            "state": "cache_hit" if quota_probe.cache_hit else "ambiguous",
                            "cache_hit": quota_probe.cache_hit,
                            "requests": 0 if quota_probe.cache_hit else quota_probe.requests,
                            "pages": 0 if quota_probe.cache_hit else quota_probe.pages,
                            "estimated_micro_usd": (
                                0 if quota_probe.cache_hit else quota_probe.estimated_micro_usd
                            ),
                            "list_micro_usd": 0 if quota_probe.cache_hit else None,
                            "billed_micro_usd": None,
                            "credits_micro_usd": None,
                            "detail": "worker lost adapter report; purchase outcome is ambiguous",
                        }
                    else:
                        report = None
                    if report is not None:
                        quota_report_state = str(report.get("state") or "")
                        self.coordinator.settle_quota(quota_reservation_id, report)
                        quota_settled = True
                except Exception as settlement_error:
                    logger.error(
                        "Could not settle provider reservation %s: %s",
                        quota_reservation_id,
                        settlement_error,
                    )
            if isinstance(exc, AdapterStillRunning):
                logger.critical(
                    "Job %s: %s. Keeping its lease and stopping the worker so "
                    "the job is not claimed beside a running adapter.",
                    source_key,
                    exc,
                )
                self.orphaned_adapter = exc
                self.stop_event.set()
                return JobOutcome(True, source_key, digest, None, str(exc), True)
            shutdown_requested = (
                isinstance(exc, AdapterCancelled)
                or self.stop_event.is_set()
                or self.job_cancel.is_set()
            )
            if shutdown_requested and quota_report_state != "ambiguous":
                try:
                    self.coordinator.release(
                        source_key,
                        worker_id=self.worker_id,
                        lease_token=lease,
                        reason=(
                            "run window closed"
                            if self.window_closed.is_set()
                            else "worker shutdown requested"
                        ),
                    )
                except Exception as release_error:
                    logger.error(
                        "Could not release shutdown lease %s: %s",
                        source_key,
                        release_error,
                    )
                return JobOutcome(True, source_key, digest, None, str(exc), True)
            if quota_report_state == "rate_limited":
                return JobOutcome(True, source_key, digest, None, str(exc), True)
            try:
                self.coordinator.fail(
                    source_key,
                    worker_id=self.worker_id,
                    lease_token=lease,
                    error=str(exc),
                    traceback=traceback_module.format_exc(),
                    context={
                        "recipe_digest": digest,
                        "backend": recipe.backend,
                        "input_kind": input_kind,
                        "parent_recipe_digest": job.get("parent_recipe_digest"),
                    },
                )
            except Exception as report_error:
                logger.error(
                    "Could not report failed lease %s: %s", source_key, report_error
                )
            logger.warning("Job %s failed: %s", source_key, str(exc)[-2000:])
            return JobOutcome(True, source_key, digest, False, str(exc))

    def _record_outcome(self, outcome: JobOutcome) -> float:
        """Track consecutive failures; return how long to pause claiming."""
        if not outcome.claimed or outcome.deferred or outcome.success is None:
            return 0.0
        if outcome.success:
            self.consecutive_failures = 0
            self.failure_pauses = 0
            return 0.0
        self.consecutive_failures += 1
        if self.consecutive_failures < self.failure_threshold:
            return 0.0
        pause = min(
            self.failure_backoff_seconds * (2 ** self.failure_pauses),
            self.failure_backoff_max_seconds,
        )
        self.failure_pauses += 1
        return pause

    def _pause_after_failures(self, worker_id: str, pause: float) -> None:
        until = int((time.time() + pause) * 1000)
        logger.error(
            "%d consecutive jobs failed; pausing claims for %.0f s. Check the "
            "worker host: repeated fast failures usually mean a host fault, "
            "not bad inputs.",
            self.consecutive_failures,
            pause,
        )
        try:
            self.coordinator.worker_heartbeat(
                worker_id,
                current_job=None,
                metrics={
                    "stage": "suspended",
                    "reason": "consecutive_failures",
                    "failures": self.consecutive_failures,
                    "until": until,
                },
            )
        except Exception as exc:
            logger.error("Could not report the failure pause: %s", exc)
        self.stop_event.wait(pause)

    def run(
        self,
        *,
        run_once: bool = False,
        idle_sleep: float = 10.0,
        max_jobs: int | None = None,
        exit_when_empty: bool = False,
        background_uploads: bool = False,
    ) -> int:
        """Claim jobs until stopped.

        ``max_jobs`` and ``exit_when_empty`` end the run for hosts billed by
        time. A run that ends by itself after failures also stops instead of
        sitting out the failure pause there.

        ``background_uploads`` converts the next job while finished ones
        upload, for a slow link to the coordinator. A job then counts as
        finished once it is published, and a stop waits for running uploads.
        """
        if max_jobs is not None and max_jobs < 1:
            raise ValueError("max_jobs must be at least 1")
        finished_jobs = 0
        worker_id = self.register()
        logger.info(
            "Registered %s with %s%s",
            worker_id,
            ", ".join(recipe.backend for recipe in self.recipes.values()),
            f"; run window {self.schedule.describe()}" if self.schedule else "",
        )
        previous_handlers: dict[int, object] = {}
        if threading.current_thread() is threading.main_thread():
            for signum in (signal.SIGINT, signal.SIGTERM):
                previous_handlers[signum] = signal.getsignal(signum)
                signal.signal(signum, lambda *_args: self.stop_event.set())
        if background_uploads and not run_once:
            self.upload_spool = tempfile.TemporaryDirectory(prefix="blobforge-uploads-")
            self.uploader = concurrent.futures.ThreadPoolExecutor(BACKGROUND_UPLOADS)
        try:
            while not self.stop_event.is_set():
                if self.schedule is not None and not self.schedule.is_allowed():
                    if run_once:
                        return 0
                    self.coordinator.worker_heartbeat(
                        worker_id,
                        current_job=None,
                        metrics={"stage": "suspended", "reason": "run_window",
                                 "schedule": self.schedule.describe()},
                    )
                    self.stop_event.wait(
                        max(1.0, min(self.schedule.seconds_until_next_allowed(), 300.0))
                    )
                    continue
                self.coordinator.worker_heartbeat(worker_id, current_job=None)
                outcome = self._next_outcome(
                    may_claim=max_jobs is None
                    or finished_jobs + len(self.uploads) < max_jobs
                )
                if self.orphaned_adapter is not None:
                    return 1
                if run_once and outcome.claimed:
                    return 0 if outcome.success or outcome.deferred else 1
                pause = self._record_outcome(outcome)
                if outcome.claimed and outcome.success is not None:
                    finished_jobs += 1
                    if max_jobs is not None and finished_jobs >= max_jobs:
                        logger.info("Finished %d job(s); stopping", finished_jobs)
                        return 0
                if pause > 0 and exit_when_empty:
                    logger.error(
                        "%d consecutive jobs failed; stopping", self.consecutive_failures
                    )
                    return 1
                if pause > 0:
                    self._pause_after_failures(worker_id, pause)
                    continue
                if outcome.deferred:
                    if run_once:
                        return 0
                    self.stop_event.wait(idle_sleep)
                elif not outcome.claimed:
                    if run_once:
                        return 0
                    if exit_when_empty:
                        logger.info("No job to claim; stopping")
                        return 0
                    self.stop_event.wait(idle_sleep)
        finally:
            if self.uploader is not None:
                if self.uploads:
                    logger.info("Waiting for %d upload(s)", len(self.uploads))
                self.uploader.shutdown(wait=True)
                self.upload_spool.cleanup()
                self.uploader = None
                self.uploads.clear()
            try:
                self.coordinator.deregister_worker(worker_id)
            finally:
                for signum, handler in previous_handlers.items():
                    signal.signal(signum, handler)
        return 1 if self.orphaned_adapter is not None else 0

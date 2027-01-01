import json
import os
import signal
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from blobforge.converters import (
    ConverterRunResult,
    ProviderProbe,
)
from blobforge.coordinator_client import CoordinatorError, CoordinatorTransferUnavailable
from blobforge.recipe_runtime import (
    AdapterRecipe,
    datalab_wiki_v1_recipe,
    marker1_enriched_v1_recipe,
    mistral_wiki_v3_recipe,
)
from blobforge.recipe_worker import RecipeWorker


def _recipe(digest, media_type):
    return AdapterRecipe(
        key=digest,
        backend=f"backend-{digest}",
        recipe={"engine": f"backend-{digest}"},
        recipe_digest=digest,
        media_types=(media_type,),
        artifact_type="mdaf/v1",
        input_suffix=".pdf" if media_type == "application/pdf" else ".flac",
        command=("adapter", digest),
        parameters={"recipe_digest": digest},
        environment={},
        deployment_status="test",
    )


def test_marker1_enriched_runtime_is_explicit_assignment_and_lifecycle_recipe():
    runtime = marker1_enriched_v1_recipe()

    assert runtime.backend == "marker-pdf-enriched"
    assert runtime.claim_unassigned is False
    assert runtime.input_kinds == ("source",)
    assert runtime.parameters["recipe_digest"] == runtime.recipe_digest
    assert runtime.recipe["lifecycle"]["extraction"]["recipe_digest"] == (
        runtime.recipe["base_recipe"]["digest"]
    )
    assert runtime.recipe["pdf_enrichment"]["base_recipe"] == (
        "pdf-enrichment-v1.json"
    )


class FakeCoordinator:
    def __init__(self, jobs):
        self.jobs = list(jobs)
        self.registered = None
        self.completed = []
        self.failed = []
        self.released = []
        self.quota_authorization = None
        self.quota_settled = []

    def worker_identity(self):
        return "mixed-worker"

    def register_worker(self, worker_id, metadata):
        self.registered = (worker_id, metadata)
        return {}

    def claim_job(self, worker_id, priorities, **kwargs):
        self.claim_capabilities = kwargs["capabilities"]
        return self.jobs.pop(0) if self.jobs else None

    def heartbeat(self, *args, **kwargs):
        pass

    def worker_heartbeat(self, *args, **kwargs):
        pass

    def deregister_worker(self, *args, **kwargs):
        pass

    def download_job_input(self, job, path):
        Path(path).write_bytes(job.get("source", b"source"))

    def upload_job_output(self, key, path, **kwargs):
        assert Path(path).read_bytes() == b"mdaf"

    def complete(self, key, **kwargs):
        self.completed.append((key, kwargs))

    def fail(self, key, **kwargs):
        self.failed.append((key, kwargs))

    def release(self, key, **kwargs):
        self.released.append((key, kwargs))

    def reserve_quota(self, key, **kwargs):
        if self.quota_authorization is not None:
            return self.quota_authorization
        return {"authorized": True, "reservation": {"id": f"qres-{key}"}}

    def settle_quota(self, identifier, report):
        self.quota_settled.append((identifier, report))
        return {"id": identifier, "state": report["state"]}


def _job(key, recipe, media_type):
    return {
        "hash": key,
        "lease_token": f"lease-{key}",
        "media_type": media_type,
        "capability": recipe.capability(),
    }


def test_worker_advertises_and_dispatches_alternating_media_recipes(tmp_path):
    pdf = _recipe("pdf-v1", "application/pdf")
    audio = _recipe("audio-v1", "audio/flac")
    coordinator = FakeCoordinator([_job("a", audio, "audio/flac"), _job("b", pdf, "application/pdf")])
    coordinator.jobs[1]["original_name"] = "London Falling.pdf"
    calls = []

    def convert(command, source, output, **kwargs):
        assert kwargs["original_name"] == (
            "London Falling.pdf" if command[-1] == "pdf-v1" else None
        )
        calls.append(
            (command[-1], Path(source).suffix, Path(source).read_bytes(), kwargs["parameters"])
        )
        Path(output).write_bytes(b"mdaf")
        return ConverterRunResult(Path(output), f"identity-{command[-1]}", 1.5, ())

    worker = RecipeWorker(coordinator, [pdf, audio], converter=convert, heartbeat_interval=3600)
    assert worker.register() == "mixed-worker"
    assert len(coordinator.registered[1]["capabilities"]) == 2
    assert worker.process_once().success
    assert worker.process_once().success
    assert [call[0] for call in calls] == ["audio-v1", "pdf-v1"]
    assert [call[1] for call in calls] == [".flac", ".pdf"]
    assert [value[0] for value in coordinator.completed] == ["a", "b"]
    first_result = coordinator.completed[0][1]["result"]
    assert first_result["logical_identity"] == "identity-audio-v1"
    assert first_result["converter_backend"] == "backend-audio-v1"
    assert first_result["artifact_type"] == "mdaf/v1"


def test_source_transfer_outage_releases_without_consuming_retry():
    recipe = _recipe("pdf-v1", "application/pdf")

    class UnavailableCoordinator(FakeCoordinator):
        def download_job_input(self, job, path):
            raise CoordinatorTransferUnavailable(
                "Input download failed: network is unreachable"
            )

    coordinator = UnavailableCoordinator(
        [_job("transfer-outage", recipe, "application/pdf")]
    )
    worker = RecipeWorker(coordinator, [recipe], heartbeat_interval=3600)
    worker.register()
    outcome = worker.process_once()
    assert outcome.deferred
    assert outcome.success is None
    assert coordinator.released[0][0] == "transfer-outage"
    assert coordinator.failed == []


def test_worker_stop_event_prevents_claim_and_deregisters_without_idle_delay():
    coordinator = FakeCoordinator([])
    worker = RecipeWorker(coordinator, [_recipe("pdf-v1", "application/pdf")])
    worker.stop_event.set()

    assert worker.run(idle_sleep=60) == 0
    assert coordinator.jobs == []


@pytest.mark.skipif(os.name != "posix", reason="signal delivery is POSIX")
def test_worker_sigterm_interrupts_idle_sleep_and_exits_cleanly():
    class SignalCoordinator(FakeCoordinator):
        sent = False

        def worker_heartbeat(self, *args, **kwargs):
            if not self.sent:
                self.sent = True
                os.kill(os.getpid(), signal.SIGTERM)

    coordinator = SignalCoordinator([])
    worker = RecipeWorker(coordinator, [_recipe("pdf-v1", "application/pdf")])
    started = time.monotonic()

    assert worker.run(idle_sleep=60) == 0
    assert time.monotonic() - started < 1


def test_worker_releases_unknown_claim_without_executing():
    known = _recipe("known", "application/pdf")
    unknown = _recipe("unknown", "application/pdf")
    coordinator = FakeCoordinator([_job("a", unknown, "application/pdf")])
    worker = RecipeWorker(coordinator, [known], converter=lambda *a, **k: None)
    worker.register()
    outcome = worker.process_once()
    assert outcome.success is False
    assert coordinator.released[0][0] == "a"
    assert coordinator.completed == []


def test_worker_reports_adapter_failure_and_retains_recipe_context():
    recipe = _recipe("pdf-v1", "application/pdf")
    coordinator = FakeCoordinator([_job("a", recipe, "application/pdf")])

    def fail(*args, **kwargs):
        raise RuntimeError("broken adapter")

    worker = RecipeWorker(coordinator, [recipe], converter=fail)
    worker.register()
    outcome = worker.process_once()
    assert not outcome.success
    assert coordinator.failed[0][1]["context"]["recipe_digest"] == "pdf-v1"


def test_worker_reprocesses_artifact_input_without_running_converter():
    base = _recipe("target-v1", "application/pdf")
    recipe = AdapterRecipe(
        **{
            **base.__dict__,
            "input_kinds": ("source", "artifact"),
        }
    )
    job = _job("a", recipe, "application/pdf")
    job.update(
        {
            "input_kind": "artifact",
            "parent_recipe_digest": "parent-v1",
            "source": b"parent-mdaf",
            "input": {"kind": "artifact"},
        }
    )
    coordinator = FakeCoordinator([job])
    calls = []

    def reprocess(parent, target, output):
        calls.append((Path(parent).suffix, Path(parent).read_bytes(), target))
        Path(output).write_bytes(b"mdaf")
        return SimpleNamespace(identity="derived-identity")

    worker = RecipeWorker(
        coordinator,
        [recipe],
        converter=lambda *args, **kwargs: pytest.fail("converter must not run"),
        reprocessor=reprocess,
        heartbeat_interval=3600,
    )
    worker.register()
    outcome = worker.process_once()
    assert outcome.success
    assert calls == [(".mdaf", b"parent-mdaf", recipe.recipe)]
    completed = coordinator.completed[0][1]["result"]
    assert completed["execution_mode"] == "artifact"
    assert completed["logical_identity"] == "derived-identity"


def test_mistral_canary_runtime_is_exact_and_secret_free(tmp_path):
    recipe = mistral_wiki_v3_recipe(
        max_pages=250,
        max_cost_usd=1.0,
        response_cache=tmp_path / "cache",
        api_rights_confirmed=True,
        billing_currency="EUR",
    )
    assert recipe.recipe_digest == (
        "blake3:3f504116b8747b311f07310ea48b53eddaf4a37330ffe6c29e015f06d4185139"
    )
    assert recipe.artifact_type == "mdaf/v1"
    assert "MISTRAL_API_KEY" not in recipe.environment
    assert recipe.deployment_status == "canary"
    assert recipe.input_kinds == ("source", "artifact")
    assert recipe.claim_unassigned is False
    assert recipe.capability()["claim_unassigned"] is False
    assert recipe.parameters["billing_currency"] == "EUR"

    cached = mistral_wiki_v3_recipe(
        max_pages=250,
        max_cost_usd=1.0,
        response_cache=tmp_path / "cache",
        api_rights_confirmed=True,
        cache_only=True,
    )
    assert cached.environment["MISTRAL_API_KEY"] == ""

    datalab = datalab_wiki_v1_recipe(
        max_pages=250,
        max_cost_usd=1.0,
        response_cache=tmp_path / "datalab-cache",
        api_rights_confirmed=True,
    )
    assert datalab.recipe_digest == (
        "blake3:fcc851f8e84d0c22e44200208ccd50d76319c5aec6d3bc1de6bc9b026d3ac502"
    )
    assert datalab.provider == "datalab"
    assert datalab.provider_account == "datalab:primary"
    assert datalab.input_kinds == ("source",)
    assert datalab.claim_unassigned is False


def test_hosted_worker_reserves_and_settles_before_completion(tmp_path):
    base = _recipe("hosted-v1", "application/pdf")
    recipe = AdapterRecipe(
        **{
            **base.__dict__,
            "provider": "test-provider",
            "provider_account": "test:primary",
        }
    )
    coordinator = FakeCoordinator([_job("paid", recipe, "application/pdf")])
    probe = ProviderProbe(
        provider="test-provider",
        account_key="test:primary",
        checkpoint_key="checkpoint:paid",
        cache_hit=False,
        requests=1,
        pages=8,
        estimated_micro_usd=32_000,
        raw={
            "contract": "dev.tionis.blobforge.provider-probe/v1",
            "provider": "test-provider",
            "account_key": "test:primary",
            "checkpoint_key": "checkpoint:paid",
            "cache_hit": False,
            "requests": 1,
            "pages": 8,
            "estimated_micro_usd": 32_000,
        },
    )

    def convert(_command, _source, output, **kwargs):
        report = {
            "contract": "dev.tionis.blobforge.provider-attempt/v1",
            "reservation_id": kwargs["reservation_id"],
            "provider": "test-provider",
            "account_key": "test:primary",
            "checkpoint_key": "checkpoint:paid",
            "state": "committed",
            "requests": 1,
            "pages": 8,
            "list_micro_usd": 32_000,
            "billed_micro_usd": 0,
            "credits_micro_usd": 32_000,
        }
        Path(kwargs["attempt_report_path"]).write_text(json.dumps(report))
        Path(output).write_bytes(b"mdaf")
        return ConverterRunResult(Path(output), "paid-identity", 1.0, (), report)

    worker = RecipeWorker(
        coordinator,
        [recipe],
        converter=convert,
        prober=lambda *_args, **_kwargs: probe,
        heartbeat_interval=3600,
    )
    worker.register()
    outcome = worker.process_once()
    assert outcome.success
    assert coordinator.quota_settled[0][0] == "qres-paid"
    assert coordinator.quota_settled[0][1]["state"] == "committed"
    assert coordinator.completed[0][0] == "paid"


def test_packaging_upload_failure_keeps_committed_provider_settlement(tmp_path):
    base = _recipe("hosted-v1", "application/pdf")
    recipe = AdapterRecipe(
        **{**base.__dict__, "provider": "test-provider", "provider_account": "test:primary"}
    )

    class UploadFailureCoordinator(FakeCoordinator):
        def upload_job_output(self, key, path, **kwargs):
            raise RuntimeError("injected artifact upload failure")

    coordinator = UploadFailureCoordinator([_job("packaging-failure", recipe, "application/pdf")])
    probe = ProviderProbe(
        "test-provider", "test:primary", "checkpoint:packaging-failure", False,
        1, 8, 32_000,
        {"contract": "dev.tionis.blobforge.provider-probe/v1", "provider": "test-provider",
         "account_key": "test:primary", "checkpoint_key": "checkpoint:packaging-failure",
         "cache_hit": False, "requests": 1, "pages": 8,
         "estimated_micro_usd": 32_000},
    )

    def convert(_command, _source, output, **kwargs):
        report = {
            "contract": "dev.tionis.blobforge.provider-attempt/v1",
            "reservation_id": kwargs["reservation_id"], "provider": "test-provider",
            "account_key": "test:primary", "checkpoint_key": "checkpoint:packaging-failure",
            "state": "committed", "requests": 1, "pages": 8,
            "list_micro_usd": 32_000, "billed_micro_usd": 32_000,
            "credits_micro_usd": 0,
        }
        Path(kwargs["attempt_report_path"]).write_text(json.dumps(report))
        Path(output).write_bytes(b"mdaf")
        return ConverterRunResult(Path(output), "identity", 1.0, (), report)

    worker = RecipeWorker(
        coordinator, [recipe], converter=convert,
        prober=lambda *_args, **_kwargs: probe, heartbeat_interval=3600,
    )
    worker.register()
    outcome = worker.process_once()
    assert not outcome.success
    assert coordinator.quota_settled[0][1]["state"] == "committed"
    assert coordinator.failed[0][0] == "packaging-failure"
    assert coordinator.completed == []


def test_converter_failure_keeps_attached_provider_settlement(tmp_path):
    base = _recipe("hosted-v1", "application/pdf")
    recipe = AdapterRecipe(
        **{**base.__dict__, "provider": "test-provider", "provider_account": "test:primary"}
    )
    coordinator = FakeCoordinator([_job("adapter-failure", recipe, "application/pdf")])
    probe = ProviderProbe(
        "test-provider", "test:primary", "checkpoint:adapter-failure", False,
        1, 8, 32_000,
        {"contract": "dev.tionis.blobforge.provider-probe/v1", "provider": "test-provider",
         "account_key": "test:primary", "checkpoint_key": "checkpoint:adapter-failure",
         "cache_hit": False, "requests": 1, "pages": 8,
         "estimated_micro_usd": 32_000},
    )
    report = {
        "contract": "dev.tionis.blobforge.provider-attempt/v1",
        "reservation_id": "qres-paid", "provider": "test-provider",
        "account_key": "test:primary", "currency": "USD",
        "checkpoint_key": "checkpoint:adapter-failure", "state": "committed",
        "cache_hit": False, "requests": 1, "pages": 8,
        "estimated_micro_usd": 32_000, "list_micro_usd": 32_000,
        "billed_micro_usd": None, "credits_micro_usd": None,
    }

    def convert(*_args, **kwargs):
        Path(kwargs["attempt_report_path"]).write_text(json.dumps(report))
        raise RuntimeError("post-provider failure")

    worker = RecipeWorker(
        coordinator, [recipe], converter=convert,
        prober=lambda *_args, **_kwargs: probe, heartbeat_interval=3600,
    )
    worker.register()
    outcome = worker.process_once()
    assert not outcome.success
    assert coordinator.quota_settled[0][1]["state"] == "committed"
    assert coordinator.failed[0][0] == "adapter-failure"


def test_hosted_worker_returns_deferred_outcome_without_failure():
    base = _recipe("hosted-v1", "application/pdf")
    recipe = AdapterRecipe(
        **{
            **base.__dict__,
            "provider": "test-provider",
            "provider_account": "test:primary",
        }
    )
    coordinator = FakeCoordinator([_job("deferred", recipe, "application/pdf")])
    coordinator.quota_authorization = {
        "authorized": False,
        "reason": "quota exhausted",
        "not_before": 123,
    }
    probe = ProviderProbe(
        "test-provider",
        "test:primary",
        "checkpoint:deferred",
        False,
        1,
        8,
        32_000,
        {
            "contract": "dev.tionis.blobforge.provider-probe/v1",
            "provider": "test-provider",
            "account_key": "test:primary",
            "checkpoint_key": "checkpoint:deferred",
            "cache_hit": False,
            "requests": 1,
            "pages": 8,
            "estimated_micro_usd": 32_000,
        },
    )
    worker = RecipeWorker(
        coordinator,
        [recipe],
        converter=lambda *_args, **_kwargs: pytest.fail("deferred work must not convert"),
        prober=lambda *_args, **_kwargs: probe,
    )
    assert worker.run(run_once=True) == 0
    assert coordinator.failed == []


def test_consecutive_failures_pause_claims_and_report_suspension():
    recipe = _recipe("pdf-v1", "application/pdf")
    jobs = [_job(f"job-{index}", recipe, "application/pdf") for index in range(6)]

    class PausingCoordinator(FakeCoordinator):
        def __init__(self, jobs):
            super().__init__(jobs)
            self.worker_beats = []

        def worker_heartbeat(self, *args, **kwargs):
            self.worker_beats.append(kwargs.get("metrics") or {})

    coordinator = PausingCoordinator(jobs)

    def fail(*args, **kwargs):
        raise OSError(30, "Read-only file system", "/app/.cache")

    worker = RecipeWorker(
        coordinator,
        [recipe],
        converter=fail,
        heartbeat_interval=3600,
        failure_threshold=3,
        failure_backoff_seconds=60,
    )
    pauses = []

    def pause(worker_id, seconds):
        pauses.append(seconds)
        coordinator.worker_heartbeat(worker_id, current_job=None, metrics={
            "stage": "suspended", "reason": "consecutive_failures",
            "failures": worker.consecutive_failures,
        })
        if len(pauses) == 2:
            worker.stop_event.set()

    worker._pause_after_failures = pause
    assert worker.run(idle_sleep=0) == 0
    # Three failures trip the first pause; one more failure trips a doubled one.
    assert [key for key, _ in coordinator.failed] == ["job-0", "job-1", "job-2", "job-3"]
    assert pauses == [60, 120]
    assert coordinator.worker_beats[-1]["reason"] == "consecutive_failures"


def test_success_resets_the_consecutive_failure_count():
    recipe = _recipe("pdf-v1", "application/pdf")
    worker = RecipeWorker(FakeCoordinator([]), [recipe], failure_threshold=2,
                          failure_backoff_seconds=60)
    from blobforge.recipe_worker import JobOutcome

    failed = JobOutcome(True, "a", "pdf-v1", False, "boom")
    assert worker._record_outcome(failed) == 0
    assert worker._record_outcome(JobOutcome(True, "b", "pdf-v1", True)) == 0
    assert worker._record_outcome(failed) == 0
    assert worker._record_outcome(failed) == 60
    # Deferred work and empty polls neither count nor reset.
    assert worker._record_outcome(JobOutcome(False)) == 0
    assert worker._record_outcome(JobOutcome(True, "c", "pdf-v1", None, deferred=True)) == 0
    assert worker._record_outcome(failed) == 120


def _finished_run(job_count, *, converter=None, **options):
    recipe = _recipe("pdf-v1", "application/pdf")
    coordinator = FakeCoordinator(
        [_job(f"job-{index}", recipe, "application/pdf") for index in range(job_count)]
    )

    def convert(command, source, output, **kwargs):
        Path(output).write_bytes(b"mdaf")
        return ConverterRunResult(Path(output), "identity", 1.0, ())

    worker = RecipeWorker(coordinator, [recipe], converter=converter or convert, heartbeat_interval=3600)
    return worker.run(idle_sleep=60, **options), coordinator


def test_exit_when_empty_drains_the_queue_and_stops():
    code, coordinator = _finished_run(3, exit_when_empty=True)
    assert code == 0
    assert len(coordinator.completed) == 3


def test_max_jobs_stops_after_that_many_jobs():
    code, coordinator = _finished_run(3, max_jobs=2)
    assert code == 0
    assert len(coordinator.completed) == 2
    assert len(coordinator.jobs) == 1


def test_exit_when_empty_stops_on_repeated_failures_instead_of_pausing():
    def fail(*args, **kwargs):
        raise OSError("no GPU")

    code, coordinator = _finished_run(5, converter=fail, exit_when_empty=True)
    assert code == 1
    assert len(coordinator.failed) == 3


@pytest.mark.parametrize("failures, status, uploads, published", [
    (2, None, 3, True), (1, 499, 2, True), (1, 502, 2, True), (9, None, 4, False), (9, 409, 1, False),
])
def test_upload_retries_a_broken_connection_but_not_a_refusal(
    monkeypatch, failures, status, uploads, published
):
    monkeypatch.setattr("blobforge.recipe_worker.UPLOAD_RETRY_DELAYS", (0, 0, 0))
    attempts = []

    class FlakyCoordinator(FakeCoordinator):
        def upload_job_output(self, key, path, **kwargs):
            attempts.append(Path(path).read_bytes())
            if len(attempts) <= failures:
                raise CoordinatorError("broken", status=status)

    recipe = _recipe("marker", "application/pdf")
    coordinator = FlakyCoordinator([_job("book", recipe, "application/pdf")])
    conversions = []

    def convert(command, source, output, **kwargs):
        conversions.append(1)
        Path(output).write_bytes(b"mdaf")
        return SimpleNamespace(identity="blake3:" + "a" * 64, elapsed_seconds=1.0,
                               diagnostics=(), provider_attempt=None)

    worker = RecipeWorker(coordinator, [recipe], converter=convert)
    worker.register()
    worker.process_once()
    assert attempts == [b"mdaf"] * uploads and len(conversions) == 1
    assert bool(coordinator.completed) is published
    assert bool(coordinator.failed) is not published


def _background_run(job_count, upload, **options):
    """Run with background uploads; ``upload(key, converted)`` stands in for the transfer."""
    recipe = _recipe("pdf-v1", "application/pdf")
    converted = []

    class Coordinator(FakeCoordinator):
        def upload_job_output(self, key, path, **kwargs):
            assert Path(path).read_bytes() == key.encode()
            upload(key, converted)

    coordinator = Coordinator([])
    for index in range(job_count):
        job = _job(f"job-{index}", recipe, "application/pdf")
        coordinator.jobs.append({**job, "source": f"job-{index}".encode()})

    def convert(command, source, output, **kwargs):
        Path(output).write_bytes(Path(source).read_bytes())
        converted.append(Path(source).read_text())
        return ConverterRunResult(Path(output), "identity", 1.0, ())

    worker = RecipeWorker(coordinator, [recipe], converter=convert, heartbeat_interval=3600)
    code = worker.run(idle_sleep=60, background_uploads=True, **options)
    return code, coordinator, converted


def _wait_for(condition):
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.005)


def test_background_uploads_convert_the_next_job_meanwhile():
    def upload(key, converted):
        if key == "job-0":  # Ends only once the next job has been converted.
            _wait_for(lambda: "job-1" in converted)

    code, coordinator, _ = _background_run(3, upload, exit_when_empty=True)
    assert code == 0
    assert sorted(key for key, _ in coordinator.completed) == ["job-0", "job-1", "job-2"]


def test_background_uploads_stop_claiming_while_every_slot_is_busy():
    release = threading.Event()
    seen = []

    def upload(key, converted):
        if key == "job-2":
            time.sleep(0.2)
            seen.append(len(converted))
            release.set()
        assert release.wait(10)

    code, coordinator, converted = _background_run(5, upload, exit_when_empty=True)
    assert seen == [3]
    assert code == 0 and len(converted) == len(coordinator.completed) == 5


def test_background_uploads_respect_max_jobs():
    code, coordinator, converted = _background_run(
        4, lambda key, converted: time.sleep(0.02), max_jobs=2
    )
    assert code == 0
    assert len(converted) == len(coordinator.completed) == 2


def test_failed_background_uploads_are_reported_and_stop_the_run():
    def refuse(key, converted):
        raise CoordinatorError("refused", status=403)

    code, coordinator, converted = _background_run(20, refuse, exit_when_empty=True)
    assert code == 1
    assert len(converted) < 20
    assert len(coordinator.failed) == len(converted) and not coordinator.completed

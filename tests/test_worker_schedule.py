"""Run windows for the recipe worker."""

import threading
from datetime import datetime
from pathlib import Path

import pytest

from blobforge.converters import AdapterCancelled, AdapterStillRunning, ConverterRunResult
from blobforge.recipe_worker import RecipeWorker
from blobforge.worker_schedule import WorkerSchedule
from tests.test_recipe_worker import FakeCoordinator, _job, _recipe


class Clock:
    def __init__(self, hour, minute=0):
        self.value = datetime(2026, 12, 2, hour, minute)

    def __call__(self):
        return self.value


def test_schedule_parses_and_handles_midnight_crossing():
    clock = Clock(23)
    schedule = WorkerSchedule.from_specs(["22:00-06:00", "12:00-13:00"], now_fn=clock)
    assert schedule.is_allowed()
    clock.value = datetime(2026, 12, 2, 7, 0)
    assert not schedule.is_allowed()
    assert schedule.seconds_until_next_allowed() == 5 * 3600
    assert schedule.describe() == "22:00-06:00, 12:00-13:00"


@pytest.mark.parametrize("spec", ["22-06", "25:00-06:00", "22:00"])
def test_schedule_rejects_malformed_specs(spec):
    with pytest.raises(ValueError):
        WorkerSchedule.from_specs([spec])


def test_worker_outside_window_claims_nothing():
    recipe = _recipe("pdf-v1", "application/pdf")
    coordinator = FakeCoordinator([_job("a", recipe, "application/pdf")])
    worker = RecipeWorker(
        coordinator, [recipe],
        schedule=WorkerSchedule.from_specs(["22:00-06:00"], now_fn=Clock(12)),
    )
    assert worker.run(run_once=True) == 0
    assert len(coordinator.jobs) == 1


def test_window_close_aborts_job_and_releases_lease_without_failure():
    recipe = _recipe("pdf-v1", "application/pdf")
    coordinator = FakeCoordinator([_job("a", recipe, "application/pdf")])
    clock = Clock(5, 59)
    started = threading.Event()

    def convert(command, source, output, cancel_event, **kwargs):
        started.set()
        assert cancel_event.wait(5), "adapter was never cancelled"
        raise AdapterCancelled("adapter cancelled")

    worker = RecipeWorker(
        coordinator, [recipe], converter=convert, heartbeat_interval=3600,
        schedule=WorkerSchedule.from_specs(["22:00-06:00"], abort_running=True, now_fn=clock),
        window_poll_seconds=0.01,
    )
    worker.register()
    threading.Thread(target=lambda: (started.wait(5), setattr(clock, "value", datetime(2026, 12, 2, 6, 1)))).start()
    outcome = worker.process_once()
    assert outcome.deferred
    assert coordinator.failed == []
    assert coordinator.released[0][1]["reason"] == "run window closed"
    assert not worker.stop_event.is_set()


def test_surviving_adapter_keeps_lease_and_stops_worker():
    recipe = _recipe("pdf-v1", "application/pdf")
    coordinator = FakeCoordinator(
        [_job("a", recipe, "application/pdf"), _job("b", recipe, "application/pdf")]
    )
    clock = Clock(5, 59)
    started = threading.Event()

    def convert(command, source, output, cancel_event, **kwargs):
        started.set()
        assert cancel_event.wait(5), "adapter was never cancelled"
        raise AdapterStillRunning([392])

    worker = RecipeWorker(
        coordinator, [recipe], converter=convert, heartbeat_interval=3600,
        schedule=WorkerSchedule.from_specs(["22:00-06:00"], abort_running=True, now_fn=clock),
        window_poll_seconds=0.01,
    )
    threading.Thread(target=lambda: (started.wait(5), setattr(clock, "value", datetime(2026, 12, 2, 6, 1)))).start()
    # The job must neither go back to the queue nor count as failed, and the
    # worker must not claim job b beside the surviving adapter.
    assert worker.run() == 1
    assert coordinator.released == []
    assert coordinator.failed == []
    assert [job["hash"] for job in coordinator.jobs] == ["b"]
    assert worker.orphaned_adapter.pids == (392,)


def test_window_close_without_abort_lets_job_finish():
    recipe = _recipe("pdf-v1", "application/pdf")
    coordinator = FakeCoordinator([_job("a", recipe, "application/pdf")])
    clock = Clock(6, 1)

    def convert(command, source, output, cancel_event, **kwargs):
        assert not cancel_event.wait(0.1)
        Path(output).write_bytes(b"mdaf")
        return ConverterRunResult(Path(output), "identity", 0.1, ())

    worker = RecipeWorker(
        coordinator, [recipe], converter=convert, heartbeat_interval=3600,
        schedule=WorkerSchedule.from_specs(["22:00-06:00"], now_fn=clock),
        window_poll_seconds=0.01,
    )
    worker.register()
    assert worker.process_once().success
    assert [key for key, _ in coordinator.completed] == ["a"]

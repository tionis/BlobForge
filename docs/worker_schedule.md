# Worker Run Windows

> **Historical (2026-12-02):** this describes the removed legacy `blobforge
> worker`. Marker now runs only in its pinned adapter environment
> (`evaluators/marker1`) through `recipe-worker --provider marker`; run windows
> are documented in [Linux worker setup](linux_worker_setup.md).

## Goal

Allow a worker to limit CPU-intensive conversion work to local-time windows, for example overnight.

## CLI Options

```bash
blobforge worker --run-window 22:00-06:00
blobforge worker --run-window 22:00-06:00 --abort-outside-window
blobforge worker --isolate-conversion
blobforge worker --run-window 22:00-23:59 --run-window 00:00-06:00
blobforge worker --run-window 06:00-08:00,22:00-23:30
```

`--run-window` uses the machine's local time and accepts `HH:MM-HH:MM`.
The option can be repeated, and each value can contain comma-separated windows.
Windows may cross midnight.

## Behavior

- Outside the run window, the worker stays idle and does not acquire new jobs.
- When outside all windows, the worker sleeps until the next configured window opens rather than polling periodically.
- The worker publishes one `suspended` state transition with `reason: run_window` and the next eligible timestamp, then pauses periodic heartbeats until it resumes.
- Inside the run window, normal polling and processing behavior applies.
- With no extra flags, an already-running job is allowed to finish even if the window closes.
- With `--abort-outside-window`, active conversion is interrupted when the window closes.
- Scheduled aborts requeue the active job and release the processing lock immediately.
- `--abort-outside-window` automatically runs marker conversion in an isolated child process.
- `--isolate-conversion` can be used without a schedule to keep native marker/PyTorch crashes from killing the worker process.
- Real workers validate Marker imports before registration or job acquisition.
  A missing/broken conversion extra is a host configuration error: startup
  exits with `uv sync --extra convert` guidance. If that runtime disappears
  after startup, an isolated child reports a distinct configuration exit code;
  the parent releases the active lease without consuming a document retry and
  stops instead of continuing through the queue.
- Prompt progress publication rechecks the current hash and lease token after
  its coalescing delay, so a just-released lease cannot receive a stale
  heartbeat.

## Abort Mechanism

Scheduled aborts use subprocess supervision:

1. The worker computes the remaining seconds in the active run window.
2. If the schedule boundary is sooner than `conversion_timeout`, the child process timeout is set to that boundary.
3. When the timeout fires, the worker kills the conversion child and raises a schedule-specific abort instead of a conversion failure.
4. The active job is requeued with `recovered_from: schedule_window_closed`.

Normal conversion timeout still applies. In the default in-process mode it uses `SIGALRM` / `ITIMER_REAL` when supported. In isolated mode the parent process enforces the timeout around the child process.

## Limitations

- The schedule is local to the worker process; it is not stored in remote S3 config.
- Run windows implement the generic worker run-condition contract so future thermal, power, or host-policy conditions can use the same suspend/resume path.
- Isolated conversion reloads marker models per job, so it is more robust but slower than the default in-process model cache.
- Non-conversion work such as final packaging may continue briefly past a window boundary.
- Shutdown signals still interrupt the outside-window sleep and trigger normal graceful shutdown.

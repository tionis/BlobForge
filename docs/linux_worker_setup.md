# Linux Worker Setup

BlobForge publishes a local conversion worker image at
`ghcr.io/tionis/blobforge:latest-worker` (amd64 and arm64, CPU only). It runs
`blobforge recipe-worker --provider marker`, the exact-recipe worker for the
Marker 1.10.2 + `pdf-enrichment/v1` composite recipe, and publishes validated
MDAF artifacts. The coordinator assigns that recipe explicitly; the worker
never claims unassigned jobs.

A Linux worker needs no repository clone, Python environment or object-store
credentials. It needs:

- Podman or Docker.
- A systemd user session for the managed-service installer.
- One worker token (`bfw_…`) created in the BlobForge management console.
- Outbound HTTPS access to the coordinator, the container registry, and the
  Marker model host on the first conversion.

## Managed user service

```bash
curl -fsSLO https://raw.githubusercontent.com/tionis/BlobForge/main/scripts/install-linux-worker.sh
chmod +x install-linux-worker.sh
./install-linux-worker.sh \
  --coordinator-url https://blobforge.example \
  --token bfw_REPLACE_ME
```

The installer:

1. Selects Podman first, then Docker.
2. Pulls `ghcr.io/tionis/blobforge:latest-worker` (override with `--image`; pin a
   SHA tag to avoid following a moving tag).
3. Stores the coordinator URL and token in `~/.config/blobforge/worker.env`
   with mode `0600`.
4. Persists downloaded Marker, Hugging Face and Torch data under
   `~/.cache/blobforge`.
5. Installs and starts `blobforge-worker.service` in the systemd user manager.

The token is bound to this worker. Do not reuse it on a second computer.

### Run windows

```bash
./install-linux-worker.sh \
  --coordinator-url https://blobforge.example \
  --token bfw_REPLACE_ME \
  --run-window 22:00-06:00 \
  --abort-outside-window
```

- `--run-window HH:MM-HH:MM` limits claiming new jobs to a local-time window.
  Windows may cross midnight; `recipe-worker` also accepts several windows,
  repeated or comma-separated. Outside a window the worker idles and reports
  `suspended` (reason `run_window`) in its heartbeat.
- Without `--abort-outside-window`, a job running when the window closes
  finishes. With it, the worker cancels the adapter process group and releases
  the lease (reason `run window closed`), which does not consume a retry.

Every conversion already runs in its own adapter process, so a native Marker
crash fails only that job. The legacy `--isolate-conversion` and `--gpu`
options no longer exist: the Marker adapter's lock pins CPU torch, and the
fleet's only GPU (a Pascal GTX 1070) is unsupported by current CUDA builds.

### Service operations

```bash
systemctl --user status blobforge-worker
journalctl --user -u blobforge-worker -f
systemctl --user restart blobforge-worker
systemctl --user stop blobforge-worker
```

User services stop when the user has no login session. To keep a dedicated
worker account running across logout and reboot:

```bash
sudo loginctl enable-linger "$USER"
```

To upgrade, rerun the installer, or pull the image and restart the service.

## Manual container run

```bash
install -d -m 700 ~/.config/blobforge ~/.cache/blobforge
printf '%s\n' \
  'BLOBFORGE_COORDINATOR_URL=https://blobforge.example' \
  'BLOBFORGE_COORDINATOR_TOKEN=bfw_REPLACE_ME' \
  > ~/.config/blobforge/worker.env
chmod 600 ~/.config/blobforge/worker.env

podman run --rm --name blobforge-worker \
  --env-file ~/.config/blobforge/worker.env \
  -v ~/.cache/blobforge:/var/cache/blobforge \
  ghcr.io/tionis/blobforge:latest-worker \
  recipe-worker --provider marker --run-window 22:00-06:00
```

## From a checkout

The container is the supported distribution boundary. From a repository
checkout, sync the adapter environment once and run the same command:

```bash
uv sync --project evaluators/marker1
uv run blobforge recipe-worker --provider marker \
  --coordinator-url https://blobforge.example --token bfw_REPLACE_ME
```

Enrichment requires Poppler `pdftotext` 25.03.0 exactly (Debian 13's
version); the adapter fails closed on any other version.

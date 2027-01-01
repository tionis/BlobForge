# Google Colab as the Marker host

Status: **Research note for Eric's decision.** The benchmark notebook
(`evaluators/marker1_colab/`) ran on a Colab L4 on 2027-01-01; see "Measured
on a Colab L4". No real book was used.

Date: 2027-01-01

Related: `linux_worker_setup.md`, `marker1_composite_recipe.md`,
`phase0_canonical_recipes.md`, `unlimited_ocr2_colab_canary.md`,
`api_workers_and_quotas.md`, Grimoire task `blobforge-marker-host`

## Summary

- **Colab can run Marker on a GPU, but not today's worker as it stands.** Two
  things block running `recipe-worker --provider marker` unchanged:
  1. The Marker lock pins CPU torch. A GPU run needs a CUDA lock, and by
     BlobForge's recipe rules a new recipe: Surya computes in float16/bfloat16
     on CUDA and float32 on CPU, so the Markdown can differ under the same
     digest.
  2. The composite recipe requires Debian 13's Poppler `pdftotext` 25.03.0.
     Colab runs Ubuntu 24.04 (Poppler 24.02), has no container runtime, and
     conda-forge has no 25.03.0 build.
- **Colab is cheap:** about $0.02–0.03 per 200-page book on an L4, or roughly
  $10–20 of compute units for the whole backlog. These are estimates from published
  benchmarks; the notebook replaces them with measurements.
- **It is a poor fit for an unattended worker.** Sessions end after 12–24
  hours, time out when idle, and need a browser to start them. Consumer Colab
  has no data processing agreement.
- **RunPod and Modal run the worker as a container.** They take a CUDA build
  of the worker image unchanged, Debian 13 Poppler included, for roughly
  $25–65 for the backlog. Colab Enterprise gives Google Cloud data terms at a
  similar price.
- **Recommendation:** first run the benchmark notebook once on an L4 to
  measure the GPU speed-up (about 1 compute unit). If the speed-up holds and
  Eric allows the books off his machines, build a CUDA worker image with its
  own recipe. Run it on RunPod (Secure Cloud) or Colab Enterprise in an EU
  region, not in a consumer Colab notebook. If the books must stay home, keep
  the CPU worker and find it a CPU host. Eric's decisions are listed at the
  end.

## Measured on a Colab L4 (2027-01-01)

Eric ran the notebook on an L4 (12 vCPUs, 53 GB RAM). The input was the
31-page synthetic PDF, so real rulebooks may be slower. Archive:
`marker-colab-L4-20270101T171935Z.zip`.

| | GPU (L4) | CPU (same VM) |
| --- | --- | --- |
| Pages converted | 31, twice | first 6, once |
| Seconds per page | 0.73 cold, **0.69** warm | 12.8 |
| Model load | 31.7 s including the download | 2.0 s |
| Peak memory | 5.4 GiB VRAM, 3.6 GiB RSS | 9.2 GiB RSS |

- **Speed-up: about 19x for Marker.** The page sets differ (31 against 6). With
  the alignment's 0.6 s per page added to both, about 10x end to end.
- **Repeatability:** the two GPU runs gave byte-identical Markdown.
- **GPU against CPU:** on the first 6 pages all body text is identical. The
  only differences are heading levels, on 4 pages. Marker assigns levels by
  clustering heading heights over the whole converted page range
  (`SectionHeaderProcessor`), and the ranges differed, so this is probably the
  6-page limit and not the numerics. A same-range run would settle it.
- **Poppler route 1 works:** udocker ran Debian 13's `pdftotext` 25.03.0 and
  processed the 31 pages in 0.26 s.
- **OCR was not measured, and two pages lost their text.** The raster pages (15
  and 29) came out empty: no text, no image, no error. Text detection ran on
  0 pages, so Marker accepted both as having a good text layer. Their only text
  layer is the digital footer. The cause is `LineBuilder`'s coverage
  check: traced since, it counts the footer blocks as covered text (see "The
  `-v3` recipes" in `phase0_canonical_recipes.md`, which fix it). Scanned pages with a digital header or footer
  therefore vanish silently from the `-v1` and `-v2` recipes.
- The archive lacks `blobforge-commit.txt`, so the commit is not recorded in
  it. Package versions, device and the input's SHA-256 are as expected.

At 0.69 + 0.6 s per page, a 200-page book takes about 4.5 minutes. The
backlog (431 books, 200 pages each assumed) takes about 31 L4-hours:

| Host | Backlog |
| --- | --- |
| Colab L4 (1.71 CU/h) | about 53 CU, $5 |
| RunPod L4 Secure ($0.69/h) | about $21 |
| Colab Enterprise L4 ($0.9-1.0/h) | about $28-31 |
| Modal L4 ($1.05/h) | about $32 |

Session setup, idle time and slower real pages come on top. The estimates in
section 2 predate this run.

## 1. Running on Colab

### What the worker needs

`recipe-worker --provider marker` (see `linux_worker_setup.md`) runs the
composite recipe `marker-1.10.2-enriched-v1`:

| Requirement | Today | On Colab |
| --- | --- | --- |
| Python | 3.12–3.13 (`evaluators/marker1`) | Python 3.13 on Ubuntu 24.04.5 (seen on an L4 runtime, 2027-01-01); uv supplies the 3.12 that `evaluators/marker1_colab` needs |
| Marker stack | `evaluators/marker1/uv.lock`: marker-pdf 1.10.2, Surya 0.17.1, transformers 4.57.6, **torch 2.10.0+cpu** | The CPU lock installs and runs, but on the CPU only. A GPU needs a CUDA lock |
| Models | Surya 0.17.1 dated checkpoints (`text_recognition/2025_09_23` and others), about 3 GB, downloaded on first use | Downloadable; re-downloaded every session unless cached on Drive |
| Poppler | `pdftotext` **25.03.0 exactly** (Debian 13); fails closed otherwise | apt has 24.02; conda-forge has 25.02.0 and 25.07.0 but no 25.03.0 |
| Coordinator | HTTPS to the coordinator with one `bfw_` worker token | Outbound HTTPS works |
| Process control | Adapter in its own process group, killed at run-window close | Should work: the notebook runs as root in its VM **[guess]** |

Both blockers are recipe-identity questions, not engineering impossibilities.

**The GPU is a different recipe.** Reading Surya 0.17.1's source
(`surya/settings.py`, `surya/foundation/loader.py`):

- Detection, table recognition and OCR-error models load in `MODEL_DTYPE`,
  which is **float16 on CUDA** and float32 on CPU.
- The foundation model (recognition and layout) loads in **bfloat16** when the
  GPU has native bf16 (sm80+: L4, A100), and in **float16** otherwise (T4).
- Batch sizes also follow the device (for example detection: 2 on CPU, 32 on
  CUDA).

So CPU, T4, and L4/A100 are three numerically different runs of the same
recipe digest. This corrects the 2027-01-01 finding, which said "bfloat16 on
CUDA": it is a mix of float16 and bfloat16, and a T4 differs from an L4. A GPU
host therefore needs its own recipe (device class and dtype in the identity,
as `phase0_canonical_recipes.md` proposes for `-v2`), pinned to one GPU class.
The coordinator would have to assign the backlog to it explicitly. The
benchmark measures how far the Markdown actually moves (GPU against CPU, page
by page).

**Poppler 25.03.0 on Colab** has three routes; route 1 is tested and works:

1. Run `pdftotext` from a Debian 13 userland through `udocker` (unprivileged,
   no daemon). The notebook's optional last cell tries exactly this. It keeps
   the exact Debian build, which is what the fail-closed check is really
   guarding.
2. Build Poppler 25.03.0 from source in the VM. The version check would pass,
   but the build (FreeType, fontconfig, compiler) differs from Debian's, so
   "same version" would no longer mean "same output". Not recommended.
3. Split the composite: the GPU runs only the Marker extraction, and the
   alignment runs later on a CPU host. This changes the recipe design, because
   `pdf-enrichment/v1` evidence is part of the composite's retained native
   members. It is the most work.

### Session limits

From Colab's FAQ and terms (2027-01-01):

- Free tier: at most 12 hours per session, "depending on availability", and
  runtimes "time out if you are idle". The free tier also forbids "running
  distributed computing workers" and "bypassing the notebook UI".
- Pro+: "continuous code execution for up to 24 hours" and background
  execution (the notebook keeps running with the browser closed).
- Colab Enterprise: "fully relax any runtime limits and idle timeouts".
- GPU types "vary over time". A session may get a different GPU class than
  requested, or none, so the notebook must assert the class before it claims
  work.
- The terms forbid giving third parties access to Colab. Nothing says a paid
  user may not run a queue worker in their own session, but Colab states
  that it "prioritizes interactive compute". A worker that runs for hours
  stretches that, which is a reason to prefer Colab Enterprise or a GPU cloud
  for regular work.

A killed session costs only the job in progress. An expired lease returns the
job to `todo` without consuming a retry (`database.recover_expired`). The
worker's `--run-window HH:MM-HH:MM --abort-outside-window` can end a session
cleanly before Colab's limit: set the window to close about an hour before the
session does, and the adapter is stopped and the lease released.

### Ways to feed it jobs

| Option | How | Fit |
| --- | --- | --- |
| **A. Notebook worker** | A notebook clones BlobForge at a pinned commit, syncs a CUDA Marker lock, installs Poppler (route 1), reads the token from Colab Secrets and runs `blobforge recipe-worker --provider marker-cuda --run-window …` in the foreground until the window closes | Works once the CUDA recipe exists. Eric starts each session by hand; a 24-hour session needs Pro+ |
| **B. Bare runtime with a script** | The same as a single `%%bash` cell, or over Colab's terminal | No real difference from A. SSH or tunnel tricks are against the free-tier rules and unnecessary |
| **C. Colab Enterprise or Vertex AI** | A Colab Enterprise runtime template (GPU machine, EU region, idle shutdown), scheduled notebook executions, or a Vertex AI custom job running the CUDA worker image | Under the Google Cloud terms; no 24-hour cap; a custom job runs the container unchanged, Poppler included. Needs a GCP project with billing and GPU quota |

No option needs Google Drive: the worker downloads the source over a signed
coordinator URL straight into the VM and uploads the MDAF the same way. Drive
is useful only as a model cache, to skip the 3 GB download each session.

## 2. Cost and speed

### Known speeds

Measured in BlobForge (CPU, Marker 1.10.2):

| Host | Book | Time | Seconds per page |
| --- | --- | --- | --- |
| Enterprise (16 threads, 32 GiB) | Storypath, 8 pages | 100.8 s including model load | about 12 |
| Enterprise, concurrent with Docling | London Falling, 98 pages | 3,260 s | 33 |
| i7-8650U workstation | `lorem.pdf`, 2 pages | 175.6 s including model load | (startup dominates) |

The `pdf-enrichment/v1` alignment adds about **0.5–0.7 CPU seconds per page**
(70 pages in 45.9 s, 256 pages in 138.5 s). A GPU does not speed that part
up.

Published GPU figures for Marker 1.x (Marker 1.10.2 README): an average of
**0.18 s per page on an H100**, about 3.2 GB of VRAM per process (5 GB peak),
and "122 pages per second" projected with 22 processes on one H100. Those are
Datalab's numbers on their own benchmark documents, not illustrated
rulebooks. The current Marker README's numbers are for Marker 2 and do not
apply.

### Estimates per GPU (before the L4 run)

Scaling the H100 figure by memory bandwidth and bf16 throughput, and adding
Marker's CPU-bound stages (text-layer extraction, page rendering, assembly)
plus the alignment. **[guess]** throughout:

| Host | Marker s/page | + alignment | Total s/page | 200-page book |
| --- | --- | --- | --- | --- |
| CPU (Enterprise) | 12–33 | 0.6 | 13–34 | 45–110 min |
| T4 (16 GB, float16 only) | 2–5 | 0.6 | 3–6 | 10–20 min |
| L4 (24 GB, bf16) | 1–2 | 0.6 | 2–3 | 7–10 min |
| A100 40 GB | 0.4–0.8 | 0.6 | 1–1.5 | 3–5 min |

The alignment and the CPU-bound stages set a floor, so an A100's extra speed
buys little. Colab's T4 runtime also has only 2 vCPUs (more with High-RAM),
which may make the CPU stages dominate. **[verify]** the vCPU counts of each
Colab runtime type; the notebook's `host.txt` records them.

### What a book costs

Colab sells compute units (CU) at $0.10: pay-as-you-go $9.99 per 100 CU,
Pro $9.99/month with 100 CU, Pro+ $49.99/month with 500 CU. Units expire
after 90 days. So all three cost the same per unit. Pro+ adds 24-hour
sessions and background execution. Burn rates measured by a third party in
March 2026 (they change without notice): T4 1.19 CU/h, L4 1.71 CU/h, A100
40 GB 5.40 CU/h, A100 80 GB 7.52 CU/h.

"Backlog" below means the 431 raw legacy jobs assigned to the Marker
composite. Their page count is not in this checkout, so the table assumes
about 200 pages per book (**[guess]**; the priority corpus averages 220).
Eric can read the real total from the coordinator.

| Host | Price per hour | 200-page book | Backlog (431 books) | Notes |
| --- | --- | --- | --- | --- |
| Colab T4 | $0.12 | ≈ $0.02–0.04 | ≈ $10–17 | float16-only GPU: yet another recipe |
| **Colab L4** | **$0.17** | **≈ $0.02–0.03** | **≈ $8–12** | best price for the speed; bf16 |
| Colab A100 40 GB | $0.54 | ≈ $0.03–0.05 | ≈ $13–20 | CPU-bound floor wastes the GPU |
| Colab Enterprise L4 (us-central1) | $0.67 GPU + $0.11 fee + VM CPU/RAM ≈ $0.9–1.0 | ≈ $0.10–0.16 | ≈ $45–70 | Google Cloud terms, EU regions, no session cap |
| RunPod L4 | $0.44 Community / $0.69 Secure | ≈ $0.05–0.12 | ≈ $20–50 | runs the container image as is |
| Modal L4 | $0.74 GPU + about $0.3 CPU/RAM ≈ $1.05 | ≈ $0.12–0.18 | ≈ $50–75 | per-second billing; $30/month free credit covers about 28 L4-hours |
| Enterprise CPU | electricity only | 45–110 min | 30–65 twelve-hour nights | no longer available (Eric, 2027-01-01) |

Add per-session overhead: about 10 minutes for install and model download,
unless the environment and models are cached (a Drive cache on Colab, a
network volume on RunPod, an image layer on Modal).

In every case the money is small: the whole backlog costs less than one
month of Colab Pro+. The real differences are data terms, how unattended the
host can run, and recipe identity.

## 3. Data

What Google's terms say (read 2027-01-01):

- **Consumer Colab** (free, Pro, Pro+, pay-as-you-go) is governed by the Google
  Terms of Service, the Colab Additional Terms (v6) and the Google Privacy
  Policy. The Colab terms say nothing about using notebook or runtime
  content for training. The FAQ says code runs "in a virtual machine private
  to your account", which is deleted when idle or at its maximum lifetime.
- The FAQ's data-collection clause covers Colab's **AI features** (Gemini in
  Colab): Google "collects prompts, related code, generated output … uses this
  data to … develop … machine learning technologies", human reviewers "may
  read, annotate, and process" it, and keeps it "for up to 18 months". If a
  cell prints Marker output and Eric then uses an AI feature on it, book text
  would be covered by this clause.
- Consumer Colab has **no data processing agreement**. Google's general
  Privacy Policy applies, and Eric has no contractual control over where the
  VM runs or what is logged.
- **Colab Enterprise and Vertex AI** run under the Google Cloud Terms and the
  Cloud Data Processing Addendum. Google processes customer data only to
  provide the service, does not use it to train models without permission,
  and lets the customer pick the region (for example `europe-west3`,
  Frankfurt).
- **RunPod:** Community Cloud machines belong to third-party hosts; Secure
  Cloud runs in vetted data centres. **Modal:** SOC 2, US regions by default.
  Neither was reviewed in detail for this note.

For the books: the backlog is Eric's purchased, copyrighted rulebook PDFs,
mostly born-digital (the pipeline's scope; scan-heavy books are out of
scope). Any rented GPU receives the whole PDF and produces its full text. This
is the same kind of decision BlobForge already made for Mistral and Datalab:
hosted processing there is limited to sources "cleared for hosted processing",
and hosted workers require `--confirm-api-rights`. A Colab or GPU-cloud worker
would need the same gate. Nothing in BlobForge records today which of the 431
books are cleared.

## 4. Fit with BlobForge

- **Credentials:** one coordinator URL and one `bfw_` worker token. Nothing
  else. S3 and R2 credentials are gone since 2026-12-02: the coordinator hands
  out a signed source URL with the lease and a lease-bound upload URL for the
  MDAF. The token can claim only jobs assigned to its advertised recipe,
  because Marker workers register with `claim_unassigned=false`.
- **A dedicated token per host:** create `colab-marker` (or `runpod-marker`)
  in the management console. It is shown once, stored hashed, revocable, and
  bound to one worker ID. Revoke it when the host is dropped, and never reuse
  Enterprise's.
- **Keeping the token out of the notebook:**
  - Store it in Colab's Secrets panel (the key icon) and read it with
    `google.colab.userdata.get('BLOBFORGE_WORKER_TOKEN')`. Secrets are not
    saved in the `.ipynb` or shared with it; each notebook needs explicit
    access.
  - Pass it to the worker subprocess as `BLOBFORGE_COORDINATOR_TOKEN` in its
    environment, never as a command-line argument (visible in `ps`), and
    never print it.
  - Keep book text out of cell output too: the worker logs job IDs and timing
    only. Turn off "save cell output" for the worker notebook if it is kept in
    Drive.
  - Any code in the session can read the secret, so run only the pinned
    BlobForge commit in that runtime.
  - On RunPod and Modal, use their secret stores (environment variables
    injected at start), the same as the Quadlet's `EnvironmentFile` today.
- **Code changes a GPU host needs** (none is done yet):
  1. A CUDA Marker lock (`evaluators/marker1_colab/uv.lock` is a starting
     point; it matches the production lock in every shared package).
  2. A GPU recipe: `marker-1.10.2-cuda-…` with device class and dtypes in its
     identity, pinned to one GPU class (sm80+ for bf16), plus the adapter
     rejecting any other device. Ideally on the `-v2` identity work in
     `phase0_canonical_recipes.md` (checksummed checkpoints).
  3. Either a CUDA worker image (Debian 13 base, so Poppler 25.03.0 stays
     exact) for RunPod, Modal or Vertex AI, or the udocker Poppler route for a
     notebook.
  4. A worker provider option such as `--provider marker-cuda` that advertises
     the GPU recipe. Then an administrator reassigns the backlog from the CPU
     recipe to it.
  5. A hosted-processing gate for the Marker worker, like
     `--confirm-api-rights`, if Eric clears only some books.

## The benchmark notebook

`evaluators/marker1_colab/colab_marker_benchmark.ipynb`:

1. Records the host: GPU, driver, vCPUs, RAM, OS, and apt's Poppler version.
2. Clones BlobForge at a pinned commit and runs `uv sync --frozen` on the
   CUDA lock.
3. Generates the deterministic 31-page synthetic rulebook (two columns,
   tables, lists, illustrations, 2 raster-only pages) and checks its SHA-256.
4. Converts it on the GPU twice (cold and warm): seconds per page, peak VRAM.
5. Converts the first 6 pages on the VM's CPU and compares the Markdown with
   the GPU's page by page.
6. Optionally installs Debian 13 Poppler through udocker and times
   `pdftotext -bbox-layout`.
7. Downloads a results archive.

Steps for Eric:

1. Open the notebook from GitHub in Colab (File → Open notebook → GitHub,
   `tionis/BlobForge`, path `evaluators/marker1_colab/`).
2. Runtime → Change runtime type → L4. Runtime → Run all. About 20–30 minutes
   and under 1 CU.
3. Optionally repeat on a T4 (and an A100) to see the GPU-class spread.
4. Save the downloaded archive under
   `.blobforge-migration/evaluations/marker-colab/`, or hand it to an agent,
   then disconnect the runtime.

It uses no token, no real book and no Drive.

## The worker notebook

`evaluators/marker1_colab/colab_marker_worker.ipynb` runs
`blobforge recipe-worker --provider marker-cuda --exit-when-empty` on a Colab
L4 at a pinned commit.

- **Poppler:** a `pdftotext` wrapper runs Debian 13's 25.03.0 through udocker.
  Its `-bbox-layout` output is byte-identical to the native Debian build's on
  the synthetic PDF.
- **Network:** the worker uses `https://blobforge-worker.tionis.dev`, a public
  name that Gandalf serves with only the 13 routes a worker needs; everything
  else there is 404. Each needs the worker token or a signed link, except the
  health check. It is temporary: `blobforge_public_worker_enabled` in Gandalf
  turns it off once the backlog is done. Caddy cuts an upload that sends
  nothing for 60 s and limits bodies to 500 MB.
- **NetBird (fallback):** a setup key makes the notebook join NetBird in
  netstack mode, as Colab has no TUN device, with `netbird_forward.py` bridging
  its SOCKS5 proxy. It proved too slow: 103 KB/s in total directly over UDP to
  the routing peers, however many streams, with a 20 MB upload cut short, and
  650-990 KB/s with `NB_FORCE_RELAY=true`. The same VM reached Cloudflare at
  39 MB/s.
- **Preflight:** `preflight.py` converts the synthetic PDF with the real recipe
  and fails on lost text, before any job is claimed.
- **Uploads:** the worker waits up to 10 minutes, retries three times,
  and with `--background-uploads` converts the next book while up to three
  finished ones upload, each with its own lease.
- **Stopping:** interrupting the last cell sends SIGTERM, so the worker returns
  the current job. Jobs do not resume: an interrupted book starts over, which
  costs minutes on a GPU, not the hours it cost on a CPU.
- **Cost:** the worker exits when the queue is empty, and after three
  consecutive failures, and the notebook then releases the runtime only after a
  clean finish.

## Recommendation

1. **Run the benchmark once on an L4** (under 1 CU). It answers the two
   unknowns that matter: the real GPU speed-up for this pipeline (is it 5× or
   15×?), and whether Debian's Poppler runs under udocker.
2. **Decide whether the books may leave Eric's machines.** If not, Colab and
   every GPU cloud are out. The next step is then a CPU host: another home
   machine, or a cheap dedicated CPU server in a data centre, which has the
   same data question.
3. If they may, and the speed-up is worth it: **build a CUDA worker image and
   a GPU recipe for sm80+ (L4)**. Run it where the image runs unchanged and
   data terms exist: **RunPod Secure Cloud** (simplest, about $35–50 for the
   backlog) or **Colab Enterprise or a Vertex AI custom job in an EU region**
   (Google Cloud data terms, about $45–70). A consumer Colab notebook worker
   (about $10–20 of compute units, Pro+ for 24-hour sessions) is the cheapest, but needs hand-started sessions, the
   udocker Poppler workaround and consumer terms. Use it only if Eric accepts
   those for a one-off backlog run.
4. Whatever the host, the GPU output is a new recipe. The 431 jobs move to it
   by an explicit reassignment. Artifacts made on the CPU recipe stay as they
   are.

## Decisions for Eric

Eric chose consumer Colab for the backlog on 2027-01-01 (2). The worker
notebook is described below.

Answered on 2027-01-01: the books may go to any hosted provider but are never
published (1); CUDA on sm80+ is the canonical device (3, see
`phase0_canonical_recipes.md`); the notebook ran on an L4 (4).

1. **May the rulebooks leave your machines at all** (to Google, RunPod or
   Modal)? All of them, only some (then which; BlobForge would need a
   per-book "cleared for hosted processing" mark), or none?
2. If yes: **consumer Colab (Pro+ or pay-as-you-go), or a provider with data
   terms** (Colab Enterprise or Vertex AI in the EU, RunPod Secure Cloud)?
3. **Is a GPU recipe acceptable as the canonical Marker output** for the
   backlog, given it is numerically different from the CPU recipe? It would
   be pinned to one GPU class (L4/A100, bf16), never a T4.
4. **Run the benchmark notebook** on an L4 with your Google account (under 1
   CU), and share the archive?
5. If no rented host: which CPU machine should take the Marker worker?

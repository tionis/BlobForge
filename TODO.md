# TODO List

- [x] Evaluate Google Colab as the Marker host (`docs/marker_host_colab.md`);
  benchmark kit and notebook in `evaluators/marker1_colab/`.
- [x] Run `evaluators/marker1_colab/colab_marker_benchmark.ipynb` on a Colab L4
  (needs Eric's Google account) and record the measured seconds per page,
  the GPU/CPU Markdown comparison and the udocker Poppler probe.
- [x] Trace why Marker 1.10.2 returns nothing for a raster page with a digital
  footer (synthetic pages 15 and 29): fixed in `-v3`, and every Marker recipe now
  reports `lost-text` pages with the artifact.
- [ ] Run the Marker backlog from Colab (`colab_marker_worker.ipynb`): deploy the
  coordinator with the `-v3` recipe, give Colab access to it, test 2-3 real
  books, then move the 428 queued jobs to the recipe.
- [ ] Superseded by the Colab worker unless it disappoints: build the GPU host (CUDA
  worker image, a GPU recipe pinned to one GPU class, `--provider marker-cuda`,
  backlog reassignment) or pick a CPU host.

- [x] Stop the Marker adapter reliably at run-window close (killpg EPERM
  fallback, SIGKILL escalation, keep the lease if it survives).
- [x] Find why `killpg` returns EPERM inside the Marker worker container:
  AppArmor on the host, not BlobForge (AGENTS.md Findings, 2026-12-20). The
  fix belongs to the host's container AppArmor setup (Gandalf).

- [x] Patch the December 2026 Dependabot alerts in every shipped lock
  (coordinator, Marker, Mistral, Datalab); `lorem.pdf` reproduces its MDAF.
- [x] Deploy the patched images (coordinator, `:worker`, hosted worker), then
  dismiss Marker alerts 64, 65, 66, 67, 239, 272 (Transformers) and 68 (Torch)
  as `not_used` per `docs/dependency_security.md`.
- [ ] Patch the evaluation-only locks (docling, marker2, unlimited_ocr2) when
  they are next used; they hold most of the remaining alerts.

- [ ] Decide how recipes publish PDF page labels (MDAF `page_labels`): a new
  extraction major that reads them during conversion, or retained native
  evidence so post-processing can add them without re-reading the PDF
  (`docs/recipe_lifecycle.md`). The reader and builder support exist.

- [x] Reconcile visually wrapped contents/body titles using aligned native
  geometry, split oversized front matter at corroborated landmarks, and recover
  structurally explicit alphabetical back matter without title-specific rules.

- [x] Recover confirmed contents regions around independently located gaps;
  reconcile wrapped labels and page-confirmed Unicode/conjunction aliases;
  reject lost italic styling and test synthetic, publication-neutral manuals.

- [x] Extend compatible contents recovery across capitalization, explicit
  headings, column indentation, mixed styles and corroborated chapter aliases;
  exercise synthetic manuals and the expanded offline reference corpus.
- [ ] Improve chapter-only contents and corrupted/interleaved topic evidence
  without promoting captions or overriding established semantic ownership.
  Large retained sections remain review items, not automatic readiness passes.

- [x] Recover detailed styled contents tiers in a compatible immutable recipe;
  test Storypath semantic topic ownership and the broader retained corpus.

## Canonical Conversion Roadmap

- [x] Release conflict-aware wiki-v6/recipe 1.5.0, preserving frozen profiles,
  extraction identity, native bytes and all existing quota/purchase safeguards.

- [x] Distinguish recipe versions throughout console selection and explain
  overage shortfalls; replace unused exact-recipe allowances without stacking.

- [x] Refresh FX automatically with durable last-known/bootstrap fallback,
  auditable conservative estimates, admin warnings and no FX-related job gate.

- [x] Persist console navigation, job filters and open details across reloads;
  refresh active views without overlapping polls or disturbing edits, and
  distinguish previous failed attempts from current job failures.

- [x] Add filename-based and bulk CLI downloads with MDAF filtering, JSON/dry-run
  manifests, collision checks and atomic no-clobber file publication.

- [x] Show lifecycle recipe versions in job artifacts, normalize filename search,
  reject stale UI search responses and give downloads portable source filenames.

- [x] Automatically follow compatible lifecycle recipe releases for retained
  artifacts and pending assigned sources, preserving major/extraction, account,
  active-purchase, retry, and quota-backoff boundaries; audit and test transitions.
- [x] Deploy automatic release following and verify the 16 reviewed pending
  Mistral v3 assignments move to v5 without new purchases or lost backoff.
- [x] Repair isolated hosted-adapter imports, verify real-PDF preflight without
  provider access, and requeue the 19 matching failures without resetting history.

- [x] Preserve coordinator source display names in recipe-worker MDAFs instead
  of publishing the temporary `source.pdf` filename; cover worker propagation,
  local fallback, portable names, and packaged metadata with regression tests.
- [x] Add a separately versioned, evidence-backed book hierarchy reprocessor:
  align TOC entries to unique body headings, retain ambiguous cases, and review
  whole-book Vulcan output before promoting its exact recipe.
- [x] Add normalized cross-reference targets only where printed-page labels
  and final Markdown spans are independently supported by retained evidence.
- [x] Evaluate the expanded nine-book corpus and implement the separately
  versioned TOC-led wiki-v5 recipe with recorded uncertainty and synthetic tests.
- [x] Following operator review, make wiki-v5 the Mistral worker default and
  publish routing policy revision 3 without changing rights or cost gates.
- [x] Deploy wiki-v5 and reprocess 35 compatible historical artifacts from
  retained OCR, preserving originals and provider accounting.

- [x] Move hosted-worker temporary conversion trees from the 128 MiB tmpfs to
  the private persistent provider volume, deploy the Quadlet change, and replay
  the failed Cortex Prime job from its committed Mistral checkpoint at zero
  provider cost.

- [x] Push revisions `582575b..58e23ca`, wait for the server/hosted container
  jobs, and
  deploy the resulting immutable coordinator/worker image pins to Citadel with
  a queue-preserving rollout and production canaries.

The ordered roadmap for legacy enrichment, recipe evaluation, and worker
deployment is documented in `docs/conversion_program_roadmap.md`. Detailed
source-alignment decisions and acceptance gates are in
`docs/pdf_enrichment_pipeline.md`. This section is the canonical short status
view; detailed research tasks remain in the sections below.

### Phase 0: Freeze contracts and evaluation inputs

- [ ] Review and approve the staged program in
  `docs/conversion_program_roadmap.md`.
- [x] Review and approve the enrichment evidence, confidence, and publication
  rules in `docs/pdf_enrichment_pipeline.md`.
- [x] Define a versioned intermediate document/evidence model shared by legacy
  alignment and new converter adapters.
- [x] Define canonical recipes for enrichment-only and composite conversion,
  including exact model/tool identities and output-affecting settings.
  Approved by Eric 2027-01-01 (`docs/phase0_canonical_recipes.md`):
  `pdf-enrichment-v1` unchanged, and the composite becomes
  `marker-1.10.2-enriched-v2` (CUDA sm80+, bfloat16), with CPU/float32 under
  its own recipe ID (`marker-1.10.2-cpu-enriched-v2`). The `-v2` recipes are
  packaged and approved by Eric 2027-01-01, with the two [guess] choices
  (batch sizes and the CUDA attention implementation stay unpinned):
  - [x] Record checksummed Surya checkpoint and font digests (one model
    download, no conversion): `evaluators/marker1/checkpoints.json`.
  - [x] Pass every output-affecting Marker/Surya setting explicitly and fail
    closed on a device or checkpoint mismatch.
  - [x] Name the adapter's uv lock digest in the recipe.
  - [x] Pin `python:3.12-slim` and the `uv` image by digest in the worker
    image (and the hosted-worker and server images, which share the bases).
- [ ] Select and label the hard-page adjudication set from the frozen
  43-rulebook corpus and retain a hidden holdout.
  Method approved by Eric 2027-01-01: `docs/phase0_adjudication_set.md`.
  - [x] ~~API-rights classes~~: dropped by Eric 2027-01-01. The data may go to
    any hosted provider, and is never published publicly.
  - [ ] Build `blobforge adjudication select` and draw the set.
  - [ ] Tier A labels for every selected page.
- [x] Freeze the scoring rubric before examining candidate outputs.
  Approved by Eric 2027-01-01: `docs/phase0_scoring_rubric.md`, rubric
  version 1, file digest
  `blake3:bd184aa4483a0727d1b0661eec750a6e5bbe59587989f636265bb9a45059a72b`.
  - [x] Show the per-level anchors in the review bundle guide.
- [x] Implement deterministic blinded page-review bundles with a source-PDF
  view, ten stable v2 scoring dimensions, local notes/scores, JSON export, and a
  separate private unblinding key.

### Phase 1: Legacy PDF enrichment

- [x] Implement modular PDF evidence extraction for pages, dimensions, native
  text blocks, reading order, geometry, and stable block identifiers.
- [x] Implement loss-aware Markdown segmentation and monotonic
  Markdown-to-PDF alignment, seeded by trustworthy legacy anchors and TOC
  evidence.
- [x] Emit final UTF-8 spans, page/region selectors, methods, confidence,
  outline data, and explicit unmapped/ambiguous diagnostics.
- [x] Add validation and coverage reports for invalid spans, non-monotonic
  mappings, conflicting evidence, and unsupported precision.
- [x] Produce new derived MDAFs without overwriting the 1,377 conservative
  legacy MDAFs or inventing unavailable Marker/model versions.
- [x] Run the automated first 10-document/153-page rulebook canary with
  resumability, coverage reports, and BlobForge/Vulcan validation.
- [x] Inspect 35 mappings across every canary document, confidence extremes,
  page regressions, and reused rectangles; reject the first recipe and record
  the evidence in `docs/pdf_enrichment_canary_review.md`.
- [x] Bound alignment by both preceding and following trusted anchors and
  reject unexplained page regressions.
- [x] Retain word/line geometry, separate page from region confidence, publish
  page-only fallbacks, and reject unjustified source-geometry reuse.
- [x] Add regression fixtures for future-anchor jumps, repeated labels,
  split Markdown over coarse PDF blocks, and page-only publication.
- [x] Repeat the corrected ten-document canary, verify deterministic identities,
  and manually review precision extremes and all known first-recipe failures.
- [x] Expand the corrected canary by five difficult whole books; verify columns,
  tables, rotated layouts, sidebars, forms, unusual fonts, German text, and
  image-heavy pages across 1,957 total pages.
- [x] Declare legacy enrichment and current local compatibility recipes as
  born-digital PDF recipes focused on illustrated PnP rulebooks; scan-heavy OCR
  support is a separate future recipe and does not block their acceptance.
- [x] Add per-document duration and peak-memory recording, then define
  size-aware concurrency for the complete CPU backfill.
- [x] Freeze `pdf-enrichment/v1` only after the canary acceptance gates pass.
- [x] Run and audit the resumable 1,377-artifact enrichment backfill, retaining
  source, base-artifact, recipe, and derived-artifact identities.
- [x] Add an admin import-only artifact path and `migrate publish-enrichment`
  so offline enrichment derivatives can be published beside their retained
  legacy parents.
- [x] Deploy the import-capable coordinator, publish a five-source canary,
  then all 1,377 enrichment derivatives, selecting them for finished
  legacy-recipe jobs; verify counts and a hydrated download.
- [x] Move synchronous MDAF validation in the coordinator's upload handlers
  (`complete`, admin import) off the event loop; large imports exceeded the
  client's 30-second timeout and can stall concurrent requests.
- [x] After verified publication, archive or remove the local
  `.blobforge-migration/generated` enrichment tree.

### Phase 2: Conversion recipes

- [x] Prepare a revision-pinned Unlimited-OCR-2 Colab GPU canary
  (`evaluators/unlimited_ocr2/`). It covers page-local and bounded multi-page
  recipes, retained raw grounding, raster transforms, observed page-guard
  interventions, automatic halving and resumable Drive caching.
- [x] Run the Colab canary on an A100: all 50 page generations completed and
  are retained under
  `.blobforge-migration/evaluations/unlimited-ocr2-colab-canary/`.
- [x] Score the retained page against v1, Mistral and the other extractors
  (v2 equals v1; Mistral leads). Compare London tables and both modes. See
  `docs/unlimited_ocr2_colab_canary.md`.
- [x] Add a local packager from cached Unlimited-OCR-2 output to
  ConversionBundle/MDAF (`evaluators/unlimited_ocr2/package.py`). All four
  canary MDAFs pass BlobForge and Vulcan validation and repackage to identical
  bytes.
- [x] Generate blinded campaigns `reviews/storypath-uocr2-v1` and
  `reviews/london-falling-tables-uocr2-v1` against Mistral wiki-v10 (offline
  reprocessed), Datalab wiki and, for Storypath, Marker 1.
- [x] Add a heuristic coverage check (`run_unlimited_ocr2.py coverage`: PDF
  text-layer recall plus cross-mode disagreement). It flags both confirmed
  omissions and no Storypath page; its thresholds are calibrated in-sample.
- [x] Human-score both Unlimited-OCR-2 campaigns, then unblind and record the
  verdict in `docs/unlimited_ocr2_colab_canary.md`. Only page 1 of each was
  rated. Hierarchy scores for Unlimited-OCR-2 are invalid: heading markers
  were missing from the review text because of a source-map bug, now fixed.
- [x] Run the SGLang throughput check (`colab_unlimited_ocr2_sglang.ipynb`)
  and compare its outputs with the Transformers outputs. On an L4, page-local
  ran at about 2,000 pages per hour with text close to Transformers. The
  8-page base mode looped on London Falling. See
  `docs/unlimited_ocr2_colab_canary.md`.
- [x] Shelved on 2026-12-02: Unlimited-OCR-2 is not worth building now, not
  even as a Colab-credit backlog worker. Its quality is close to Mistral but
  not better; a worker would need a recipe, a live runner, coverage and loop
  gates, and a Colab notebook; and sessions are manual. Reopen only for
  private or self-hosted processing, or if Mistral's quota becomes the
  bottleneck. The deferred steps are listed under Decision in
  `docs/unlimited_ocr2_colab_canary.md`.
- [x] Before renting a GPU for Unlimited-OCR, run a one-page RAM-only feasibility
  probe on the 32-GiB desktop with pinned community Q8 and Q4 GGUF recipes;
  measure quality, wall time, peak RAM and repetition, and retain the BF16/GGUF
  distinction. Q4 used 7.12 GiB RSS/zero process swap and 144-152 seconds; Q8
  used 7.33 GiB and 156-158 seconds. Both were deterministic with identical
  normalized text on the selected dense page. Do not expand the CPU probe to
  the corpus; see `docs/unlimited_ocr_cpu_canary.md`.
- [x] Integrate the shared enrichment stages into a pinned Marker 1.10.2
  composite recipe, install it coordinator-side, and bind only still-unassigned
  raw-only legacy imports to it without rewriting completed lineage.
- [ ] Promote the Marker 2 evaluator into a pinned composite recipe; require a
  verifiable model revision or manifest checksum and declared inference backend.
- [ ] Add Datalab and promote the Mistral OCR evaluator into production-ready
  API adapters that preserve sanitized native evidence, exact returned
  identity, geometry, usage, and spend data; persist successful provider
  responses before packaging so retries cannot consume quota twice.
- [x] Freeze the Mistral OCR 4.1 evaluation recipe and add a locked, atomic,
  source/recipe-keyed provider-response checkpoint with strict page/usage
  validation, deterministic assets, usage diagnostics, and offline replay.
- [x] Add a bounded Datalab Convert `accurate` evaluation recipe with durable
  submitted/complete response capture, exact page-delimiter validation, safe
  asset rewriting, API-limit checks, returned cost accounting, and offline
  replay; real-response validation remains the promotion gate.
- [ ] Promote Mistral beyond evaluation by validating block-to-byte region
  mappings; shared worker checkpoint storage and the list/billed/credits
  attempt ledger are implemented, but the provider still exposes no immutable
  checkpoint digest.
- [ ] Promote Docling from the current evaluation path into the principal local
  structured recipe, preserving its lossless document representation rather
  than only Markdown.
- [ ] Keep MinerU as a conditional challenger when first-round results identify
  a material gap; do not expand the matrix without an explicit reason. Identified gap (2026-12-02): no local or private recipe extracts usable
  tables; Marker 1 and Docling both scored unusable on London Falling.
  Evaluate MinerU, and possibly a blinded Marker 2 run, only if table-heavy
  books must avoid hosted processing.
- [ ] Check Mistral wiki-v10 heading levels on stat-block-heavy pages. On
  London Falling page 1 it puts NPC stat-block headings at the same level as
  `SCENE 4` (blinded hierarchy score 1). Treat this as a normalization fix,
  not a runtime change.
- [ ] Require every recipe to produce a shared-builder MDAF that passes both
  BlobForge and independent Vulcan validation/import.

### Phase 3: Rulebook evaluation

- [ ] Run every eligible recipe twice on identical adjudication inputs and
  retain outputs, native evidence, logs, timings, resources, and cost.
- [ ] Generate blinded review bundles and separately score text, reading order,
  hierarchy, lists, tables, equations, assets, references, and source maps.
- [x] Generate the first real eight-page three-candidate review for Poppler,
  Marker 1, and Docling; add Mistral as a new campaign after its guarded $0.032
  request rather than changing the existing campaign.
- [x] Reblind pages 2-8 with a private random seed after page 1 was unblinded;
  never continue a human quality campaign after exposing its label mapping.
- [x] Complete the first rulebook review: numeric evidence for pages 1-4 and
  qualitative adjudication for pages 5-8 establish Marker 1 as the provisional
  quality leader while retaining Docling as the faster structured challenger.
- [x] Improve review bundles with an inline anchored rubric, explicit N/A,
  blinded archived-asset inspection, partial-score resume, and strict result
  import/coverage summaries.
- [x] Add explicit previous-page rating copy without carrying notes or silently
  marking a merely viewed page as reviewed.
- [x] Define review format v2 with an `inline-formatting` dimension for bold,
  emphasis, code, superscripts, and other semantically meaningful spans while
  retaining v1 result validation.
- [x] Complete and strictly validate the four-candidate hosted Storypath review.
  Mistral leads wiki utility and assets; Marker leads standards-compliant lists;
  Datalab description bleed and Docling's inline-formatting loss are material
  current-recipe defects.
- [x] Qualitatively adjudicate the London Falling local table campaign. Marker
  and Docling both produce unusable table structure; Docling's table images are
  readable but not useful as structured wiki data.
- [x] Build a table-focused challenger trial using Mistral and Datalab on the
  London Falling adjudication pages (or an exact page-extracted fixture), then
  evaluate semantic cells rather than rendered resemblance.
- [x] Strictly validate and unblind the decision-complete London Falling table
  campaign: three numeric pages plus the reviewer's qualitative finding that
  pages 4-8 repeat the result; never reconstruct scores for unrated pages.
- [x] Implement and validate the table-output strategy: deterministic pipe
  Markdown for simple grids, allowlisted semantic HTML for required
  `rowspan`/`colspan`, and a Vulcan/renderer compatibility fixture.
- [x] Add table-aware cleanup fixtures for Mistral repeated headers, Datalab
  description bleed, and irrelevant recurring hosted-provider footer logos;
  all cleanup uses structural evidence rather than global deletion.
- [x] Retain provider-typed Mistral table fragments that are not valid
  rectangular pipe grids instead of failing the entire cached conversion.
- [x] Carry committed provider-attempt reports across adapter failure and
  temporary-directory cleanup so post-purchase packaging failures do not become
  false ambiguous quota records.
- [x] Package `cryptography` in the isolated Mistral evaluator so its
  network-free preflight can count pages in AES-encrypted PDFs.
- [x] Deploy both hosted-worker repairs, recover Storypath from its original
  paid checkpoint without repurchase, and requeue the encrypted Cthulhu source
  under normal rate-limit and quota controls.
- [x] Keep worker-only signed transfers on the internal coordinator origin and
  release transient input-network failures without consuming conversion
  retries; requeue production jobs affected by the observed outage.
- [x] Deploy allowance-preserving quota-boundary realignment, then move Mistral
  and Datalab from day 28/Europe-Berlin to day 1/UTC calendar-month resets. Verify the
  current Mistral window still counts EUR 12.736 of EUR 12.75 and that the next
  window begins at 2026-09-01 00:00 UTC / 02:00 CEST.
- [ ] Add an evidence-backed Docling table-screenshot suppression fixture;
  screenshots may remain secondary evidence but not duplicate primary tables.
- [x] Complete the decision-sufficient blinded Mistral-wiki/Datalab-wiki
  composite review campaign using two independently rated pages and the
  reviewer's finding that the same structural difference continues; do not
  reconstruct scores for pages 3-8. Campaign:
  `blake3:efd4e84ff559de4e497fb51ae406b288f7de91224bb223288bc84fb0af8853ce`.
- [x] Replay the cached Storypath hosted responses through both wiki profiles
  without API keys. Prove Mistral removes only 16 typed footer blocks while
  preserving headings, outline titles, images, and body formatting; record that
  Datalab's conservative profile leaves its known prose defects unchanged.
- [x] Add modular provider-typed header/footer suppression and context-aware
  Unicode dingbat/list normalization, with regression fixtures and a keyless
  Storypath replay that preserves inline dot mechanics.
- [ ] Add asset-description isolation for prose cases that do not satisfy the
  current exact-duplicate Datalab rule.
- [ ] Add a font/layout-evidenced normalization test for dingbat list glyphs;
  never globally replace ordinary `Y` text.
- [ ] Measure mapping coverage, page/geometry accuracy, confidence calibration,
  unsupported precision, and manual correction time.
- [ ] Compare failures, retries, determinism, throughput, RAM/VRAM, artifact
  size, and API cost under fixed budgets.
- [ ] Validate shortlisted recipes on the hidden holdout and publish results and
  limitations in `docs/converter_benchmark_results.md`.

### Phase 4: Routing and production rollout

- [x] Define advisory versioned routing based on media type, native-text ratio,
  layout, language, tables/equations, quality tier, privacy, and cost ceiling;
  fail closed outside the evaluated class and resolve only exact recipes.
- [x] Support policy-constrained per-job recipe overrides and a coordinator
  apply endpoint that recomputes and audits the actor, complete features,
  policy identity, exact recipe, estimate, status, and rationale.
- [x] Deploy exact-recipe worker capabilities incrementally and verify that a
  multipurpose supervisor safely dispatches isolated adapters between jobs.
  The generic dispatcher, bounded Mistral wiki-v3 canary runtime, hosted-worker
  image, alternating-media unit canary, explicit-only hosted claim fence,
  coordinator deployment, production canaries, and idle production
  registration are verified.
- [x] Define the hosted API-worker deployment and quota architecture, including
  separate provider security boundaries, two-phase preflight/reservation,
  checkpoint-aware settlement, integer money accounting, provider cooldowns,
  deferred jobs, and bounded audited per-job overage allowances. See
  `docs/api_workers_and_quotas.md`.
- [x] Implement the provider-adapter probe/attempt-report ABI and make the
  durable response checkpoint retain the coordinator reservation identity.
- [x] Add coordinator provider-account, immutable quota-policy, reservation,
  settlement, cooldown, deferred-job, reconciliation, and usage-summary APIs.
- [x] Add an admin quota console and a single-use, exact-recipe job overage
  control requiring a reason, expiry, and explicit maximum allowance.
- [x] Add currency-bound provider ledgers and recurring local-time monthly
  schedules that materialize immutable reset windows without mixing EUR and
  USD. Management UI and API support reset day/timezone configuration.
- [x] Deploy separate concurrency-one Mistral and Datalab Quadlets on Citadel
  with dedicated worker credentials, provider keys, persistent checkpoint
  volumes, and recovery coverage. The digest-pinned hosted image, Gandalf
  integration, explicit-assignment-only workers, provider caches, and
  quiesced backup/restore test are verified in production.
- [x] Run cache-hit and bounded cache-miss production canaries for both hosted
  recipes with rollback to retained legacy artifacts. Two rulebooks now retain
  legacy, Mistral, and Datalab MDAFs; four reservations committed without
  retries, and both workers returned to stopped steady state.
- [x] Exercise quota exhaustion, a bounded overage, provider cooldown,
  crash-after-checkpoint, ambiguous-outcome reconciliation, and
  packaging-failure recovery through integration failure injection before
  enabling unattended paid batches; retain the earlier bounded paid
  success-path canaries as provider-side evidence.
- [x] Add append-only provider-reported usage snapshots and a reconciled quota
  basis for subscription allowances. Preserve per-request list-price evidence,
  count fresh post-snapshot reservations conservatively, require a separate
  Mistral Admin API key for automation, and support audited manual snapshots
  when that credential is unavailable.
- [x] Implement and deploy the explicitly opted-in exclusive-consumer quota
  mode, automatically establish the auditable September zero-at-reset baseline,
  and verify that it releases the 22 `snapshot_missing` Mistral jobs while
  preserving conservative reservation accounting.
- [x] Separate each provider's list-price currency from the account billing
  currency. Require an explicit FX rate, observation time, and source when an
  estimate crosses currencies; never relabel Mistral's USD 0.004/page list
  price as EUR. Keep manual provider snapshots authoritative for actual billed
  allowance consumption.
- [ ] Deploy cross-currency quota revision `e5c35d0` after resolving the
  deferred Gandalf credential commit. Before Mistral is re-enabled, record a
  conservative, sourced, time-bounded USD/EUR rate through the quota console.
- [ ] Revoke and replace the Mistral inference API key exposed by a verbose
  systemd status result and deploy the already encrypted replacement BlobForge
  worker credential. The owner explicitly accepted temporary exposure and
  requested that the worker continue running on 2026-08-31; do not treat that
  scoped acceptance as cancellation of eventual rotation.
- [ ] Periodically reevaluate defaults and fallbacks without changing existing
  immutable artifact identities.

## Self-hosted Backend

- [x] Implement a conventional FastAPI coordinator using SQLite WAL, local
  immutable object storage, fenced leases, and short-lived HMAC transfer URLs.
- [x] Make source persistence and job claims digest/media-aware while limiting
  the current Marker worker to `application/pdf`.
- [x] Add a fail-closed, idempotent importer from the verified local v2 stage
  into BLAKE3-backed local source storage and `mdaf/v1` artifact records.
- [x] Add a companion verified raw-source importer so the 431 sources without
  legacy artifacts are queued rather than stranded during backend cutover.
- [x] Add a lightweight server container, Podman Quadlet/volume examples, GHCR
  server/worker image builds, and a full-test GitHub Actions workflow.
- [x] Add exact-recipe/backend conversion selection, a recipe registry, and
  multi-capability claim routing while retaining the current worker protocol.
- [x] Add Authlib OIDC login plus SCIM 2.0 user/group provisioning with
  SCIM-backed role and account-lifecycle enforcement.
- [x] Provision the initial authorized administrator through Authentik and
  force-reconcile the `blobforge-admin` membership into production SCIM state.
- [x] Replace raw browser JSON and reused-callback 500 responses with private,
  recovery-oriented HTML error pages while preserving API/SCIM JSON errors.
- [ ] Close Authentik's filtered-SCIM first-membership gap with ordered,
  event-driven user-before-membership provisioning; retain a short bounded
  full-sync safety net without widening BlobForge's directory scope.
- [x] Add an authenticated self-hosted root landing page with OIDC redirect,
  queue counts, and API navigation instead of FastAPI's default 404.
- [x] Add bulk CLI source intake with recursive PDF discovery, dry-run/JSON
  output, explicit recipe or unassigned selection, priority, tags, streaming
  bodies, and revocable administrator-token authentication.
- [x] Implement the Gandalf BlobForge role/service inventory, vaulted secrets,
  private Authentik SCIM backchannel, Caddy route, and quiesced Citadel backup;
  compile generated inventory and run a check-mode deployment before cutover.
- [x] Activate the validated Caddy configuration with an explicitly approved
  shared-ingress restart and verify public TLS, OIDC, and SCIM denial.
- [x] Apply Citadel's shared Restic role to install the declared BlobForge
  profile, then run and verify its first backup/restore test.
- [ ] Add public digest-alias resolution and switch new ingestion keys from the
  SHA-256 compatibility key to canonical BLAKE3.
- [x] Replace environment-only worker bootstrap with revocable token CRUD and a
  narrowly scoped management UI/API.
- [ ] Add private collections, SCIM-group collection roles, normalized
  discovery tags, scoped service-account tokens, worker-only token enforcement,
  and deny-by-default authorization tests as specified in `docs/access_control.md`.
- [ ] Add SQLite online-backup plus referenced-object manifests, restore
  verification, retention, and orphan/pending-object cleanup.
- [x] Replace the production PDF worker's legacy ZIP publisher with staged MDAF
  generation/validation. Done 2026-12-02: the `:worker` image runs
  `recipe-worker --provider marker`; the legacy worker, S3 client, janitor,
  Bunny coordinator and their CLI commands are deleted.
- [ ] Confirm the first overnight Marker job on Enterprise. The first night
  (2026-12-02) failed all 428 assigned jobs in about 40 minutes: the
  read-only image could not write Surya's model cache or Marker's font
  (fixed in `1c7b31f`, with a consecutive-failure pause in `f85432d`).
  Repinned (Gandalf `03ca2006`), deployed and requeued with retries reset
  on 2026-12-03; the first job was claimed at 00:44 and is converting.
  Remaining: check that a job completes with a valid MDAF, peak memory stays
  near 14 GiB, and an 08:00 abort returns its job to the queue without a
  retry.
- [ ] Let a Marker job continue on the next night: checkpoint finished page
  ranges, or split large books into them. An aborted job starts over at 20:00,
  so book `057fbf04…` was claimed seven times from 2026-12-15 to 12-20, never
  finished, and hit the 16 GiB memory and 8 GiB swap caps. Gandalf turned the
  worker off on 2026-12-23; it also needs the host's AppArmor fix (AGENTS.md
  Findings, 2026-12-20) before it runs again.
- [x] Show a run-window-suspended worker as suspended in coordinator
  availability. Done 2026-12-02 (`35fc574`); it also covers the
  consecutive-failure pause. Live once the coordinator is redeployed.
- [ ] Coordinator names such as `blobforge.tionis.net` resolve only to overlay
  IPv6: any containerized worker needs an IPv6-enabled Podman network.
- [x] Make `blobforge hydrate` and `preview` MDAF-native: validate `mdaf/v1`, read `text.md`,
  select an explicit/current recipe instead of newest-by-time, treat retained
  artifacts independently from mutable job state, and retain a deliberate
  compatibility path for historical `content.md` ZIPs. Support direct,
  provenance-linked TextPack projection during hydration.
- [ ] Generalize filesystem ingestion beyond `.pdf`, including safe media-type
  detection, adapter selection, and source-type-specific limits.
- [x] Run the complete 1,377-artifact plus 431 raw-source local import and audit.
- [x] Transfer the verified recovery unit to Citadel, verify its complete
  BLAKE3 manifest plus SQLite/object counts, and start a healthy coordinator
  before changing the canonical DNS record. Bunny/S3 remains preserved.

## MDAF / BLAKE3 Redesign

- [x] Define and enforce a recipe lifecycle in which semantic major versions
  are expensive-extraction compatibility boundaries, while exact canonical
  recipe digests remain artifact/job identities.
- [x] Embed canonical lifecycle recipes in new MDAFs, split extraction from
  post-processing provenance, and implement deterministic immutable offline
  derivatives from retained native data with explicit predecessor allowlists.
- [x] Preserve routing policy revision 1 and advance the current selection to
  revision 2 instead of changing an already-used policy document in place.
- [x] Add coordinator artifact-input jobs and bulk upgrade planning so workers
  can lease an existing MDAF, publish its derivative, and audit coverage
  without downloading a source PDF or repeating a paid API call.
- [ ] Add lifecycle-aware reprocessors for each promoted Marker, Docling, and
  Datalab family once their sufficient raw/native evidence contracts are
  frozen.

- [ ] Approve the target architecture and staged migration plan in
  `docs/mdaf_redesign.md` before changing production persistence contracts.
- [ ] Build a representative, rights-cleared evaluation corpus and frozen
  scoring harness for Markdown quality, source-map fidelity, assets, tables,
  equations, reading order, and reproducibility.
- [x] Add a read-only corpus inventory that records source/document counts,
  pages, bytes, legacy object coverage, and SHA-256/BLAKE3 alias status so API
  conversion costs can be calculated from real page totals.
- [ ] Benchmark the shortlisted local and API converters and record quality,
  latency, failure rate, peak resources, artifact size, and normalized cost.
- [x] Approve and implement the versioned converter subprocess ABI and
  ConversionBundle v1 described in `docs/converter_adapter_architecture.md`;
  heavy engines must remain in separately locked environments.
- [ ] Freeze the 43-PDF corpus manifest and select 5-10 adjudication pages
  per source/canonical edition plus a hidden holdout; record rights before sending any source to an
  external API.
- [x] Implement the shared MDAF builder/validator and prove it with a fixture
  adapter, `assets/lorem.pdf`, and one rulebook before integrating paid APIs.
- [x] Build or install the current Vulcan checkout so the documented `artifact
  validate` and dry-run import gates are available; the installed 0.1.0 binary
  predates those commands.
- [x] Add deterministic and Marker 1 compatibility adapters as the first cheap
  end-to-end MDAF baselines, then add Docling standard and Mistral OCR.
- [ ] Create isolated, pinned evaluation environments/adapters for Docling
  standard, Marker 2 fast/no-OCR, MinerU pipeline, and PP-StructureV3 on the
  current CPU workstation.
- [ ] Configure the Windows GTX 1070 host with WSL2 and a pinned CUDA 12.x
  evaluation stack; probe Docling standard CUDA, GraniteDocling/SmolDocling,
  and Surya llama.cpp on selected hard pages, recording Pascal compatibility,
  VRAM, latency, and quality.
- [ ] Only if first-round results justify it, rent a 48-80 GiB NVIDIA evaluation
  host for Marker 2 vLLM, MinerU hybrid, PaddleOCR-VL, olmOCR, and gated
  Chandra/DeepSeek/dots.ocr comparisons. Include a bounded Unlimited-OCR canary;
  its official 8 GiB BF16 floor is not evidence that the Pascal GTX 1070 is a
  compatible or representative host.
- [ ] Add hosted evaluation adapters with hard spend/page caps and resumable
  quota-aware batches for Mistral OCR 4.1 and Datalab; consume promotional
  credits over successive quota periods while recording list cost, billed
  usage, and credits separately. Add Google Layout/AWS Textract controls only
  if hard-page results justify them.
- [x] Execute the guarded eight-page Mistral ($0.04 ceiling) and Datalab
  accurate ($0.10 returned-cost ceiling) canaries once `MISTRAL_API_KEY` and
  `DATALAB_API_KEY` are visible to the evaluator process; retain exact native
  responses and prove byte-identical replay with both keys unset.
- [x] Finish and retain the enterprise London Falling Marker 1 stress artifact,
  compare it with the independently validated 98-page Docling artifact, and
  build a review-v2 campaign over selected table/stat-block pages.
- [x] Score and unblind the complete four-candidate Storypath hosted campaign;
  retain the London Falling campaign as qualitative blinded evidence after both
  candidates failed its acceptance purpose rather than inventing numeric
  distinctions between unusable table outputs.
- [x] Make the Mistral evaluator safe for bounded paid trials: cache successful
  responses before packaging, serialize identical requests, reject corrupt
  cache entries without repurchase, and preserve exact native usage/evidence.
- [ ] Resolve whether to restore the two absent Trinity Continuum PDFs before
  paid runs; the bookmarked Rigger 5.0 PDF is the current canonical candidate.
- [x] Re-inventory the expanded priority corpus, detect exact duplicates, and
  refresh current Mistral/Google/AWS API budgets.
- [x] Implement and test an MDAF v1 writer/validator against Vulcan's schemas,
  fixtures, and logical-identity test vector.
- [ ] Add streaming BLAKE3 source hashing while retaining SHA-256 as a migration
  alias; version the local hash cache and coordinator lookup contracts.
- [x] Add one-pass BLAKE3+SHA-256 streaming, algorithm-specific xattrs, and an
  additive algorithm-keyed local SQLite digest cache; coordinator alias lookup
  remains part of the v2 persistence task.
- [ ] Replace monolithic conversion with staged extraction, normalization,
  source-map/outline generation, packaging, validation, and publication.
- [ ] Extend coordinator persistence and leases for source, recipe, activity,
  attempt, and immutable MDAF artifact identities.
- [x] Implement loss-aware legacy ZIP-to-MDAF migration with explicit
  unavailable provenance/mapping diagnostics and resumable verification.
- [ ] Run a dual-read/dual-identity canary before retiring SHA-256 and legacy
  ZIP endpoints or deleting any legacy object.
- [x] Mirror the complete `blobforge:pdf` prefix locally with read-only rclone
  copy semantics and inventory all 1,808 sources / 1,377 paired legacy ZIPs.
- [x] Add a fail-closed local v2 staging command that requires complete verified
  migration state and materializes source/artifact keys plus a checksummed run
  manifest without exposing any remote upload or deletion operation.
- [x] Add CPU-only locked Poppler, Marker 1, Marker 2, and Docling evaluator
  environments plus a pinned Mistral OCR 4.1 adapter with hard spend ceilings.
- [x] Freeze the 43-document rulebook corpus manifest with BLAKE3/SHA-256,
  9,465 pages, byte sizes, and a canonical manifest identity.
- [x] Add structural MDAF comparison metrics and validate Poppler, Docling, and
  Marker 1 fixture outputs with both BlobForge and Vulcan.
- [ ] Freeze downloaded local model inventories/checksums and replace mutable
  Marker/Docling model aliases before any production publication.
- [ ] Add selected hard-page labels, blinded review bundles, and semantic
  quality scoring; structural output counts are diagnostics, not a winner.

## High Priority
- [ ] Add unit tests for S3 operations and queue state transitions.
- [ ] Test heartbeat mechanism under load.

## Normal Priority
- [ ] Before enabling Marker 2, require its inference backend to expose a pinned model revision or verifiable manifest checksum and include it in conversion recipe identity; never accept a mutable model alias as sufficient provenance.
- [ ] Update README.md with full configuration reference.
- [ ] Add a separate dynamic-registration token flow for intentionally reusable bootstrap credentials, issuing distinct incremented worker IDs and per-worker credentials at registration time.
- [ ] Consider adding optional SQS/SNS integration for larger scale.

## Low Priority
- [x] Add conversion-artifact history and exact recipe selection controls to
  the management console.

## Done
- [x] Add `blobforge hydrated clean-textpacks` and safe `unpack` reverse
  conversion with validation, dry runs, and overwrite protection.
- [x] Add dry-run-first `blobforge hydrated clean` and `textpack` maintenance
  operations for PDF-anchored Markdown/assets outputs.
- [x] Inventory the 17 priority rulebooks and calculate full-corpus Mistral,
  Google Layout, retry, repeated-run, and local-runtime budget scenarios.
- [x] Add CLI commands for listing, downloading, previewing, selecting, and requesting recipe-specific conversion artifacts.
- [x] Include effective output-affecting Marker/Surya settings in recipe identity while excluding performance-only worker tuning.
- [x] Add canonical recipe-aware conversion identity, exact runtime/model provenance, composite artifact storage, recipe-bound leases, legacy artifact preservation, and explicit artifact selection/reconversion APIs.
- [x] Constrain native conversion installs to the tested Marker 1.x generation and validate Surya's external llama.cpp/vLLM prerequisites before coordinator contact in already-drifted environments.
- [x] Diagnose the `llama-server binary not found` worker failure as an unlocked Marker 2.0 / Surya 0.22 environment using Surya's CPU llama.cpp OCR backend instead of the repository's locked Marker 1.10 / Surya 0.17 stack.
- [x] Fix the four correctness regressions found in the inclusive `7ff1c5f3...` review: dry-run uploads, orphaned raw enqueue recovery, hydration hash persistence, and coordinator-scoped done mirrors.
- [x] Make workers validate Marker before coordinator contact, classify late conversion-runtime failures as host configuration errors, release rather than fail affected leases, and suppress stale post-release heartbeats.
- [x] Diagnose the native `uv run blobforge worker` failure loop when the optional Marker conversion dependency is absent.
- [x] Review the inclusive change range from `7ff1c5f3bc01f5eb0382278c7f4f0c481b44d335` through the current working tree for correctness and regressions.
- [x] Add revocable per-operator admin tokens and an optimized bulk job-status API so `ingest`/`hydrate`/`download`/`preview` need no direct S3 credentials.
- [x] Add a public, CDN-cacheable Edge Script documentation landing page.
- [x] Reduce coordinator heartbeat traffic with suspension-aware workers, dynamic intervals, and lease-only mode.
- [x] Hide revoked workers from normal fleet views and expose them separately.
- [x] Add CPU/CUDA worker images plus a no-clone Linux systemd installation workflow.
- [x] Remediate the 33 Dependabot alerts with patched universal-lock constraints, Python 3.10+, conversion-tested Pillow override, and documented non-applicable Transformer/Torch advisories.
- [x] Derive worker IDs directly from label slugs and reject duplicate/colliding enrollment labels.
- [x] Make coordinator progress updates prompt and add persistent per-attempt failure diagnostics with a Web UI history viewer.
- [x] Replace the preview's handwritten Markdown subset with Marked + DOMPurify and add a sticky/collapsible active-section ToC.
- [x] Add Web UI PDF ingestion, paginated library search/filtering, PDF/ZIP downloads, and client-side result previews.
- [x] Add application-level Bunny Database backups to S3 and a management UI trigger.
- [x] Remove manifest/log/Telegram dependencies and add dry-run-first legacy S3 cleanup.
- [x] Add per-worker UI enrollment/revocation, coordinator-issued S3 transfer URLs, and coordinator-backed worker/dashboard CLI views.
- [x] Replace unavailable Bunny admin session cookies with a fragment-bootstrap, browser-stored signed session and authenticated API header.
- [x] Make Bunny admin session cookies scheme-independent, disable CDN auth caching, and add an auth transport diagnostic endpoint.
- [x] Preserve strict CSP while allowing the IndieAuth form redirect through script-driven top-level navigation.
- [x] Fix Bunny IndieAuth cross-edge login sessions and add normalized profile input with a multi-admin allowlist.
- [x] Replace S3 queue coordination with Bunny Edge Scripting + Bunny Database, IndieAuth management UI, fenced leases, and legacy-state migration.
- [x] Isolate scheduled-abort worker conversions in a child process so native marker crashes do not kill the worker.
- [x] Add worker run-window scheduling with optional active-job abort/requeue.
- [x] Requeue all current failed, dead-letter, and stale processing jobs after follow-up investigation.
- [x] Investigate current failed/dead-letter jobs after rerun.
- [x] Remove the two PDFium data-format failure jobs from dead-letter, raw store, manifest, and logs.
- [x] Requeue non-PDFium dead-letter jobs for retry while leaving PDFium data-format failures in dead-letter.
- [x] Investigate current failed/dead-letter PDF queue and assess local retry viability.
- [x] Add `blobforge repair-metadata` to restore stripped raw-object metadata from manifest entries after S3 provider migrations.
- [x] Investigate `blobforge dashboard` `unknown.pdf` display and confirm whether it reflects missing data or only missing raw-object metadata.
- [x] Optimize `blobforge hydrate` with local hash preflight + single manifest prefilter to reduce per-file remote checks.
- [x] Add `blobforge hydrate` command to materialize `<stem>.md` and `<stem>.assets/` from completed conversions.
- [x] Document worker graceful shutdown and conversion timeout behavior in `README.md`.
- [x] Keep shutdown signal handlers active until cleanup completes and route unexpected loop exceptions through graceful shutdown.
- [x] Requeue active jobs before heartbeat join wait to release processing locks promptly on shutdown.
- [x] Resolve startup recovery retry undercount by reconciling lock + todo retry metadata.
- [x] Enforce conversion timeout in worker conversion path (platform-supported hard timeout with signal timers).
- [x] Add subprocess-level SIGTERM integration test for worker loop graceful shutdown path.
- [x] Add signal-aware graceful worker shutdown that requeues the in-flight job before exiting.
- [x] Count recovered processing locks as failed attempts during worker startup (increment retry, dead-letter when exceeded).
- [x] Enhanced Heartbeat Metadata (CPU/RAM, page progress, elapsed time)
- [x] Richer Dashboard / Status Display (filenames, sizes, progress)
- [x] Job Throughput Metrics (jobs_completed, avg_time, bytes_processed)
- [x] Job Logs / Error Details (store logs, `blobforge logs <hash>`)
- [x] Better CLI Experience (`blobforge watch`, cancel, download, preview)
- [x] Worker Management (health status, active filter, metrics display)
- [x] Queue Management (bulk retry, clear dead, search by filename)
- [x] Output/Results Features (`blobforge download`, `blobforge preview`)
- [x] Add S3 namespacing support via `S3_PREFIX`.
- [x] Refactor scripts to use central config.
- [x] Initialize agent protocols and documentation structure.
- [x] Consolidate S3Client into single module.
- [x] Implement sharding logic (256 shards with 2-char prefix).
- [x] Fix race condition in job acquisition.
- [x] Add heartbeat mechanism with configurable timeout.
- [x] Add retry limits and dead-letter queue.
- [x] Make ingestor state-aware (check all queues).
- [x] Add CLI retry command.
- [x] Generate persistent worker ID from machine fingerprint.
- [x] Fix DESIGN.md and document all features.

## Done
- [x] Add S3 namespacing support via `S3_PREFIX`.
- [x] Refactor scripts to use central config.
- [x] Initialize agent protocols and documentation structure.
- [x] Consolidate S3Client into single module.
- [x] Implement sharding logic (256 shards with 2-char prefix).
- [x] Fix race condition in job acquisition.
- [x] Add heartbeat mechanism with configurable timeout.
- [x] Add retry limits and dead-letter queue.
- [x] Make ingestor state-aware (check all queues).
- [x] Add CLI retry command.
- [x] Generate persistent worker ID from machine fingerprint.
- [x] Fix DESIGN.md and document all features.

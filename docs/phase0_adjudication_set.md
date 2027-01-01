# Phase 0 Adjudication Set Selection

Status: **Method approved by Eric, 2027-01-01**, with the decisions recorded
in "Decisions" at the end. No pages have been selected and no rulebook
content appears here; the Phase 0 checkbox in `TODO.md` stays open until the
set is selected and labelled.

Date: 2027-01-01

Related: `converter_evaluation.md` ("Evaluation corpus"),
`converter_adapter_architecture.md` ("Rulebook corpus protocol"),
`phase0_scoring_rubric.md`, `rulebook_corpus_cost.md`

## Starting point

- The frozen corpus is 43 exact-byte-distinct PDFs, 9,465 pages, manifest
  `blake3:44b252c25c8a61dc2771c337cfca9d6b43734cefbac44f2d50b8e5130a3e2b35`.
  Documents are identified by their BLAKE3 digest, never by path.
- The program covers born-digital rulebooks with usable embedded text. Scans
  are out of scope for the current recipes.
- Earlier campaigns already exposed some pages (Storypath pages 1-8, London
  Falling pages 12, 23, 31, 38, 64, 78, 90, 92, and the enrichment canary
  pages). Seen pages can be adjudication pages but never holdout pages.
- Previous recipes were tuned book by book (the wiki-v4 to wiki-v10
  hierarchy work), so a page-level holdout from a book used for tuning does
  not test generalisation well.

## Three nested sets

| Set | Content | Use |
| --- | --- | --- |
| Full corpus | all 43 documents | whole-book failures, throughput, cost, Vulcan import |
| Adjudication (development) | about 6 pages per development document | human labels and blinded review; recipes may be tuned against it |
| Hidden holdout | 5 whole documents, plus 2 pages from each development document | reviewed once, after selection, to confirm it |

### Book-level holdout

Five whole documents are held out. Their adjudication pages are selected with
the same method, but no one looks at any candidate output for those
documents, whole-book runs included, until the recipe choice is made. This
tests generalisation to unseen typography and layout, which is what the
per-book tuning history makes necessary.

Rules:

- Holdout documents are drawn stratified by the document classes below, so
  the holdout is not just the easy books.
- Editions of the same work (for example two printings of one core rulebook)
  are grouped and land on the same side.
- Documents with seen pages (Storypath, London Falling, the canary books) are
  never holdout documents.

### Page-level holdout

From each development document, 2 of its selected pages are held out at
random (after selection, with the private seed below). These catch
overfitting to the specific adjudication pages rather than the book.

### Size

- development documents: 38, holdout documents: 5;
- development: 6 adjudication + 2 holdout pages each = 228 + 76 pages;
- holdout documents: 8 pages each = 40 pages;
- total labelled about 344 pages (3.6% of the corpus).

Short documents: a document under 40 pages contributes 3 adjudication and 1
holdout page; under 10 pages, 2 and 0. The totals above shrink accordingly.

This sits inside the 215-430 pages proposed in `converter_evaluation.md`. One
pass of Mistral OCR over 344 pages is about USD 1.38 at list price; two
passes per hosted recipe stay far below any quota.

## Page features (computed locally)

Every page of every document gets a feature vector computed from Poppler
`pdftotext -bbox-layout` output and `pdfinfo`, the same evidence
`pdf-enrichment/v1` already extracts. Nothing leaves the machine and no text
is stored in the feature file, only numbers.

| Feature | Measure |
| --- | --- |
| Text density | words per page, characters per square inch |
| Text-layer health | share of words with private-use or unmapped glyphs; empty-layer flag |
| Columns | number of x-clusters of block left edges (1, 2, 3+) |
| Table-likeness | rows of three or more words sharing column x-positions over four or more consecutive lines |
| Small type | share of words below 7 pt line height |
| Font variety | distinct font names; decorative/dingbat font present |
| Image share | share of page area covered by embedded images (from `pdfimages -list` or the page XObjects) |
| Text over images | words whose boxes fall inside image areas |
| Rotation | any rotated text block or rotated page |
| Sidebars / boxes | blocks narrower than 60% of the text width beside a wider block |
| Lists | lines starting with a bullet glyph or enumerator |
| References | footnote-sized lines at page bottom with superscript markers; page-number references ("p. 123", "S. 123") |
| Page furniture | lines repeated at the same position across the document |
| Continuations | a table-like block ending within the bottom 10% of the page |
| Language | stopword ratio German/English per page |
| Headings | blocks in a font size above the document's body size |

**[guess]** The thresholds in the table are starting values. They are fixed
once, before selection, and written into the selection manifest; they are not
tuned against candidate outputs.

## Strata

Pages are assigned to one primary stratum, the first that matches in this
order (hardest first):

1. **tables**: table-likeness or continuation (stat blocks included);
2. **multi-column + sidebars**: 2+ columns with sidebar/box blocks;
3. **dense small type**: small-type share above 30%;
4. **decorative / symbol fonts**: dingbat font or unmapped glyphs;
5. **art-heavy**: image share above 40%, or text over images;
6. **structure**: 3+ heading blocks or a list on the page;
7. **references**: footnotes or page references;
8. **ordinary prose**: everything else;
9. **out of scope**: empty or near-empty text layer on a page with text in its
   images (scan-like). Recorded and counted, reviewed in a separate stratum,
   and excluded from the hard gates of the born-digital recipes.

Documents also get one document class for the holdout draw: German vs English
vs mixed, and "table-heavy", "layout-heavy" or "prose" by the majority of
their page strata.

## Selection procedure

For each document, with a deterministic RNG seeded from a private seed and the
document's digest:

1. Drop the cover, the blank pages, and pages whose text layer is empty unless
   they are the document's only pages of stratum 9.
2. Take about 70% hard pages: at least one page from each of strata 1-5 the
   document has, then fill by stratum with the rarest strata first.
3. Take about 30% ordinary pages: uniform random among the remaining pages, so
   the set does not measure hard pages only.
4. Add up to 2 pages from known failures of this document (pages where a past
   campaign or canary found defects) to the development side. They count
   towards the document's quota, at most 2.
5. Prefer pages at least 3 pages apart, and include one pair of consecutive
   pages per document where a stratum-1 continuation exists, so cross-page
   tables and headings are tested.
6. Split the page-level holdout at random from the selected pages, excluding
   seen pages and known failures.

The document-level holdout draw happens first, stratified by document class,
before any page selection.

## Privacy of the holdout

- The selection manifest (document digests, page indexes, strata, features,
  thresholds, seed hash) is written under the ignored
  `.blobforge-migration/evaluations/adjudication/`, with the holdout part in a
  separate mode-0600 file, as the review keys are.
- The repository records only a commitment: the BLAKE3 digest of the
  canonical holdout list together with a random salt. This proves later that
  the holdout did not change, without revealing it.
- Tooling that tunes or inspects candidates reads only the development
  manifest. Campaign generation for holdout pages happens once, after the
  recipe choice.
- Review bundles hold one source PDF each (`review-bundle` binds one source
  digest), so the set becomes one campaign per document, or per document and
  holdout side.

## Labels

Two tiers, so labelling cost stays bounded:

- **Tier A, all selected pages**: the stratum and feature vector; an
  inventory of expected structures (headings with level, lists, tables with
  row/column counts, assets, footnotes); the page's reading order as the
  sequence of Poppler block IDs. These support the structural metrics and
  the blinded rubric review.
- **Tier B, deferred** (decision 5): used only where Tier A cannot decide
  between candidates. As drafted, about 60 development pages (at least 5 per
  stratum 1-8): full
  normalised text, heading tree and table grids. Built by correcting Poppler's
  text, which is engine-neutral, not by correcting a candidate's output,
  because correcting a candidate biases the gold towards it.

Labels go into the ignored workspace beside the manifest. They are derived
from rulebook content, so they never enter the repository or an external
service.

## API rights

Each document gets a recorded classification before any hosted run:

- `local-only`: no hosted processing;
- `hosted-eu`: may go to Mistral (EU);
- `hosted-any`: may also go to Datalab and Google Colab.

The classification lives in the ignored manifest; the repository records only
counts per class. Adjudication pages of a `local-only` document are reviewed
with local candidates only, and hosted recipes are compared on the subset
that allows them.

### Proposed classification rules (for Eric to confirm)

Decision 4 asks an agent to propose a class per document. The corpus
manifest (paths and digests) is in the ignored workspace on Eric's
workstation, not in the repository, so the per-document list has to be
produced there. These rules produce it from local evidence only; the result
goes to `.blobforge-migration/evaluations/adjudication/api-rights.json`
(ignored) as `{document digest: class, reasons}`, and Eric confirms or edits
it once.

Evidence, all computed locally without storing page text:

- `pdfinfo`: encryption and permission flags, producer and creator.
- A text-layer search for Eric's own identifiers (name, e-mail, order-number
  patterns; the list is supplied at run time and not stored), which marks a
  personalised store watermark.
- A text-layer search for licence markers: "Creative Commons", "Open Game
  License", "ORC License", "free download", "quickstart".
- The coordinator's record of earlier hosted runs of the same source digest
  (Mistral or Datalab artifacts already retained).

Rules, first match wins:

1. `local-only` if the PDF forbids copying (permission flags), carries a
   personalised watermark, or Eric marks it as playtest, pre-release, NDA or
   someone else's private material. Watermarked books would send Eric's
   personal data to the provider with every page.
2. `hosted-any` if a licence marker shows the text is openly licensed or
   free, or if Datalab has already processed the source digest in production
   (the class is then already exercised).
3. `hosted-eu` otherwise: a purchased, born-digital rulebook without a
   watermark. This matches what production already does: the hosted Mistral
   worker converts rulebooks Eric uploads, under his own account.

The proposal lists, per document, the class, the rule that decided it and
the evidence (flag names and marker names only, never matched text). The
repository records only the counts per class after Eric confirms.

## Tooling needed (not built)

A `blobforge adjudication select` command would compute the features, draw
the holdout, select pages and write the manifests. It reuses the Poppler
extractor from `blobforge/enrichment`. It needs Eric's approval of this method
first; it is not part of this draft.

## Decisions (approved by Eric, 2027-01-01)

1. **Holdout:** 5 whole documents held out, in addition to the page-level
   holdout.
2. **Size:** about 6 + 2 pages per document, about 344 labelled pages.
3. **Split and strata:** 70/30 hard/ordinary, with the stratum order as
   drafted.
4. **API rights:** the three-class scheme; an agent proposes a class per
   document and Eric confirms the list once. The proposal stays in the
   ignored workspace; the repository records counts per class only.
5. **Labels:** Phase 3 starts with Tier A labels and the blinded rubric;
   Tier B transcription only where Tier A cannot decide between candidates.
6. **Scan-like pages** (stratum 9) are counted and reported, not labelled
   yet.

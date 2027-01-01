# Phase 0 Scoring Rubric

Status: **Approved by Eric, 2027-01-01.** Frozen as rubric version 1: it
applies unchanged to every Phase 3 candidate output, and any change creates a
new rubric version (see "Review procedure"). The decisions are recorded in
"Decisions" at the end.

Date: 2027-01-01

Related: `conversion_review.md`, `converter_evaluation.md`,
`phase0_adjudication_set.md`, `phase0_canonical_recipes.md`,
`blobforge/review.py`

## Scope

This rubric governs the blinded human page review (`blobforge review-bundle`,
format `dev.tionis.blobforge.review/v2`) on the adjudication set. It keeps the
ten v2 dimensions and the 1-5 plus N/A scale exactly as the bundles already
implement them, so existing tooling and stored campaigns stay valid. What it
adds:

- an anchor for each score level of each dimension;
- rules for N/A, for pages that repeat an outcome, and for stopping early;
- weights for a summary score, and the hard gates that override it;
- how scores aggregate to document, stratum and recipe level.

Automated metrics (CER/WER, heading F1, TEDS, mapping accuracy, operations)
stay as listed in `converter_evaluation.md` "Ground truth and metrics"; they
are reported beside the human scores, never folded into them.

## The scale

The shared meaning of a level, as printed in the bundle's guide:

| Score | Meaning | Effort to publish this dimension on this page |
| --- | --- | --- |
| 5 | Excellent, publication-ready | None |
| 4 | Good | Minor corrections (about a minute) |
| 3 | Acceptable | Routine cleanup (a few minutes) |
| 2 | Poor | Substantial correction |
| 1 | Unusable | Rewriting from the PDF is easier |
| N/A | Not present on the page, or not assessable | — |

Score what the candidate shows for this page against the source PDF page, not
against the other candidates. Two candidates may share a score. A defect
counts once, in the dimension it belongs to (a missing paragraph is `text`,
not also `reading-order`), except that `wiki-utility` is a deliberate overall
judgement.

## Dimension anchors

Each anchor describes the typical page at that level; pick the nearest. Levels
2 and 4 sit between the anchors either side.

### text

Complete and accurate words, punctuation, symbols and paragraphs.

- **5**: every word, number and symbol present and correct; game symbols and
  dice notation preserved; no invented text.
- **4**: a few isolated character errors or one wrong symbol; nothing a reader
  would misread.
- **3**: some wrong words or a dropped short phrase, or decorative glyphs
  turned into stray letters (the `Y` bullet case), fixable while reading.
- **2**: a dropped paragraph, repeated blocks, or numbers wrong in rules text.
- **1**: large parts missing, garbled or hallucinated.
- **N/A**: the page has no text (full-page art without caption).

### inline-formatting

Meaningful bold, emphasis, code, superscript and similar inline styling.

- **5**: all meaningful styling kept (ability names, defined terms, list
  labels, quotations), none added.
- **4**: one or two spans lost or extra.
- **3**: styling partly kept; meaning still clear from context.
- **2**: most styling lost where it carries meaning (terms no longer stand out
  in rules text).
- **1**: all styling lost, or spurious styling that changes meaning.
- **N/A**: the page has no meaningful inline styling.

### reading-order

Narrative order across columns, sidebars, captions, headers and footers.

- **5**: columns, sidebars and captions in the order a reader follows them;
  running headers, footers and page numbers excluded or clearly separated.
- **4**: one misplaced short element (a caption, a page number) or one
  footer line left inline.
- **3**: a sidebar or box inserted mid-paragraph, or repeated running footers,
  but each block internally intact.
- **2**: columns interleaved line by line in places, or a section split and
  reordered.
- **1**: order unusable; text must be reassembled from the PDF.
- **N/A**: single block of text where order cannot go wrong.

### hierarchy

Sensible Markdown levels for titles, sections, subsections and callouts.

- **5**: every heading present at a level consistent with the book's
  structure; no body text promoted to a heading.
- **4**: one heading one level off, or one missing minor heading.
- **3**: several level errors, or a few over-promoted lines (procedure steps,
  stat labels), but the chapter/section skeleton is right.
- **2**: headings flattened, or many false headings; the skeleton is wrong.
- **1**: no usable heading structure.
- **N/A**: the page has no headings and none should be inferred.

### lists

Bullets, numbering, indentation, nesting and continuation paragraphs.

- **5**: every list and item correct, nesting and numbering right,
  continuations attached.
- **4**: one item mis-nested or one continuation detached.
- **3**: lists recognisable but with non-Markdown bullets, broken numbering or
  flattened nesting.
- **2**: lists largely rendered as paragraphs, or items merged.
- **1**: list content lost or scrambled.
- **N/A**: no list on the page.

### tables

Row, column, header and cell associations; visual similarity is secondary.

- **5**: every table as a structured grid with correct headers, merged cells
  (`colspan`/`rowspan`) and cell text.
- **4**: one wrong cell or one misassigned header; structure usable.
- **3**: structure recoverable with routine edits (a split row, a lost
  merged header).
- **2**: cells shifted or merged across columns so associations are wrong,
  or a table emitted as prose.
- **1**: table missing, or only present as an image. A table screenshot may
  earn credit under `assets`, never here.
- **N/A**: no table (stat blocks laid out as tables count as tables).

### assets

Illustrations, diagrams, captions, references and placement.

- **5**: each meaningful image extracted, linked near its place, with its
  caption; no junk assets (logos, backgrounds, whole-page rasters).
- **4**: one junk asset or one misplaced link.
- **3**: meaningful images present but several junk assets, or captions
  detached.
- **2**: important images missing, or generated descriptions bleeding into
  body text.
- **1**: assets unusable or missing throughout.
- **N/A**: no meaningful image on the page. If the review UI cannot show the
  asset, score only what it can show and say so in the notes.

### references

Footnotes, citations, links, and figure, table or page references.

- **5**: footnotes attached to their markers, page and cross-references
  intact, links kept.
- **4**: one reference detached or garbled.
- **3**: references present but footnotes displaced to page end without
  markers, or page numbers altered.
- **2**: several references lost.
- **1**: references systematically lost or wrong.
- **N/A**: no references on the page.

### source-mapping

Text shown for this page belongs to it, without meaningful bleed or
omission.

- **5**: exactly this page's content.
- **4**: a line or caption from a neighbouring page, or one short omission.
- **3**: a paragraph of bleed or omission at a page boundary.
- **2**: a large share of the text belongs to another page.
- **1**: the mapping is wrong for most of the page.
- **N/A**: never; a page with no mapped text scores 1 unless the page itself
  is blank.

### wiki-utility

Overall manual effort to turn this page into clean, navigable wiki content.
Judged last, as a whole, after the other nine.

- **5**: import as is.
- **4**: a minute of touch-up.
- **3**: a few minutes of routine cleanup.
- **2**: substantial rework; faster than retyping, but barely.
- **1**: retyping from the PDF is easier.
- **N/A**: never.

## Review procedure

1. The rubric is frozen by recording its BLAKE3 digest (of this file at the
   approving commit) in `TODO.md` and the Phase 3 run manifest. Version 1 is
   the file as of the commit that ticks the `TODO.md` box; its digest is
   recorded there. A change
   afterwards creates a new rubric version; scores under different versions
   are reported separately, never mixed.
2. Every campaign uses `--random-seed`; the key stays unopened until the
   complete export is saved and validated.
3. Score every dimension of every candidate on a page before moving on; use
   "Copy previous ratings" only as a baseline that is then checked.
4. A reviewer may stop a campaign early when remaining pages repeat an
   established outcome (the London Falling precedent). The stop and its reason
   go in the notes; unscored pages stay unscored and are never filled in by
   extrapolation.
5. Notes record defects that the scores cannot show: invented text, dropped
   tables, furniture, description bleed.
6. Consistency check: about 10% of adjudication pages (at least one per
   campaign) appear a second time in a later campaign under a fresh
   assignment. A score that moves by more than one level on re-review is
   reported as reviewer disagreement for that dimension.

## Weights and summary score

Weights follow the split proposed in `converter_evaluation.md` (30% text
fidelity, 20% order and structure, 15% tables, 15% hierarchy, 15% source map,
5% assets), divided over the ten dimensions:

| Dimension | Weight |
| --- | --- |
| text | 25 |
| inline-formatting | 5 |
| reading-order | 12 |
| lists | 6 |
| hierarchy | 15 |
| tables | 15 |
| source-mapping | 15 |
| assets | 5 |
| references | 2 |
| wiki-utility | 0 (reported separately) |

`wiki-utility` overlaps every other dimension, so weighting it would count the
same defects twice. It is reported as its own column and checked against the
weighted score: a large gap between the two points to a defect the dimensions
miss.

Per page and candidate, the summary is the weighted mean over the dimensions
scored on that page, with N/A dimensions dropped and the remaining weights
renormalised. A page needs `text` and `source-mapping` scored to get a
summary.

Aggregation:

1. page summary (as above);
2. document: mean of its page summaries, and the per-dimension means;
3. stratum (see `phase0_adjudication_set.md`): mean of document values, so a
   long book does not outweigh a short one;
4. recipe: reported per stratum; an overall number is the mean over strata,
   shown only beside the per-stratum table.

Intervals: report the per-stratum mean with a bootstrap 95% interval over
documents. With a few documents per stratum these intervals will be wide;
that is the honest result, not a reason to pool.

## Hard gates

The summary score does not rescue a candidate that fails any of these on the
adjudication set:

- any page with `text` = 1 that the page's content does not explain (not
  art-only or out-of-scope scan);
- `source-mapping` mean below 4 in any stratum;
- a table stratum where `tables` mean is below 3;
- any invented content noted by the reviewer (hallucinated text, cells or
  headings).

These gates add to the selection gates in `converter_evaluation.md`
(validation, provenance, rights, cost); they do not replace them.

## Holdout use

The same rubric, weights and gates apply to the hidden holdout. Holdout pages
are reviewed once, after the recipe choice has been made on the adjudication
pages, to confirm it; the holdout never feeds back into tuning.

## Decisions (approved by Eric, 2027-01-01)

1. **Weights** as in the table above; `wiki-utility` is reported but
   unweighted.
2. **Hard gates** as drafted: `source-mapping` mean at least 4 and `tables`
   mean at least 3 in every stratum, and no invented content.
3. **Reviewer:** Eric alone, with a blinded re-review of about 10% of pages
   as the consistency check (procedure step 6).
4. **Review UI:** the bundle guide shows the per-level anchors of each
   dimension. This changes the guide text only, not the campaign digest.

"""Write a deterministic synthetic rulebook-like PDF for the Colab benchmark.

No real book leaves Eric's machines for this evaluation, so the benchmark
converts this file instead. It imitates the pages the Marker backlog holds:
two-column born-digital prose with headings, bullet lists, stat tables,
sidebars and illustrations, plus a few raster-only pages that force Marker's
OCR path. The text is generated from a fixed seed, so every run converts the
same bytes (the SHA-256 is printed and recorded by the benchmark).

    uv run --project evaluators/marker1_colab python \
        evaluators/marker1_colab/make_synthetic_pdf.py synthetic.pdf --pages 40
"""

from __future__ import annotations

import argparse
import hashlib
import io
import random
from pathlib import Path

from PIL import Image, ImageDraw
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import (
    BaseDocTemplate,
    Frame,
    Image as FlowImage,
    KeepTogether,
    ListFlowable,
    ListItem,
    NextPageTemplate,
    PageBreak,
    PageTemplate,
    Paragraph,
    Spacer,
    Table,
    TableStyle,
)

WORDS = (
    "ancient arcane armor beacon blade bloodline charm city clan corridor creature "
    "crown curse dice district dungeon edge ember faction favor forge gate guardian "
    "harbor heir hollow hunter ink keeper lantern legend lore marsh mask oath omen "
    "order outcast path pact patron relic rite ruin rune saga scar scholar secret "
    "shadow shrine signal spire storm street sword tale temple thread throne token "
    "tower trial vault veil warden watch whisper wild wyrm"
).split()
SKILLS = ("Athletics", "Lore", "Stealth", "Insight", "Craft", "Medicine", "Survival", "Persuasion")


def sentence(rng: random.Random) -> str:
    words = [rng.choice(WORDS) for _ in range(rng.randint(8, 20))]
    if rng.random() < 0.3:
        i = rng.randrange(len(words))
        words[i] = f"<b>{words[i]}</b>"
    if rng.random() < 0.2:
        i = rng.randrange(len(words))
        words[i] = f"<i>{words[i]}</i>"
    text = " ".join(words)
    return text[0].upper() + text[1:] + rng.choice(".!.?.")


def paragraph(rng: random.Random) -> str:
    return " ".join(sentence(rng) for _ in range(rng.randint(3, 7)))


def illustration(rng: random.Random, width: int = 600, height: int = 380) -> Image.Image:
    image = Image.new("RGB", (width, height), (238, 230, 214))
    draw = ImageDraw.Draw(image)
    for _ in range(18):
        x, y = rng.randrange(width), rng.randrange(height)
        r = rng.randint(15, 90)
        fill = tuple(rng.randint(40, 200) for _ in range(3))
        if rng.random() < 0.5:
            draw.ellipse((x - r, y - r, x + r, y + r), fill=fill, outline=(30, 20, 10))
        else:
            draw.polygon([(x, y - r), (x + r, y + r), (x - r, y + r)], fill=fill, outline=(30, 20, 10))
    return image


def flow_image(image: Image.Image, width_mm: float) -> FlowImage:
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")
    buffer.seek(0)
    ratio = image.height / image.width
    return FlowImage(buffer, width=width_mm * mm, height=width_mm * ratio * mm)


def stat_table(rng: random.Random, styles) -> Table:
    rows = [["Creature", "Rank", "Health", "Defense", "Attack", "Notes"]]
    for _ in range(rng.randint(4, 8)):
        rows.append([
            f"{rng.choice(WORDS).title()} {rng.choice(WORDS)}",
            str(rng.randint(1, 5)),
            str(rng.randint(4, 30)),
            f"{rng.randint(8, 20)}",
            f"{rng.randint(1, 4)}d{rng.choice((4, 6, 8, 10, 12))}+{rng.randint(0, 5)}",
            Paragraph(" ".join(rng.choice(WORDS) for _ in range(rng.randint(2, 7))), styles["small"]),
        ])
    table = Table(rows, repeatRows=1, colWidths=[30 * mm, 10 * mm, 13 * mm, 14 * mm, 18 * mm, None])
    table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#5b3a29")),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("FONTSIZE", (0, 0), (-1, -1), 7.5),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.HexColor("#f4ece0"), colors.white]),
        ("GRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#7a5c48")),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
    ]))
    return table


def raster_page(rng: random.Random, number: int, path: Path) -> None:
    """A page with no text layer: prose drawn into a 150-DPI bitmap."""
    width, height = 1240, 1754
    image = Image.new("L", (width, height), 250)
    draw = ImageDraw.Draw(image)
    y = 110
    draw.text((100, y), f"CHAPTER NOTES {number}", fill=10, font_size=42)
    y += 90
    while y < height - 150:
        line = " ".join(rng.choice(WORDS) for _ in range(rng.randint(9, 13)))
        draw.text((100, y), line, fill=20, font_size=28)
        y += 44
    image.save(path, format="PNG")


def build(output: Path, pages: int, raster_pages: int, seed: int) -> str:
    rng = random.Random(seed)
    sheet = getSampleStyleSheet()
    styles = {
        "body": ParagraphStyle("body", parent=sheet["BodyText"], fontName="Times-Roman", fontSize=9.5, leading=12),
        "h1": ParagraphStyle("h1", parent=sheet["Heading1"], fontName="Helvetica-Bold", fontSize=20),
        "h2": ParagraphStyle("h2", parent=sheet["Heading2"], fontName="Helvetica-Bold", fontSize=13),
        "h3": ParagraphStyle("h3", parent=sheet["Heading3"], fontName="Helvetica-BoldOblique", fontSize=10.5),
        "small": ParagraphStyle("small", parent=sheet["BodyText"], fontSize=7.5, leading=9),
        "sidebar": ParagraphStyle(
            "sidebar", parent=sheet["BodyText"], fontSize=8.5, leading=11, backColor=colors.HexColor("#e8dcc8"),
            borderPadding=6, borderColor=colors.HexColor("#7a5c48"), borderWidth=0.6,
        ),
    }

    width, height = A4
    margin = 18 * mm
    gap = 6 * mm
    column = (width - 2 * margin - gap) / 2

    def footer(canvas, doc):
        canvas.saveState()
        canvas.setFont("Helvetica", 7)
        canvas.drawString(margin, 10 * mm, "SYNTHETIC RULEBOOK  |  BlobForge Colab benchmark")
        canvas.drawRightString(width - margin, 10 * mm, str(doc.page))
        canvas.restoreState()

    doc = BaseDocTemplate(
        str(output), pagesize=A4, title="Synthetic Rulebook", author="BlobForge",
        invariant=1,  # fixed creation date and ID, so the bytes are reproducible
    )
    doc.addPageTemplates([
        PageTemplate("two", frames=[
            Frame(margin, margin, column, height - 2 * margin, id="left"),
            Frame(margin + column + gap, margin, column, height - 2 * margin, id="right"),
        ], onPage=footer),
        PageTemplate("full", frames=[Frame(margin, margin, width - 2 * margin, height - 2 * margin)], onPage=footer),
    ])

    story: list = []
    raster_dir = output.parent / f".{output.stem}-raster"
    raster_dir.mkdir(exist_ok=True)
    raster_at = set(rng.sample(range(4, max(pages, 5)), min(raster_pages, max(pages - 4, 0))))
    page = 1
    chapter = 0
    while page <= pages:
        if page in raster_at:
            path = raster_dir / f"page-{page:03d}.png"
            raster_page(rng, page, path)
            story += [NextPageTemplate("full"), PageBreak() if story else Spacer(0, 0),
                      # Frames pad 6 pt on every side.
                      FlowImage(str(path), width=width - 2 * margin - 14, height=height - 2 * margin - 14),
                      NextPageTemplate("two"), PageBreak()]
            page += 1
            continue
        chapter += 1
        if story and not isinstance(story[-1], PageBreak):
            story.append(PageBreak())
        story.append(Paragraph(f"Chapter {chapter}: The {rng.choice(WORDS).title()} {rng.choice(WORDS).title()}",
                               styles["h1"]))
        for section in range(rng.randint(2, 4)):
            story.append(Paragraph(f"{chapter}.{section + 1} {rng.choice(WORDS).title()} of the "
                                   f"{rng.choice(WORDS).title()}", styles["h2"]))
            for _ in range(rng.randint(2, 4)):
                story.append(Paragraph(paragraph(rng), styles["body"]))
            kind = rng.random()
            if kind < 0.3:
                story.append(ListFlowable(
                    [ListItem(Paragraph(f"<b>{rng.choice(SKILLS)}:</b> {sentence(rng)}", styles["body"]))
                     for _ in range(rng.randint(3, 6))],
                    bulletType="bullet", start="•",
                ))
            elif kind < 0.55:
                story.append(KeepTogether([Paragraph("Adversaries", styles["h3"]), stat_table(rng, styles)]))
            elif kind < 0.75:
                story.append(flow_image(illustration(rng), column / mm - 2))
                story.append(Paragraph(f"<i>Figure {chapter}.{section + 1}: {sentence(rng)}</i>", styles["small"]))
            else:
                story.append(Paragraph(f"<b>Optional rule.</b> {paragraph(rng)}", styles["sidebar"]))
            story.append(Spacer(0, 3 * mm))
        page += 2  # a chapter fills roughly two pages

    doc.build(story)
    for path in raster_dir.iterdir():
        path.unlink()
    raster_dir.rmdir()
    return hashlib.sha256(output.read_bytes()).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("output", type=Path)
    parser.add_argument("--pages", type=int, default=40, help="approximate page count (default 40)")
    parser.add_argument("--raster-pages", type=int, default=3, help="pages without a text layer (default 3)")
    parser.add_argument("--seed", type=int, default=20270101)
    args = parser.parse_args()
    digest = build(args.output, args.pages, args.raster_pages, args.seed)
    print(f"{args.output} sha256:{digest}")


if __name__ == "__main__":
    main()

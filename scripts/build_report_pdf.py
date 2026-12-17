"""Génère rapport/rapport.pdf à partir de rapport/rapport.md, sans dépendance lourde.

1. Markdown -> HTML avec le paquet `markdown` (tables, toc, fenced_code, md_in_html).
2. CSS d'impression : A4, marges 2 cm, 11 pt, tableaux bordés, saut de page avant chaque `##`,
   numéros de page (boîtes de marge @page, gérées par Chromium / Edge).
3. Impression en PDF avec Microsoft Edge en mode headless.

Usage :  python scripts/build_report_pdf.py
"""
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import markdown

ROOT = Path(__file__).resolve().parent.parent
MD = ROOT / "rapport" / "rapport.md"
HTML = ROOT / "rapport" / "rapport.html"
PDF = ROOT / "rapport" / "rapport.pdf"

CSS = """
@page {
  size: A4;
  margin: 2cm 2cm 2.2cm 2cm;
  @bottom-center { content: counter(page) " / " counter(pages); font-size: 9pt; color: #666; }
  @bottom-left { content: "Prix des médicaments au Maroc - Bourezgui & Rhazzal"; font-size: 8pt; color: #999; }
}
@page :first { @bottom-center { content: none; } @bottom-left { content: none; } }
html { font-family: "Segoe UI", Calibri, Arial, sans-serif; font-size: 11pt; line-height: 1.45; color: #1d1d1d; }
body { margin: 0; }
h1 { font-size: 22pt; color: #1f4e79; margin: 0 0 .4em; }
h2 { font-size: 16pt; color: #1f4e79; border-bottom: 2px solid #1f4e79; padding-bottom: 4px;
     break-before: page; margin-top: 0; }
h3 { font-size: 12.5pt; color: #2a6f97; margin: 1.1em 0 .4em; break-after: avoid; }
p, li { text-align: justify; orphans: 3; widows: 3; }
a { color: #2a6f97; text-decoration: none; word-break: break-all; }
table { border-collapse: collapse; width: 100%; margin: .6em 0 1em; font-size: 9.5pt; break-inside: avoid; }
th, td { border: 1px solid #9aa5b1; padding: 4px 6px; vertical-align: top; text-align: left; }
th { background: #e8eef4; }
tr { break-inside: avoid; }
img { max-width: 100%; max-height: 10.5cm; display: block; margin: .5em auto 1em; break-inside: avoid; }
pre { font-family: Consolas, "Courier New", monospace; font-size: 7.6pt; line-height: 1.3; background: #f5f7f9;
      border: 1px solid #dde3e9; padding: 8px; white-space: pre; break-inside: avoid; overflow: hidden; }
code { font-family: Consolas, "Courier New", monospace; font-size: 9.5pt; background: #f1f3f5; padding: 0 2px; }
pre code { background: none; font-size: inherit; padding: 0; }
blockquote { border-left: 3px solid #9aa5b1; margin: .5em 0; padding: .2em .8em; color: #444; }
hr { display: none; }
/* Page de garde */
.page-garde { height: 24.5cm; display: flex; flex-direction: column; justify-content: center; text-align: center; }
.page-garde h1 { font-size: 26pt; margin: .6em 0 .3em; }
.page-garde p { text-align: center; }
.garde-module { font-size: 13pt; letter-spacing: .5px; color: #555; text-transform: uppercase; }
.garde-sous-titre { font-size: 13pt; color: #2a6f97; margin-bottom: 2.5em; }
.garde-bloc { font-size: 12.5pt; margin: .8em 0; }
.garde-source { font-size: 10pt; color: #555; margin-top: 3em; }
"""


def find_edge() -> str:
    for p in (Path(r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"),
              Path(r"C:\Program Files\Microsoft\Edge\Application\msedge.exe")):
        if p.exists():
            return str(p)
    found = shutil.which("msedge")
    if not found:
        sys.exit("Microsoft Edge introuvable : impossible d'imprimer le PDF.")
    return found


def build_html() -> None:
    text = MD.read_text(encoding="utf-8")
    body = markdown.markdown(text, extensions=["tables", "toc", "fenced_code", "md_in_html"],
                             output_format="html5")
    # Images : chemins absolus file:/// pour l'impression headless
    fig_dir = (ROOT / "rapport").resolve()
    body = re.sub(r'src="(?!https?:|file:)([^"]+)"',
                  lambda m: f'src="{(fig_dir / m.group(1)).resolve().as_uri()}"', body)
    html = (f'<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8">'
            f"<title>Prix des médicaments au Maroc - rapport</title><style>{CSS}</style></head>"
            f"<body>{body}</body></html>")
    HTML.write_text(html, encoding="utf-8")
    print("HTML :", HTML.relative_to(ROOT))


def print_pdf() -> None:
    edge = find_edge()
    with tempfile.TemporaryDirectory() as profile:
        cmd = [edge, "--headless", "--disable-gpu", "--no-pdf-header-footer", "--no-first-run",
               f"--user-data-dir={profile}", f"--print-to-pdf={PDF}", HTML.resolve().as_uri()]
        subprocess.run(cmd, check=True, timeout=180, capture_output=True)
    if not PDF.exists() or PDF.stat().st_size < 10_000:
        sys.exit("Le PDF n'a pas été produit correctement.")
    print(f"PDF  : {PDF.relative_to(ROOT)} ({PDF.stat().st_size / 1024:.0f} Ko)")


if __name__ == "__main__":
    build_html()
    print_pdf()

"""Exporte la présentation en PDF (PowerPoint via COM, sinon LibreOffice) et rend chaque slide en PNG.

Usage : python scripts/export_presentation_pdf.py [--png DOSSIER]
Le PNG sert à contrôler qu'aucun texte ne déborde ; il n'est pas versionné.
"""
import argparse
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PPTX = ROOT / "presentation" / "soutenance_prix_medicaments.pptx"
PDF = PPTX.with_suffix(".pdf")


def export_powerpoint() -> bool:
    try:
        import comtypes.client
    except ImportError:
        return False
    try:
        app = comtypes.client.CreateObject("PowerPoint.Application")
    except OSError:
        return False
    try:
        deck = app.Presentations.Open(str(PPTX), True, False, False)  # lecture seule, sans fenêtre
        deck.SaveAs(str(PDF), 32)  # 32 = ppSaveAsPDF
        deck.Close()
    finally:
        app.Quit()
    return PDF.exists()


def export_libreoffice() -> bool:
    soffice = shutil.which("soffice") or r"C:\Program Files\LibreOffice\program\soffice.exe"
    if not Path(soffice).exists():
        return False
    subprocess.run([soffice, "--headless", "--convert-to", "pdf", "--outdir", str(PDF.parent), str(PPTX)],
                   check=True, timeout=300)
    return PDF.exists()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--png", help="dossier où rendre chaque slide en PNG")
    args = ap.parse_args()
    if PDF.exists():
        PDF.unlink()
    moteur = "PowerPoint" if export_powerpoint() else ("LibreOffice" if export_libreoffice() else None)
    if not moteur:
        raise SystemExit("Ni PowerPoint ni LibreOffice : export PDF impossible.")
    print(f"PDF ({moteur}) : {PDF.relative_to(ROOT)} ({PDF.stat().st_size / 1024:.0f} Ko)")
    if args.png:
        import pymupdf
        out = Path(args.png); out.mkdir(parents=True, exist_ok=True)
        doc = pymupdf.open(PDF)
        for i, page in enumerate(doc, 1):
            page.get_pixmap(dpi=55).save(out / f"slide_{i:02d}.png")
        print(f"{doc.page_count} slides rendues dans {out}")

"""Prend une capture d'écran de chacune des 6 pages Streamlit (pour la slide 14 et le plan B de la démo).

Prérequis : API (port 8000) et Streamlit (port 8501) lancés.
Utilise Playwright avec le navigateur Microsoft Edge déjà installé (channel="msedge") : aucun téléchargement.

Usage : python scripts/capture_streamlit.py
"""
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "presentation" / "captures"
URL = "http://localhost:8501"
PAGES = [("01_tableau_de_bord", "1. Tableau de bord"), ("02_flux_streaming", "2. Flux streaming"),
         ("03_exploration", "3. Exploration"), ("04_simulateur", "4. Simulateur de prix"),
         ("05_performance", "5. Performance des modèles"), ("06_anomalies", "6. Anomalies de prix")]


def wait_render(page, extra_ms=2500):
    """Attend que Streamlit ait fini de calculer la page (plus d'indicateur 'Running')."""
    page.wait_for_load_state("networkidle")
    page.wait_for_function("() => !document.querySelector('[data-testid=\"stStatusWidget\"]')", timeout=90_000)
    page.wait_for_timeout(extra_ms)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(viewport={"width": 1600, "height": 1000}, device_scale_factor=1)
        page.goto(URL)
        page.wait_for_selector("text=Navigation", timeout=90_000)
        wait_render(page)
        for fname, label in PAGES:
            page.locator("[data-testid='stSidebar'] label").filter(has_text=label).first.click()
            wait_render(page)
            if fname == "04_simulateur":
                # Exemple de la démo : carboplatine 450 mg, princeps, injectable
                sb = page.locator("[data-testid='stSelectbox']")
                sb.nth(0).click(); page.get_by_role("option", name="INJECTABLE", exact=True).click()
                wait_render(page, 1500)
                sb.nth(2).click(); page.keyboard.type("CARBOPLATINE"); page.keyboard.press("Enter")
                sb.nth(3).click(); page.keyboard.type("FLACON"); page.keyboard.press("Enter")
                nums = page.locator("[data-testid='stNumberInput'] input")
                nums.nth(0).fill("450"); nums.nth(1).fill("1"); nums.nth(2).fill("45")
                sb.nth(4).click(); page.get_by_role("option", name="MG", exact=True).click()
                page.locator("label").filter(has_text="Princeps").first.click()
                page.get_by_role("button", name="Estimer le prix").click()
                page.wait_for_selector("text=PPV prédit", timeout=90_000)
                wait_render(page, 2000)
            page.screenshot(path=str(OUT / f"{fname}.png"), full_page=False)
            print("capture :", (OUT / f"{fname}.png").relative_to(ROOT))
        browser.close()


if __name__ == "__main__":
    main()

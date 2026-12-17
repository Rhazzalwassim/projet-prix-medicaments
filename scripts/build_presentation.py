"""Génère presentation/soutenance_prix_medicaments.pptx (16:9) avec python-pptx.

- Une idée par slide, figures existantes en grand, notes de l'orateur sur chaque slide.
- Chaque slide indique son présentateur (Omar : 1-8, Wassim : 9-15).
- Les chiffres du ML sont lus dans data/gold/model_metrics (pas de valeur recopiée à la main).
- La slide Databricks lit databricks/resultats_databricks.json s'il existe.

Usage : python scripts/build_presentation.py
"""
import json
import sys
from pathlib import Path

import pandas as pd
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Emu, Inches, Pt

ROOT = Path(__file__).resolve().parent.parent
FIG = ROOT / "rapport" / "figures"
CAP = ROOT / "presentation" / "captures"
OUT = ROOT / "presentation" / "soutenance_prix_medicaments.pptx"

BLEU = RGBColor(0x1F, 0x4E, 0x79)
BLEU2 = RGBColor(0x2A, 0x6F, 0x97)
GRIS = RGBColor(0x55, 0x5F, 0x6B)
GRIS_CLAIR = RGBColor(0xE8, 0xEE, 0xF4)
ROUGE = RGBColor(0xC4, 0x45, 0x36)
BLANC = RGBColor(0xFF, 0xFF, 0xFF)
OMAR, WASSIM = "Omar Bourezgui", "Wassim Rhazzal"

prs = Presentation()
prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
W, H = prs.slide_width, prs.slide_height
BLANK = prs.slide_layouts[6]
N_TOTAL = 15


# ---------------------------------------------------------------------------
# Briques de mise en page
# ---------------------------------------------------------------------------
def textbox(slide, x, y, w, h, text, size=18, bold=False, color=GRIS, align=PP_ALIGN.LEFT,
            anchor=MSO_ANCHOR.TOP):
    tb = slide.shapes.add_textbox(x, y, w, h)
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = anchor
    lines = text if isinstance(text, list) else [text]
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = align
        r = p.add_run()
        r.text = line
        r.font.size, r.font.bold, r.font.color.rgb = Pt(size), bold, color
        r.font.name = "Segoe UI"
    return tb


def bullets(slide, x, y, w, h, items, size=20, color=GRIS, space=10):
    tb = slide.shapes.add_textbox(x, y, w, h)
    tf = tb.text_frame
    tf.word_wrap = True
    for i, it in enumerate(items):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.space_after = Pt(space)
        bold_part, _, rest = it.partition("|")
        if rest:  # "gras|suite"
            r = p.add_run(); r.text = "▪ " + bold_part
            r.font.bold, r.font.size, r.font.color.rgb, r.font.name = True, Pt(size), BLEU, "Segoe UI"
            r = p.add_run(); r.text = rest
            r.font.size, r.font.color.rgb, r.font.name = Pt(size), color, "Segoe UI"
        else:
            r = p.add_run(); r.text = "▪ " + it
            r.font.size, r.font.color.rgb, r.font.name = Pt(size), color, "Segoe UI"
    return tb


def base(num, title, presenter, notes):
    """Slide standard : bandeau titre, présentateur, pied de page, notes."""
    s = prs.slides.add_slide(BLANK)
    bar = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, W, Inches(0.12))
    bar.fill.solid(); bar.fill.fore_color.rgb = BLEU; bar.line.fill.background()
    textbox(s, Inches(0.6), Inches(0.35), Inches(10.2), Inches(0.9), title, size=30, bold=True, color=BLEU)
    tag = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(10.95), Inches(0.42), Inches(1.95), Inches(0.42))
    tag.fill.solid(); tag.fill.fore_color.rgb = GRIS_CLAIR; tag.line.fill.background()
    tf = tag.text_frame; tf.margin_left = tf.margin_right = Inches(0.05)
    p = tf.paragraphs[0]; p.alignment = PP_ALIGN.CENTER
    r = p.add_run(); r.text = presenter.split()[0]
    r.font.size, r.font.bold, r.font.color.rgb, r.font.name = Pt(13), True, BLEU2, "Segoe UI"
    line = s.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(0.6), Inches(1.22), Inches(12.73), Inches(1.22))
    line.line.color.rgb = GRIS_CLAIR; line.line.width = Pt(1.5)
    textbox(s, Inches(0.6), Inches(7.0), Inches(9), Inches(0.35),
            "Prédiction du PPV des médicaments au Maroc · Bourezgui & Rhazzal · 18/12/2026", size=10, color=GRIS)
    textbox(s, Inches(11.7), Inches(7.0), Inches(1.0), Inches(0.35), f"{num} / {N_TOTAL}", size=10,
            color=GRIS, align=PP_ALIGN.RIGHT)
    s.notes_slide.notes_text_frame.text = f"[{presenter}]\n" + notes
    return s


def picture(slide, path, x, y, w=None, h=None, crop_left=0.0):
    """Image ajustée dans la boîte (w, h) en gardant ses proportions (crop_left : part rognée à gauche)."""
    from PIL import Image
    iw, ih = Image.open(path).size
    iw = iw * (1 - crop_left)
    if w is not None and h is not None:
        scale = min(w / iw, h / ih)
        pw, ph = int(iw * scale), int(ih * scale)
        pic = slide.shapes.add_picture(str(path), x + (w - pw) // 2, y + (h - ph) // 2, pw, ph)
        if crop_left:
            pic.crop_left = crop_left
        return pic
    return slide.shapes.add_picture(str(path), x, y, w, h)


def kpi(slide, x, y, value, label, color=BLEU, w=Inches(2.35)):
    box = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, x, y, w, Inches(1.35))
    box.fill.solid(); box.fill.fore_color.rgb = GRIS_CLAIR; box.line.fill.background()
    textbox(slide, x, y + Inches(0.1), w, Inches(0.7), value, size=30, bold=True, color=color, align=PP_ALIGN.CENTER)
    textbox(slide, x, y + Inches(0.78), w, Inches(0.5), label, size=13, color=GRIS, align=PP_ALIGN.CENTER)


def flow_box(slide, x, y, w, h, title, sub, fill=BLEU):
    b = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, x, y, w, h)
    b.fill.solid(); b.fill.fore_color.rgb = fill; b.line.fill.background()
    tf = b.text_frame; tf.word_wrap = True; tf.vertical_anchor = MSO_ANCHOR.MIDDLE
    for i, (t, sz, bd) in enumerate(((title, 15, True), (sub, 11, False))):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = PP_ALIGN.CENTER
        r = p.add_run(); r.text = t
        r.font.size, r.font.bold, r.font.color.rgb, r.font.name = Pt(sz), bd, BLANC, "Segoe UI"


def arrow(slide, x1, y1, x2, y2):
    c = slide.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, x1, y1, x2, y2)
    c.line.color.rgb = GRIS; c.line.width = Pt(2)
    c.line._get_or_add_ln().append(_arrow_head())


def _arrow_head():
    from pptx.oxml.ns import qn
    from lxml import etree
    e = etree.SubElement(etree.Element("dummy"), qn("a:tailEnd"))
    e.set("type", "triangle"); e.set("w", "med"); e.set("len", "med")
    return e


# ---------------------------------------------------------------------------
# Données
# ---------------------------------------------------------------------------
m = pd.read_parquet(ROOT / "data" / "gold" / "model_metrics")
kp = pd.read_parquet(ROOT / "data" / "gold" / "kpis").iloc[0]
syn = pd.read_parquet(ROOT / "data" / "gold" / "economie_generique_synthese").iloc[0]
an = pd.read_parquet(ROOT / "data" / "gold" / "anomalies_prix")
retenu = m[m.retenu].iloc[0]
dbx_file = ROOT / "databricks" / "resultats_databricks.json"
dbx = json.loads(dbx_file.read_text(encoding="utf-8")) if dbx_file.exists() else None
fr = lambda x, d=3: f"{x:.{d}f}".replace(".", ",")  # noqa: E731

# ---------------------------------------------------------------------------
# 1. Titre
# ---------------------------------------------------------------------------
s = prs.slides.add_slide(BLANK)
bg = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, W, H); bg.fill.solid(); bg.fill.fore_color.rgb = BLEU
bg.line.fill.background()
textbox(s, Inches(0.9), Inches(0.9), Inches(11.5), Inches(0.5), "MODULE : PROCESSUS DÉCISIONNEL BIG DATA",
        size=15, color=RGBColor(0xBF, 0xD4, 0xE6))
textbox(s, Inches(0.9), Inches(1.6), Inches(11.5), Inches(1.9),
        ["Prédiction du prix public de vente", "des médicaments au Maroc"], size=40, bold=True, color=BLANC)
textbox(s, Inches(0.9), Inches(3.55), Inches(11.5), Inches(0.6),
        "Spark Structured Streaming · Spark SQL · Spark MLlib · FastAPI · Streamlit · Databricks",
        size=17, color=RGBColor(0xBF, 0xD4, 0xE6))
textbox(s, Inches(0.9), Inches(4.75), Inches(11.5), Inches(1.6),
        ["Réalisé par : Omar Bourezgui et Wassim Rhazzal", "Encadré par : Pr. Ghizlane Bouahouat",
         "5e année IA & Data · 2026-2027 · Soutenance du 18/12/2026"], size=18, color=BLANC)
textbox(s, Inches(0.9), Inches(6.7), Inches(11.5), Inches(0.4),
        "Données : data.gov.ma/data/fr/dataset/referentiel-des-medicaments (CNOPS 2014)", size=12,
        color=RGBColor(0xBF, 0xD4, 0xE6))
textbox(s, Inches(10.4), Inches(0.9), Inches(2.4), Inches(0.4), "Présenté par : Omar", size=12,
        color=RGBColor(0xBF, 0xD4, 0xE6), align=PP_ALIGN.RIGHT)
s.notes_slide.notes_text_frame.text = (
    f"[{OMAR}]\nBonjour Madame, nous allons vous présenter notre mini-projet : prédire le prix public de vente "
    "des médicaments au Maroc à partir du référentiel publié par la CNOPS sur data.gov.ma. Je présenterai le "
    "contexte, les données, l'architecture et le traitement ; Wassim présentera le machine learning, l'application, "
    "Databricks et la conclusion. Nous terminerons par une démonstration en direct.")

# 2. Problématique ---------------------------------------------------------
s = base(2, "Problématique et intérêt décisionnel", OMAR,
         "Le prix des médicaments est fixé par l'administration et la CNOPS rembourse 70 % d'une base qui est, "
         "dans 88 % des cas, égale au prix public. Notre question : peut-on expliquer et prédire ce prix à partir des "
         "caractéristiques du produit ? Trois usages : donner un prix de référence pour un nouveau générique, chiffrer "
         "l'économie de la substitution générique et repérer les prix anormalement élevés par rapport à des produits "
         "comparables. Le livrable est donc orienté décision, pas seulement prédiction.")
textbox(s, Inches(0.6), Inches(1.5), Inches(12), Inches(0.8),
        "Peut-on expliquer et prédire le PPV à partir des caractéristiques du médicament ?", size=22, bold=True,
        color=BLEU2)
cards = [("Prix de référence", "Quel prix fixer pour un nouveau générique ?", "Ministère / commission des prix"),
         ("Substitution générique", "Où le générique fait-il économiser le plus ?", "CNOPS · assurés"),
         ("Contrôle des prix", "Quels produits sont anormalement chers ?", "CNOPS · contrôle")]
for i, (t, q, who) in enumerate(cards):
    x = Inches(0.6 + i * 4.15)
    box = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, x, Inches(2.6), Inches(3.85), Inches(3.6))
    box.fill.solid(); box.fill.fore_color.rgb = GRIS_CLAIR; box.line.fill.background()
    textbox(s, x + Inches(0.25), Inches(2.85), Inches(3.4), Inches(0.6), t, size=22, bold=True, color=BLEU)
    textbox(s, x + Inches(0.25), Inches(3.65), Inches(3.4), Inches(1.5), q, size=19, color=GRIS)
    textbox(s, x + Inches(0.25), Inches(5.45), Inches(3.4), Inches(0.6), who, size=14, color=BLEU2)

# 3. Données ---------------------------------------------------------------
s = base(3, "Données : référentiel CNOPS 2014", OMAR,
         "La source est la fiche « Référentiel des médicaments » sur data.gov.ma ; notre script interroge l'API CKAN "
         "du portail et convertit le fichier Excel en CSV pour Spark. 5 917 produits, 12 colonnes. Trois pièges : 208 "
         "produits ont un prix public nul car ils sont réservés à l'hôpital ; 692 lignes sont des doublons, le même "
         "produit avec plusieurs codes EAN ; et la base de remboursement est égale au PPV dans 88 % des cas, c'est donc "
         "une fuite de données potentielle dont Wassim reparlera.")
kpi(s, Inches(0.6), Inches(1.55), "5 917", "produits")
kpi(s, Inches(3.15), Inches(1.55), "12", "colonnes")
kpi(s, Inches(5.7), Inches(1.55), "1 134", "DCI (fichier brut)")
kpi(s, Inches(8.25), Inches(1.55), "5 → 38 480", "PPV en DH (min → max)")
bullets(s, Inches(0.6), Inches(3.3), Inches(7.4), Inches(3.4),
        ["Collecte :| API CKAN de data.gov.ma (xlsx → CSV UTF-8)",
         "208 produits hospitaliers :| PPV = 0, PH > 0 → exclus du ML, analysés à part",
         "692 doublons :| même produit, plusieurs codes EAN → dédoublonnés",
         "PRIX_BR = PPV dans 88 % des cas :| prix dérivé → fuite de données"], size=19)
tb = textbox(s, Inches(8.4), Inches(3.4), Inches(4.3), Inches(3.2),
             ["Colonnes clés", "NOM · DCI1 · DOSAGE1 · UNITE_DOSAGE1", "FORME (182) · PRESENTATION (641)",
              "PRINCEPS_GENERIQUE · TAUX_REMBOURSEMENT", "PPV (cible) · PH · PRIX_BR"], size=15, color=GRIS)
tb.text_frame.paragraphs[0].runs[0].font.bold = True
tb.text_frame.paragraphs[0].runs[0].font.color.rgb = BLEU

# 4. Architecture ------------------------------------------------------------
s = base(4, "Architecture : de l'open data à la décision", OMAR,
         "Voici la chaîne complète. Le script de collecte récupère le fichier. Un simulateur le publie par lots, "
         "Spark Structured Streaming l'ingère dans la couche bronze en Parquet. Spark SQL nettoie et construit la "
         "couche silver puis les agrégats gold. MLlib entraîne le modèle, sauvegardé comme PipelineModel. Une API "
         "FastAPI, seul processus qui utilise Spark, charge ce modèle et sert les tables ; Streamlit affiche les "
         "résultats. La même chaîne existe sur Databricks avec Delta Lake et Auto Loader.")
steps = [("Collecte", "API CKAN\ndata.gov.ma"), ("Bronze", "Structured\nStreaming"), ("Silver", "Spark SQL\nnettoyage"),
         ("Gold", "Spark SQL\nagrégats"), ("MLlib", "LR · RF · GBT\nCV 3 folds"), ("FastAPI", "SparkSession\npartagée"),
         ("Streamlit", "6 pages\ndécision")]
bw, gap, y0 = Inches(1.55), Inches(0.24), Inches(2.3)
for i, (t, sub) in enumerate(steps):
    x = Inches(0.6) + i * (bw + gap)
    flow_box(s, x, y0, bw, Inches(1.5), t, sub, fill=BLEU if i not in (5, 6) else BLEU2)
    if i < len(steps) - 1:
        arrow(s, x + bw, y0 + Inches(0.75), x + bw + gap, y0 + Inches(0.75))
bullets(s, Inches(0.6), Inches(4.3), Inches(12), Inches(2.4),
        ["Stockage local :| Parquet (bronze / silver / gold) · checkpoints par requête",
         "Modèle :| PipelineModel MLlib sauvegardé (feature engineering inclus)",
         "Bonus Databricks :| Volume Unity Catalog · Auto Loader (cloudFiles) · tables Delta · display()"], size=19)

# 5. Streaming ---------------------------------------------------------------
s = base(5, "Ingestion temps réel : Spark Structured Streaming", OMAR,
         "Le référentiel est un fichier statique : nous simulons donc un flux. Le simulateur publie 200 lignes toutes "
         "les 3 secondes, dans un ordre aléatoire et avec une écriture atomique pour que Spark ne lise jamais un "
         "fichier incomplet. Spark lit un fichier par micro-lot avec un schéma explicite et ajoute l'horodatage "
         "d'ingestion. Deux requêtes tournent en parallèle : l'écriture bronze en Parquet et un agrégat en mode "
         "complete, chacune avec son checkpoint, ce qui permet la reprise sans doublon. Nous le montrerons en démo.")
bullets(s, Inches(0.6), Inches(1.55), Inches(6.3), Inches(5),
        ["Simulateur :| 200 lignes / 3 s, ordre aléatoire (seed 42), écriture atomique",
         "readStream :| schéma explicite (12 colonnes), maxFilesPerTrigger = 1",
         "Bronze :| Parquet + ingestion_ts + source_file",
         "Agrégat continu :| mode complete, nb produits et PPV moyen par type / forme",
         "Checkpoint :| un dossier par requête → reprise sans doublon",
         "Résultat :| 30 micro-lots → 5 917 lignes en bronze"], size=18)
code = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(7.2), Inches(1.6), Inches(5.55), Inches(4.9))
code.fill.solid(); code.fill.fore_color.rgb = RGBColor(0x1E, 0x29, 0x3B); code.line.fill.background()
textbox(s, Inches(7.4), Inches(1.75), Inches(5.2), Inches(4.6), [
    "flux = (spark.readStream", "  .format(\"csv\")", "  .schema(MEDICAMENTS_SCHEMA)",
    "  .option(\"maxFilesPerTrigger\", 1)", "  .load(STREAM_INPUT))", "",
    "bronze.writeStream", "  .format(\"parquet\")", "  .option(\"checkpointLocation\", ...)", "",
    "SELECT PRINCEPS_GENERIQUE, FORME,", "       COUNT(*), SUM(PPV) ...", "GROUP BY ...  -- mode complete"],
    size=14, color=RGBColor(0xD6, 0xE4, 0xF0))
for p in s.shapes[-1].text_frame.paragraphs:
    for r in p.runs:
        r.font.name = "Consolas"

# 6. Spark SQL ---------------------------------------------------------------
s = base(6, "Prétraitement en Spark SQL : silver et gold", OMAR,
         "Tout le prétraitement est écrit en Spark SQL sur des vues temporaires. On nettoie le texte, on dédoublonne "
         "avec ROW_NUMBER, puis on extrait des variables à partir de textes libres : le dosage converti en milligrammes, "
         "le nombre d'unités et le volume lus dans la présentation avec des expressions régulières, et on regroupe les "
         "182 formes en 10 familles. Résultat : 5 057 produits exploitables et 19 tables gold pour l'interface.")
bullets(s, Inches(0.6), Inches(1.55), Inches(6.1), Inches(5),
        ["Dédoublonnage :| ROW_NUMBER() hors CODE → −692 lignes",
         "Dosage :| 1er nombre, unité, conversion en mg (G × 1000, µG / 1000)",
         "Présentation :| regexp_extract → nb d'unités, volume, conditionnement",
         "Formes :| 182 → 10 familles (CASE WHEN … RLIKE)",
         "DCI :| 1re DCI, < 5 occurrences → AUTRE",
         "Sortie :| 5 057 produits (silver) · 19 tables gold"], size=18)
code = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(7.0), Inches(1.6), Inches(5.75), Inches(4.9))
code.fill.solid(); code.fill.fore_color.rgb = RGBColor(0x1E, 0x29, 0x3B); code.line.fill.background()
textbox(s, Inches(7.2), Inches(1.75), Inches(5.4), Inches(4.6), [
    "-- nombre d'unités dans la boîte", "CAST(regexp_extract(PRESENTATION,", "  '([0-9]+) +(COMPRIME|GELULE|",
    "   SACHET|AMPOULE|FLACON...)', 1)", "  AS INT) AS nb_unites,", "",
    "-- famille de forme", "CASE WHEN FORME RLIKE 'INJECT|", "       PERFUSION' THEN 'INJECTABLE'",
    "     WHEN FORME RLIKE 'COMPRIME'", "       THEN 'COMPRIME' ... END"],
    size=14, color=RGBColor(0xD6, 0xE4, 0xF0))
for p in s.shapes[-1].text_frame.paragraphs:
    for r in p.runs:
        r.font.name = "Consolas"

# 7. Indicateurs -------------------------------------------------------------
s = base(7, "Indicateurs descriptifs (couche gold)", OMAR,
         f"Après nettoyage, 5 057 produits ont un prix public. {kp.pct_generiques:.0f} % sont des génériques et "
         f"{kp.pct_rembourses:.0f} % sont remboursés. Le prix médian est de {kp.prix_median:.0f} dirhams. À gauche, les "
         "injectables sont la famille la plus chère, tirée par l'oncologie ; à droite, la moitié des produits coûtent "
         "moins de 100 dirhams, et moins de 1 % dépassent 5 000 dirhams.")
for i, (v, l) in enumerate([(f"{int(kp.nb_produits):,}".replace(",", " "), "produits (PPV > 0)"),
                            (f"{kp.pct_generiques:.1f} %".replace(".", ","), "génériques"),
                            (f"{kp.pct_rembourses:.1f} %".replace(".", ","), "remboursés"),
                            (f"{kp.prix_median:.1f} DH".replace(".", ","), "prix médian"),
                            (f"{int(kp.nb_hospitaliers)}", "hospitaliers (PPV = 0)")]):
    kpi(s, Inches(0.6 + i * 2.5), Inches(1.45), v, l, w=Inches(2.3))
picture(s, FIG / "01_prix_par_forme.png", Inches(0.6), Inches(3.0), Inches(6.0), Inches(3.9))
picture(s, FIG / "02_distribution_prix.png", Inches(6.8), Inches(3.0), Inches(6.0), Inches(3.9))

# 8. Génériques --------------------------------------------------------------
s = base(8, "Économies avec les génériques", OMAR,
         f"Nous comparons uniquement des présentations strictement identiques : même DCI, même dosage, même forme et "
         f"même nombre d'unités. Sur {int(syn.nb_paires)} paires, le générique est moins cher dans "
         f"{syn.pct_paires_generique_moins_cher:.0f} % des cas, avec une économie médiane de "
         f"{syn.economie_mediane_pct:.0f} %. Les plus gros écarts en dirhams concernent l'oncologie et le VIH : "
         "16 600 dirhams par boîte sur l'imatinib. C'est là que la substitution rapporte le plus à la CNOPS. "
         "Je laisse maintenant la parole à Wassim pour la partie machine learning.")
picture(s, FIG / "03_economie_generique.png", Inches(0.5), Inches(1.4), Inches(7.6), Inches(5.5))
kpi(s, Inches(8.5), Inches(1.6), f"{int(syn.nb_paires)}", "présentations comparables", w=Inches(4.2))
kpi(s, Inches(8.5), Inches(3.1), f"{syn.pct_paires_generique_moins_cher:.0f} %".replace(".", ","),
    "générique moins cher", w=Inches(4.2))
kpi(s, Inches(8.5), Inches(4.6), f"{syn.economie_mediane_pct:.1f} %".replace(".", ","), "économie médiane / boîte",
    color=ROUGE, w=Inches(4.2))
textbox(s, Inches(8.5), Inches(6.1), Inches(4.2), Inches(0.7), "Imatinib : −16 599 DH par boîte", size=16,
        bold=True, color=BLEU2, align=PP_ALIGN.CENTER)

# 9. Fuite de données --------------------------------------------------------
s = base(9, "Fuite de données : pourquoi exclure PH et PRIX_BR", WASSIM,
         "Avant de modéliser, une question de méthode. La base de remboursement est égale au prix public dans 88 % des "
         "cas, et le prix hospitalier est fixé à partir du même barème. Si on les garde, le modèle obtient un R² proche "
         "de 1, mais il ne sert à rien : pour un nouveau produit, ces prix n'existent pas encore. Nous les avons donc "
         "exclus, ainsi que le code EAN et le nom commercial, qui ne sont que des identifiants. Nos performances sont "
         "plus modestes, mais honnêtes et utilisables.")
for i, (t, d, c) in enumerate([("PRIX_BR", "= PPV dans 88 % des cas\nprix dérivé de la cible", ROUGE),
                               ("PH", "même barème que le PPV\ninconnu pour un produit nouveau", ROUGE),
                               ("CODE · NOM", "identifiants\n→ apprentissage par cœur", ROUGE)]):
    x = Inches(0.6 + i * 4.15)
    box = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, x, Inches(1.6), Inches(3.85), Inches(2.3))
    box.fill.solid(); box.fill.fore_color.rgb = RGBColor(0xF8, 0xE5, 0xE2); box.line.fill.background()
    textbox(s, x, Inches(1.8), Inches(3.85), Inches(0.7), "✗ " + t, size=24, bold=True, color=c, align=PP_ALIGN.CENTER)
    textbox(s, x + Inches(0.2), Inches(2.6), Inches(3.45), Inches(1.2), d.split("\n"), size=16, color=GRIS,
            align=PP_ALIGN.CENTER)
bullets(s, Inches(0.6), Inches(4.3), Inches(12), Inches(2.5),
        ["Avec ces variables :| R² ≈ 1… mais modèle inutilisable pour un produit nouveau",
         "Features retenues :| DCI, forme, conditionnement, unité, dosage, nb d'unités, volume, générique, remboursement",
         "Cible :| log1p(PPV) (5 à 38 480 DH) → erreur relative, retour en DH par expm1"], size=19)

# 10. Modèles ---------------------------------------------------------------
s = base(10, "Comparaison des modèles MLlib", WASSIM,
         "Nous avons comparé trois modèles sur le même découpage 80/20 : régression linéaire, forêt aléatoire et "
         f"gradient boosting. Le GBT est le meilleur ; nous l'avons ensuite réglé par validation croisée à 3 folds. "
         f"Le modèle retenu atteint un R² de {fr(retenu.r2_log)} en échelle log et une erreur relative médiane de "
         f"{retenu.mape_mediane_pct:.0f} %. Point de méthode : le GBT par défaut fait légèrement mieux sur le test, "
         "mais choisir le modèle sur le jeu de test serait une fuite ; nous gardons le choix de la validation croisée.")
picture(s, FIG / "04_comparaison_modeles.png", Inches(0.5), Inches(1.4), Inches(6.2), Inches(3.0))
rows = [["Modèle", "R² log", "RMSE log", "MAE (DH)", "Err. méd."]]
for _, r in m.iterrows():
    rows.append([r.modele.replace(" (CV 3 folds)", " CV ✓" if r.retenu else " CV"), fr(r.r2_log), fr(r.rmse_log),
                 f"{r.mae_dh:.0f}", f"{r.mape_mediane_pct:.0f} %"])
tbl = s.shapes.add_table(len(rows), 5, Inches(6.9), Inches(1.55), Inches(5.9), Inches(2.6)).table
for i, row in enumerate(rows):
    for j, v in enumerate(row):
        c = tbl.cell(i, j); c.text = v
        p = c.text_frame.paragraphs[0]; p.runs[0].font.size = Pt(14); p.runs[0].font.name = "Segoe UI"
        if i == 0 or "✓" in row[0]:
            p.runs[0].font.bold = True
tbl.columns[0].width = Inches(2.1)
for j in range(1, 5):
    tbl.columns[j].width = Inches(0.95)
bullets(s, Inches(0.6), Inches(4.7), Inches(12.2), Inches(2.2),
        ["GBT :| capte les interactions DCI × forme × conditionnement",
         "Validation croisée 3 folds :| maxDepth {4, 6} × stepSize {0,05 ; 0,1} → profondeur 4",
         "Choix par la CV, pas par le test :| le test sert uniquement à l'évaluation finale"], size=18)

# 11. Réel vs prédit ----------------------------------------------------------
s = base(11, "Réel vs prédit et erreurs par segment", WASSIM,
         "À gauche, chaque point est un produit du jeu de test : on suit bien la diagonale sur l'essentiel du marché. "
         "À droite, l'erreur par tranche de prix : elle est minimale entre 50 et 100 dirhams, autour de 29 %, et "
         "augmente pour les produits très chers et les injectables, souvent des molécules uniques sans équivalent. "
         "En pratique, le modèle donne un ordre de grandeur, à un facteur 1,7 près en moyenne.")
picture(s, FIG / "05_reel_vs_predit.png", Inches(0.5), Inches(1.4), Inches(5.6), Inches(5.5))
picture(s, FIG / "07_erreur_par_tranche.png", Inches(6.3), Inches(1.5), Inches(6.5), Inches(3.6))
bullets(s, Inches(6.5), Inches(5.3), Inches(6.3), Inches(1.6),
        ["Fiable :| 20-200 DH, formes orales et locales (≈ 27-40 %)",
         "Fragile :| injectables (61 %) et produits > 500 DH"], size=17)

# 12. Importance -----------------------------------------------------------
s = base(12, "Importance des variables : ce qui fait le prix", WASSIM,
         "L'importance des variables du GBT montre que la molécule, la DCI, explique à elle seule un tiers du modèle, "
         "suivie de la forme précise et du nombre d'unités dans la boîte. Le statut générique et le dosage comptent, "
         "le taux de remboursement presque pas. Le modèle reproduit donc la logique d'une fixation administrée : "
         "on paie d'abord une molécule, sous une forme, en une quantité donnée.")
picture(s, FIG / "06_importance_variables.png", Inches(0.5), Inches(1.4), Inches(7.4), Inches(5.5))
bullets(s, Inches(8.2), Inches(1.7), Inches(4.6), Inches(5),
        ["DCI :| 35 %", "Forme détaillée :| 18 %", "Nombre d'unités :| 9 %", "Famille de forme :| 7 %",
         "Générique, dosage, unité :| 4-5 % chacun", "Remboursement :| 1 %"], size=19)

# 13. Anomalies -------------------------------------------------------------
n_comp = int((an.type_signal == "écart aux produits comparables").sum())
n_rare = len(an) - n_comp
s = base(13, "Détection d'anomalies de prix", WASSIM,
         f"Chaque produit est prédit par un modèle qui ne l'a jamais vu. On signale ceux dont le prix réel dépasse trois "
         f"fois le prix attendu, avec au moins 100 dirhams d'écart : {len(an)} produits. Nous les séparons en deux : "
         f"{n_rare} molécules rares sans comparable, où le signal reflète surtout la limite du modèle, et {n_comp} écarts "
         "à des produits comparables, qui sont les plus actionnables, par exemple EPREX ou NAVELBINE. Un signal n'est pas "
         "une preuve de prix abusif : c'est une liste de vérification.")
picture(s, FIG / "08_anomalies.png", Inches(0.5), Inches(1.4), Inches(5.8), Inches(5.5))
kpi(s, Inches(6.8), Inches(1.6), str(len(an)), "produits signalés (≥ 3× attendu, ≥ 100 DH)", w=Inches(5.9))
kpi(s, Inches(6.8), Inches(3.15), str(n_comp), "écarts à des comparables → actionnables", color=ROUGE, w=Inches(2.85))
kpi(s, Inches(9.85), Inches(3.15), str(n_rare), "molécules rares (peu de comparables)", color=GRIS, w=Inches(2.85))
bullets(s, Inches(6.8), Inches(4.8), Inches(5.9), Inches(2),
        ["Exemples :| EPREX (13 140 DH vs 797 attendus), NAVELBINE, PARAPLATINE",
         "Usage :| liste de vérification, pas une preuve"], size=16)

# 14. Application -------------------------------------------------------------
s = base(14, "Application : FastAPI (backend Spark) + Streamlit", WASSIM,
         "L'application repose sur une API FastAPI qui détient l'unique session Spark et le modèle ; Streamlit l'appelle "
         "et affiche six pages : tableau de bord, suivi du flux, exploration, simulateur de prix, performance des modèles "
         "et anomalies. Une prédiction prend environ une seconde et demie. Nous allons la montrer en direct juste après.")
titles = ["1. Tableau de bord", "2. Flux streaming", "3. Exploration", "4. Simulateur de prix",
          "5. Performance", "6. Anomalies"]
caps = sorted(CAP.glob("*.png")) if CAP.exists() else []
cw, ch = Inches(4.0), Inches(2.45)
for i, t in enumerate(titles):
    x, y = Inches(0.6) + (i % 3) * (cw + Inches(0.17)), Inches(1.45) + (i // 3) * (ch + Inches(0.32))
    if i < len(caps):
        frame = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, x, y, cw, ch)
        frame.fill.background(); frame.line.color.rgb = GRIS_CLAIR
        picture(s, caps[i], x, y, cw, ch, crop_left=0.19)  # sans la barre latérale
    textbox(s, x, y + ch, cw, Inches(0.3), t, size=12, bold=True, color=BLEU, align=PP_ALIGN.CENTER)

# 15. Databricks, limites, conclusion -----------------------------------------
if dbx and dbx.get("metriques"):
    cvd = [r for r in dbx["metriques"] if "CV" in r["modele"]][-1]
    dbx_lines = [f"Exécuté sur Free Edition (serverless) :| {dbx['bronze_lignes']} lignes bronze → "
                 f"{dbx['silver_produits']} silver, {len(dbx['tables_delta'])} tables Delta",
                 f"MLlib (Spark Connect) :| GBT CV, R² log {fr(cvd['r2_log'])} (local : {fr(retenu.r2_log)})"]
    dbx_note = (f"Le bonus Databricks a été exécuté sur la Free Edition en calcul serverless : Auto Loader ingère les "
                f"30 lots dans une table Delta bronze, Spark SQL produit les mêmes {dbx['silver_produits']} produits "
                f"en silver, et MLlib atteint un R² log de {fr(cvd['r2_log'])}, proche du local. Deux adaptations ont "
                "été nécessaires : l'environnement serverless 4, où MLlib passe par Spark Connect, et un Volume pour "
                "le cache de la validation croisée.")
else:
    dbx_lines = ["Notebook Databricks prêt : Volume UC, Auto Loader, tables Delta, MLlib"]
    dbx_note = "Le notebook Databricks reprend toute la chaîne avec Delta Lake et Auto Loader."
s = base(15, "Databricks, limites et conclusion", WASSIM,
         dbx_note + " Nos limites : des données de 2014, des prix réglementés et non de marché, pas de volumes de "
         "vente, et une forte cardinalité de la DCI. En conclusion, nous avons construit une chaîne Big Data complète, "
         "du portail open data jusqu'à des indicateurs de décision, avec un modèle honnête, sans fuite de données. "
         "Merci de votre attention, nous passons à la démonstration puis à vos questions.")
textbox(s, Inches(0.6), Inches(1.45), Inches(4), Inches(0.5), "Databricks (bonus)", size=20, bold=True, color=BLEU2)
bullets(s, Inches(0.6), Inches(2.0), Inches(6.0), Inches(2.6), dbx_lines + [
    "Auto Loader + Delta :| cloudFiles, trigger(availableNow), checkpoint dans un Volume"], size=15, space=6)
textbox(s, Inches(6.9), Inches(1.45), Inches(4), Inches(0.5), "Limites", size=20, bold=True, color=BLEU2)
bullets(s, Inches(6.9), Inches(2.0), Inches(5.9), Inches(2.4),
        ["Données de 2014, prix réglementés", "Pas de volumes de vente ni de coûts",
         "DCI : forte cardinalité (25 % en AUTRE)", "Flux simulé"], size=16)
concl = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(0.6), Inches(4.75), Inches(12.15), Inches(1.95))
concl.fill.solid(); concl.fill.fore_color.rgb = BLEU; concl.line.fill.background()
textbox(s, Inches(0.9), Inches(4.85), Inches(11.6), Inches(1.8), [
    "Conclusion",
    "Une chaîne Big Data complète, du portail open data à la décision : streaming, Spark SQL, MLlib sans fuite de "
    f"données (R² log {fr(retenu.r2_log)}), économies génériques chiffrées et {n_comp} anomalies actionnables.",
    "Perspectives : encodage cible de la DCI, données de consommation CNOPS, référentiels récents."],
    size=16, color=BLANC)
s.shapes[-1].text_frame.paragraphs[0].runs[0].font.bold = True
s.shapes[-1].text_frame.paragraphs[0].runs[0].font.size = Pt(20)

assert len(prs.slides) == N_TOTAL, len(prs.slides)
OUT.parent.mkdir(parents=True, exist_ok=True)
prs.save(OUT)
print("Présentation :", OUT.relative_to(ROOT), f"({len(prs.slides)} slides, {len(caps)} captures)")

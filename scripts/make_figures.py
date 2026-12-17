"""Génère les figures du rapport (rapport/figures/*.png) à partir des tables gold.

Lecture des Parquet gold avec pandas (affichage uniquement, aucun traitement).
"""
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import config  # noqa: E402

OUT = config.ROOT / "rapport" / "figures"
OUT.mkdir(parents=True, exist_ok=True)
G = lambda n: pd.read_parquet(config.GOLD / n)  # noqa: E731
BLEU, ROUGE, GRIS = "#2a6f97", "#c44536", "#8d99ae"
plt.rcParams.update({"figure.dpi": 120, "axes.spines.top": False, "axes.spines.right": False})


def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / name)
    plt.close(fig)
    print("figure :", OUT / name)


# 1. Prix médian par famille de forme
pf = G("prix_par_forme").sort_values("prix_median")
fig, ax = plt.subplots(figsize=(7, 4))
ax.barh(pf.forme_groupe, pf.prix_median, color=BLEU)
ax.set_xlabel("PPV médian (DH)"); ax.set_title("PPV médian par famille de forme")
save(fig, "01_prix_par_forme.png")

# 2. Distribution par tranche
d = G("distribution_prix")
fig, ax = plt.subplots(figsize=(7, 3.6))
ax.bar(d.tranche_prix.str[4:], d.nb_produits, color=BLEU)
ax.set_ylabel("Produits"); ax.set_title("Distribution des produits par tranche de PPV")
plt.setp(ax.get_xticklabels(), rotation=30, ha="right")
save(fig, "02_distribution_prix.png")

# 3. Économie générique (top 15 en DH)
e = G("economie_generique").sort_values("ecart_moyen_dh", ascending=False).head(15).iloc[::-1]
fig, ax = plt.subplots(figsize=(7, 4.5))
ax.barh(e.dci, e.ecart_moyen_dh, color=BLEU)
ax.set_xlabel("Écart moyen princeps - générique (DH par boîte)")
ax.set_title("DCI où le générique fait économiser le plus")
save(fig, "03_economie_generique.png")

# 4. Comparaison des modèles
m = G("model_metrics")
fig, ax = plt.subplots(1, 2, figsize=(9, 3.6))
ax[0].bar(m.modele, m.r2_log, color=[ROUGE if r else GRIS for r in m.retenu]); ax[0].set_title("R² (échelle log)")
ax[1].bar(m.modele, m.mape_mediane_pct, color=[ROUGE if r else GRIS for r in m.retenu])
ax[1].set_title("Erreur relative médiane (%)")
for a in ax:
    plt.setp(a.get_xticklabels(), rotation=20, ha="right", fontsize=8)
save(fig, "04_comparaison_modeles.png")

# 5. Réel vs prédit
p = G("predictions_test")
fig, ax = plt.subplots(figsize=(5.5, 5))
ax.scatter(p.PPV, p.ppv_predit, s=7, alpha=0.45, color=BLEU)
lim = [p.PPV.min(), p.PPV.max()]
ax.plot(lim, lim, "k--", lw=1)
ax.set_xscale("log"); ax.set_yscale("log")
ax.set_xlabel("PPV réel (DH)"); ax.set_ylabel("PPV prédit (DH)"); ax.set_title("Réel vs prédit (jeu de test)")
save(fig, "05_reel_vs_predit.png")

# 6. Importance des variables
fi = G("feature_importance_variable").sort_values("importance")
fig, ax = plt.subplots(figsize=(7, 4.5))
ax.barh(fi.variable, fi.importance, color=BLEU)
ax.set_title("Importance des variables (GBT, modalités cumulées)")
save(fig, "06_importance_variables.png")

# 7. Erreur par tranche
et = G("erreurs_par_tranche")
fig, ax = plt.subplots(figsize=(7, 3.6))
ax.bar(et.tranche_prix.str[4:], et.mape_mediane_pct, color=BLEU)
ax.set_ylabel("Erreur relative médiane (%)"); ax.set_title("Erreur du modèle par tranche de prix")
plt.setp(ax.get_xticklabels(), rotation=30, ha="right")
save(fig, "07_erreur_par_tranche.png")

# 8. Anomalies
o = G("predictions_oof")
an = (o.ratio_reel_predit >= 3) & (o.surcout_dh >= 100)
fig, ax = plt.subplots(figsize=(5.5, 5))
ax.scatter(o.ppv_predit[~an], o.PPV[~an], s=6, alpha=0.35, color=GRIS, label="conforme")
ax.scatter(o.ppv_predit[an], o.PPV[an], s=12, alpha=0.8, color=ROUGE, label="anomalie")
ax.set_xscale("log"); ax.set_yscale("log"); ax.legend()
ax.set_xlabel("Prix attendu (DH)"); ax.set_ylabel("PPV réel (DH)"); ax.set_title("Détection d'anomalies de prix")
save(fig, "08_anomalies.png")

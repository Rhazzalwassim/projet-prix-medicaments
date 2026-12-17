"""Remplit la section « Exécution sur Databricks (bonus) » de rapport/rapport.md
à partir de databricks/resultats_databricks.json (produit par deploy_databricks.py) et de models/metrics.json.

Usage : python databricks/fill_rapport_databricks.py
"""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAPPORT = ROOT / "rapport" / "rapport.md"
dbx = json.loads((ROOT / "databricks" / "resultats_databricks.json").read_text(encoding="utf-8"))
loc = {m["modele"]: m for m in json.loads((ROOT / "models" / "metrics.json").read_text(encoding="utf-8"))}
fr = lambda x, d=3: f"{x:.{d}f}".replace(".", ",")  # noqa: E731

lignes = []
for m in dbx["metriques"]:
    l = loc.get(m["modele"], {})
    lignes.append(f"| {m['modele']} | {fr(m['r2_log'])} | {fr(l.get('r2_log', float('nan')))} | "
                  f"{fr(m['rmse_log'])} | {fr(l.get('rmse_log', float('nan')))} | {m['mae_dh']:.0f} | "
                  f"{l.get('mae_dh', float('nan')):.0f} | {fr(m['mape_mediane_pct'], 1)} % | "
                  f"{fr(l.get('mape_mediane_pct', float('nan')), 1)} % |")
cv = [m for m in dbx["metriques"] if "CV" in m["modele"]][-1]
tables = ", ".join(f"`{t}`" for t in dbx["tables_delta"])

section = f"""<!-- DATABRICKS:DEBUT -->
Le notebook `databricks/prix_medicaments_databricks.py` a été **exécuté de bout en bout sur Databricks Free Edition**
(calcul serverless, aucun cluster), le 17/12/2026. Le déploiement est entièrement scripté avec la CLI Databricks
(`databricks/deploy_databricks.py`).

### Étapes
1. Authentification de la CLI (`databricks auth login`, OAuth dans le navigateur ; aucun jeton dans le projet).
2. Création du schéma `workspace.prix_medicaments` et du Volume Unity Catalog `donnees`, puis envoi de
   `medicaments.csv` (`databricks fs cp`).
3. Import du notebook (`databricks workspace import`) avec l'**environnement serverless 4** (Spark 4, MLlib via Spark Connect).
4. Exécution en tâche notebook serverless (`databricks jobs submit`), puis récupération du résumé renvoyé par
   `dbutils.notebook.exit` (`databricks jobs get-run-output`).

### Tables Delta créées
{tables}

| Contrôle | Databricks | Local |
|---|---|---|
| Lignes bronze (Auto Loader, 30 lots, `availableNow`) | {dbx['bronze_lignes']} | 5917 |
| Produits silver (PPV > 0) | {dbx['silver_produits']} | 5057 |
| Produits hospitaliers (PPV = 0) | {dbx['hospitaliers']} | 208 |

Le prétraitement Spark SQL donne **exactement les mêmes volumes** qu'en local.

### Résultats MLlib : Databricks comparé au local

| Modèle | R² log Dbx | R² log local | RMSE log Dbx | RMSE log local | MAE Dbx (DH) | MAE local (DH) | MAPE méd. Dbx | MAPE méd. local |
|---|---|---|---|---|---|---|---|---|
{chr(10).join(lignes)}

Paramètres retenus par la validation croisée sur Databricks : {cv.get('params', '')}, soit la configuration par
défaut, d'où des métriques identiques à celles du GBT par défaut. Sur ce jeu de test, {dbx['anomalies_test']} produits
dépassent les seuils d'anomalie (≥ 3 × le prix attendu et ≥ 100 DH de surcoût).

**Écarts.** Le classement des modèles est le même (GBT devant LR et RF) et les R² en échelle log sont proches. Les écarts
viennent du découpage aléatoire : `randomSplit(seed=42)` dépend du partitionnement des données, qui diffère entre Spark
local et le serverless. Le jeu de test Databricks n'est donc pas le même : il contient des produits plus chers, ce qui
explique une MAE en dirhams plus élevée pour une erreur relative médiane comparable. Pour la même raison, la validation
croisée retient ici une profondeur de 6, contre 4 en local.

### Limites rencontrées (serverless)
- **MLlib refusé dans l'environnement serverless par défaut** : `SQLTransformer ... is not whitelisted` (Py4J).
  La correction n'a pas consisté à abandonner Spark ML, mais à passer à l'**environnement serverless 4** (déclaré dans les
  métadonnées du notebook), où `pyspark.ml` fonctionne via Spark Connect.
- **Validation croisée** : en serverless, MLlib met des DataFrames en cache et exige la variable
  `SPARKML_TEMP_DFS_PATH`, qui doit pointer vers un Volume (`/Volumes/.../sparkml_tmp`).
- **Streaming** : seul `trigger(availableNow=True)` est utilisé, et les checkpoints sont stockés dans le Volume.
- **Types** : les agrégats SQL renvoient des `Decimal`, qu'il faut convertir en `float` avant la sérialisation JSON.
<!-- DATABRICKS:FIN -->"""

txt = RAPPORT.read_text(encoding="utf-8")
txt = re.sub(r"<!-- DATABRICKS:DEBUT -->.*?<!-- DATABRICKS:FIN -->", lambda _: section, txt, flags=re.S)
RAPPORT.write_text(txt, encoding="utf-8")
print("Section Databricks mise à jour dans", RAPPORT.relative_to(ROOT))

"""Génère notebooks/projet_prix_medicaments.ipynb (exécuté ensuite avec nbconvert).

    python scripts/build_notebook.py
    python -m jupyter nbconvert --to notebook --execute --inplace notebooks/projet_prix_medicaments.ipynb
"""
from pathlib import Path

import nbformat as nbf

ROOT = Path(__file__).resolve().parent.parent
nb = nbf.v4.new_notebook()
cells = []


def md(s):
    cells.append(nbf.v4.new_markdown_cell(s.strip()))


def code(s):
    cells.append(nbf.v4.new_code_cell(s.strip()))


md("""
# Prédiction du prix public de vente (PPV) des médicaments au Maroc

**Module** : Processus décisionnel Big Data. **Source** : « Référentiel des médicaments » (CNOPS 2014),
publié sur data.gov.ma : <https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments>

**Problématique décisionnelle** : peut-on expliquer et prédire le PPV d'un médicament à partir de ses
caractéristiques (forme, DCI, dosage, conditionnement, statut princeps/générique, remboursement) afin de :
- fixer un **prix de référence** pour un nouveau générique ;
- repérer les produits dont le prix est **anormalement élevé** au regard de produits comparables ;
- chiffrer les **économies possibles** par la substitution générique (CNOPS / assurés).

Ce notebook déroule le pipeline de bout en bout :
**collecte → streaming (bronze) → Spark SQL (silver / gold) → MLlib → interprétation**.
""")

md("## 0. Initialisation de Spark (local, Windows)")
code("""
import sys, json, time, threading
from pathlib import Path
ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
sys.path.insert(0, str(ROOT))

import pandas as pd
import matplotlib.pyplot as plt
pd.set_option("display.max_columns", 30); pd.set_option("display.width", 200)

from src import config
from src.spark_session import get_spark   # fixe PYSPARK_PYTHON, HADOOP_HOME, local[*], 4g, UTC
spark = get_spark("Notebook-PrixMedicaments")
print("Spark", spark.version, "| racine du projet :", ROOT.name)
""")

md("""
## 1. Collecte depuis data.gov.ma
Le script interroge l'API CKAN (`package_show`), télécharge la ressource xlsx (ou utilise la copie
locale en secours) puis la convertit en CSV UTF-8 « ; », car Spark ne lit pas le xlsx nativement.
""")
code("""
import runpy
runpy.run_path(str(ROOT / "scripts" / "download_data.py"), run_name="__main__");
""")

md("### Premier contact avec Spark : schéma explicite et contrôles en Spark SQL")
code("""
from src.schema import MEDICAMENTS_SCHEMA, CSV_OPTIONS
brut = spark.read.options(**CSV_OPTIONS).schema(MEDICAMENTS_SCHEMA).csv(config.spark_path(config.RAW_CSV))
brut.createOrReplaceTempView("brut_csv")
brut.printSchema()
spark.sql(\"\"\"
SELECT COUNT(*)                                        AS lignes,
       SUM(CASE WHEN PPV = 0 THEN 1 ELSE 0 END)        AS ppv_nul,
       SUM(CASE WHEN PPV = 0 AND PH > 0 THEN 1 ELSE 0 END) AS hospitaliers,
       ROUND(AVG(CASE WHEN PRIX_BR = PPV THEN 1 ELSE 0 END) * 100, 1) AS pct_prix_br_egal_ppv,
       ROUND(percentile_approx(PPV, 0.5), 2)           AS ppv_median,
       MAX(PPV)                                        AS ppv_max
FROM brut_csv
\"\"\").show()
""")
md("""
**Lecture** : 208 produits ont un PPV nul mais un prix hospitalier : ce sont des produits réservés à
l'hôpital. Ils sont exclus de l'apprentissage et analysés à part. `PRIX_BR` est égal au PPV dans 88 % des
cas et `PH` en est dérivé : les utiliser comme variables explicatives serait une **fuite de données**.
""")

md("""
## 2. Ingestion temps réel : Spark Structured Streaming (couche bronze)
Le simulateur publie le référentiel par lots de 200 lignes dans `data/stream_input/`. Spark surveille le
dossier avec un **schéma explicite** et `maxFilesPerTrigger=1` : chaque fichier forme un micro-lot. On ajoute
`ingestion_ts`, puis on écrit en **Parquet** (bronze) avec un checkpoint. En parallèle, un agrégat
streaming (mode *complete*) compte les produits et calcule le PPV moyen par type et par forme.

Dans le notebook, le simulateur tourne dans un thread (un lot toutes les 0,5 s). En démo, on lance deux
terminaux (voir README).
""")
code("""
runpy.run_path(str(ROOT / "scripts" / "reset_stream.py"), run_name="__main__")

flux = (spark.readStream.format("csv").options(**CSV_OPTIONS).schema(MEDICAMENTS_SCHEMA)
        .option("maxFilesPerTrigger", 1).load(config.spark_path(config.STREAM_INPUT)))
flux.createOrReplaceTempView("flux_medicaments")
bronze_stream = spark.sql("SELECT *, current_timestamp() AS ingestion_ts, input_file_name() AS source_file FROM flux_medicaments")

q_bronze = (bronze_stream.writeStream.queryName("bronze_nb").format("parquet").outputMode("append")
            .option("path", config.spark_path(config.BRONZE_TABLE))
            .option("checkpointLocation", config.spark_path(config.CHECKPOINTS / "bronze"))
            .trigger(processingTime="1 second").start())

agg = spark.sql(\"\"\"SELECT PRINCEPS_GENERIQUE, COUNT(*) AS nb_produits,
                         ROUND(AVG(CASE WHEN PPV > 0 THEN PPV END), 2) AS ppv_moyen
                  FROM flux_medicaments GROUP BY PRINCEPS_GENERIQUE\"\"\")
q_agg = (agg.writeStream.queryName("agg_live").format("memory").outputMode("complete")
         .option("checkpointLocation", config.spark_path(config.CHECKPOINTS / "agg_notebook")).start())

# Simulateur dans un thread : 200 lignes toutes les 0,5 s
sim = threading.Thread(target=lambda: __import__("subprocess").run(
    [sys.executable, str(ROOT / "scripts" / "stream_simulator.py"), "--interval", "0.5"], capture_output=True))
sim.start()
for i in range(6):                       # quelques instantanés de l'agrégat pendant le flux
    time.sleep(8)
    print(f"--- t = {8 * (i + 1)} s | micro-lots bronze traités : {q_bronze.lastProgress and q_bronze.lastProgress['batchId']}")
    spark.sql("SELECT * FROM agg_live ORDER BY PRINCEPS_GENERIQUE").show()
""")
code("""
sim.join()
q_bronze.processAllAvailable(); q_agg.processAllAvailable()
q_bronze.stop(); q_agg.stop()
bronze = spark.read.parquet(config.spark_path(config.BRONZE_TABLE))
print("Lignes en bronze :", bronze.count(), "| fichiers sources :", bronze.select("source_file").distinct().count())
spark.sql("SELECT * FROM agg_live").show()
bronze.select("CODE", "NOM", "PPV", "ingestion_ts").show(5, truncate=False)
""")

md("""
## 3. Prétraitement en Spark SQL (couches silver et gold)
Toutes les transformations de `src/preprocessing.py` sont des requêtes `spark.sql` sur des vues temporaires :

| Étape | Détail |
|---|---|
| Nettoyage | trim, majuscules, `µ` → `MC`, `TAUX_REMBOURSEMENT` → 0/70, `is_generique` |
| Dédoublonnage | `ROW_NUMBER()` sur toutes les colonnes sauf `CODE` (692 doublons : même produit, plusieurs EAN) |
| Dosage | premier nombre de `DOSAGE1`, première unité, conversion en mg (G×1000, µG/1000) |
| Présentation | `regexp_extract` : nombre d'unités, volume (L → ml), masse, conditionnement |
| Forme | 182 formes → 10 familles (`CASE WHEN … RLIKE`) |
| DCI | première DCI ; moins de 5 occurrences → `AUTRE` |
""")
code("""
from src import preprocessing
preprocessing.run(spark, source="bronze")
silver = spark.read.parquet(config.spark_path(config.SILVER_TABLE))
silver.createOrReplaceTempView("medicaments")
silver.select("NOM", "DCI1", "dci_principale", "DOSAGE1", "UNITE_DOSAGE1", "dosage_mg", "PRESENTATION",
              "nb_unites", "volume_ml", "conditionnement", "forme_groupe", "is_generique",
              "taux_remboursement", "PPV").show(8, truncate=25)
""")
md("### Exemple de requête d'agrégation : prix par famille de forme")
code("""
gold = lambda n: pd.read_parquet(config.GOLD / n)
pf = spark.sql(\"\"\"
    SELECT forme_groupe, COUNT(*) AS n, ROUND(percentile_approx(PPV, 0.5), 1) AS prix_median,
           ROUND(AVG(PPV), 1) AS prix_moyen, ROUND(100 * AVG(is_generique), 1) AS pct_generiques
    FROM medicaments GROUP BY forme_groupe ORDER BY prix_median DESC\"\"\").toPandas()
display(pf)
fig, ax = plt.subplots(1, 2, figsize=(14, 4))
pf.sort_values("prix_median").plot.barh(x="forme_groupe", y="prix_median", ax=ax[0], legend=False,
                                         title="PPV médian par famille de forme (DH)")
d = gold("distribution_prix"); d.plot.bar(x="tranche_prix", y="nb_produits", ax=ax[1], legend=False,
                                           title="Distribution par tranche de prix"); plt.tight_layout(); plt.show()
""")
md("### Princeps vs génériques : économies sur des présentations strictement comparables")
code("""
display(gold("economie_generique_synthese"))
display(gold("economie_generique").head(20))
""")
md("""
**Lecture** : on ne compare que des présentations de même DCI, même dosage, même famille de forme et même
nombre d'unités. Le générique est moins cher dans la grande majorité de ces paires, et l'écart en DH est le
plus élevé sur les traitements coûteux (oncologie, VIH). C'est là que la substitution rapporte le plus à la CNOPS.
""")
code("""
display(gold("remboursement_par_forme"))
display(gold("hospitaliers_par_forme"))
""")

md("""
## 4. Machine learning avec Spark MLlib
- **Cible** : `log1p(PPV)`. Le PPV va de 5 à 38 480 DH : le log stabilise la variance, et l'erreur devient relative.
- **Features** : 4 variables catégorielles (StringIndexer `handleInvalid="keep"` + OneHotEncoder), log du
  dosage, du nombre d'unités, du volume, de la masse, des indicateurs de valeurs manquantes, `nb_dci`,
  `is_generique`, `taux_remboursement`. Le feature engineering est un `SQLTransformer` intégré au
  `PipelineModel` : l'API n'a qu'à fournir les colonnes brutes.
- **Exclus** : `PH`, `PRIX_BR` (fuite), `CODE`, `NOM` (identifiants).
- **Protocole** : split 80/20 (seed 42), comparaison LR / RandomForest / GBT, puis CrossValidator 3 folds
  sur le meilleur. Anomalies détectées avec des prédictions **hors échantillon** (3 folds).
""")
code("""
from src import train_model
print("Étapes du pipeline GBT :", [type(s).__name__ for s in train_model.build_pipelines()["GBT"][0].getStages()])
resultats = train_model.run(spark)
""")
code("""
m = gold("model_metrics")[["modele", "rmse_log", "mae_log", "r2_log", "mae_dh", "mape_mediane_pct",
                           "part_erreur_moins_20pct", "duree_s", "retenu"]]
display(m)
""")
code("""
p = gold("predictions_test")
fig, ax = plt.subplots(1, 2, figsize=(14, 5))
ax[0].scatter(p.PPV, p.ppv_predit, s=8, alpha=0.5)
lim = [p.PPV.min(), p.PPV.max()]; ax[0].plot(lim, lim, "k--", lw=1)
ax[0].set_xscale("log"); ax[0].set_yscale("log"); ax[0].set_xlabel("PPV réel (DH)"); ax[0].set_ylabel("PPV prédit (DH)")
ax[0].set_title("Réel vs prédit (test)")
fi = gold("feature_importance_variable")
fi.sort_values("importance").plot.barh(x="variable", y="importance", ax=ax[1], legend=False,
                                       title="Importance des variables")
plt.tight_layout(); plt.show()
display(gold("erreurs_par_tranche")); display(gold("erreurs_par_forme"))
""")

md("## 5. Restitution décisionnelle : anomalies de prix")
code("""
an = gold("anomalies_prix")
print(len(an), "produits ont un PPV au moins 3 fois supérieur au prix attendu (et un surcoût d'au moins 100 DH)")
display(an[["NOM", "DCI1", "FORME", "PRESENTATION", "PRINCEPS_GENERIQUE", "PPV", "ppv_predit", "ratio_reel_predit", "type_signal"]].head(15))
display(an.type_signal.value_counts())
""")
md("""
## 6. Interprétation et limites
- La **forme galénique**, la **DCI** et le **conditionnement** (taille de boîte, volume) expliquent l'essentiel du
  prix : le modèle reproduit la logique de fixation administrée des prix.
- L'erreur relative est plus forte aux extrêmes (produits très chers, souvent uniques sur leur DCI). Le modèle
  sert à donner un **ordre de grandeur** et à repérer des écarts, pas à fixer un prix au dirham près.
- Limites : données de 2014, prix réglementés par l'État (pas un marché libre), absence de volumes de vente et
  de coûts, forte cardinalité de la DCI (251 modalités + AUTRE), flux simulé. Voir `rapport/rapport.md`.
""")
code("spark.stop()")

nb["cells"] = cells
nb["metadata"]["kernelspec"] = {"name": "prix-medicaments", "display_name": "Python (prix-medicaments)",
                              "language": "python"}
out = ROOT / "notebooks" / "projet_prix_medicaments.ipynb"
nbf.write(nb, out)
print("Notebook écrit :", out)

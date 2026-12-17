# Databricks notebook source
# MAGIC %md
# MAGIC # Prédiction du prix public de vente (PPV) des médicaments au Maroc — version Databricks
# MAGIC
# MAGIC **Source** : « Référentiel des médicaments » (CNOPS 2014), [data.gov.ma](https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments)
# MAGIC
# MAGIC Architecture médaillon en **Delta Lake** :
# MAGIC
# MAGIC | Couche | Contenu | Technologie |
# MAGIC |---|---|---|
# MAGIC | Landing | lots CSV publiés progressivement dans un Volume | simulateur Python |
# MAGIC | Bronze | lignes brutes + `ingestion_ts` | **Auto Loader** (`cloudFiles`) → table Delta |
# MAGIC | Silver | nettoyage, features, dédoublonnage | Spark SQL → table Delta |
# MAGIC | Gold | agrégats décisionnels | Spark SQL → tables Delta |
# MAGIC | ML | régression log1p(PPV) | MLlib (LR, RF, GBT + CrossValidator) |
# MAGIC
# MAGIC **Pré-requis** : importer `medicaments.csv` (produit par `scripts/download_data.py`) dans un Volume Unity Catalog
# MAGIC (voir `databricks/README_databricks.md`).

# COMMAND ----------

# Paramètres : adaptez le catalogue / schéma / volume si besoin
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "prix_medicaments")
dbutils.widgets.text("volume", "donnees")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("volume")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

BASE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
RAW_CSV = f"{BASE}/medicaments.csv"          # fichier importé
LANDING = f"{BASE}/stream_input"              # dossier surveillé par Auto Loader
CHECKPOINTS = f"{BASE}/checkpoints"
print("Volume :", BASE)
display(dbutils.fs.ls(BASE))

# COMMAND ----------

# MAGIC %md ## 0. (Optionnel) Collecte via l'API CKAN de data.gov.ma
# MAGIC Si le cluster a accès à Internet, on peut télécharger directement le xlsx et le convertir en CSV.
# MAGIC Sinon, importez `medicaments.csv` manuellement dans le Volume.

# COMMAND ----------

import os
if not os.path.exists(RAW_CSV):
    try:
        import requests, pandas as pd, io
        meta = requests.get("https://data.gov.ma/data/api/3/action/package_show?id=referentiel-des-medicaments",
                            timeout=20).json()
        url = [r["url"] for r in meta["result"]["resources"] if r["url"].lower().endswith(".xlsx")][0]
        xlsx = requests.get(url, timeout=60).content
        pd.read_excel(io.BytesIO(xlsx)).to_csv(RAW_CSV, sep=";", index=False, encoding="utf-8")
        print("Téléchargé depuis data.gov.ma :", url)
    except Exception as e:
        print("Téléchargement impossible, importez medicaments.csv dans le Volume :", e)
print(os.path.exists(RAW_CSV))

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

SCHEMA_MED = StructType([
    StructField("CODE", LongType()), StructField("NOM", StringType()), StructField("DCI1", StringType()),
    StructField("DOSAGE1", StringType()), StructField("UNITE_DOSAGE1", StringType()),
    StructField("FORME", StringType()), StructField("PRESENTATION", StringType()),
    StructField("PPV", DoubleType()), StructField("PH", DoubleType()), StructField("PRIX_BR", DoubleType()),
    StructField("PRINCEPS_GENERIQUE", StringType()), StructField("TAUX_REMBOURSEMENT", StringType()),
])

# COMMAND ----------

# MAGIC %md ## 1. Flux simulé : publication de lots dans le Volume
# MAGIC 200 lignes par fichier, ordre aléatoire (seed 42). Sur Databricks on publie tous les lots d'un coup ;
# MAGIC Auto Loader les consomme ensuite un par un (`cloudFiles.maxFilesPerTrigger = 1`).

# COMMAND ----------

import pandas as pd
dbutils.fs.rm(LANDING, True)
dbutils.fs.rm(CHECKPOINTS, True)
os.makedirs(LANDING, exist_ok=True)
pdf = pd.read_csv(RAW_CSV, sep=";", dtype=str, keep_default_na=False).sample(frac=1, random_state=42)
for i in range(0, len(pdf), 200):
    pdf.iloc[i:i + 200].to_csv(f"{LANDING}/lot_{i // 200 + 1:04d}.csv", sep=";", index=False)
print(len(os.listdir(LANDING)), "lots publiés")

# COMMAND ----------

# MAGIC %md ## 2. Bronze : Auto Loader (`cloudFiles`) → table Delta

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS bronze_medicaments")
bronze_stream = (spark.readStream.format("cloudFiles")
                 .option("cloudFiles.format", "csv")
                 .option("cloudFiles.maxFilesPerTrigger", 1)
                 .option("header", "true").option("sep", ";")
                 .schema(SCHEMA_MED)
                 .load(LANDING)
                 .selectExpr("*", "current_timestamp() AS ingestion_ts", "_metadata.file_path AS source_file"))

q = (bronze_stream.writeStream
     .option("checkpointLocation", f"{CHECKPOINTS}/bronze")
     .trigger(availableNow=True)          # Free Edition : clusters serverless -> availableNow
     .toTable("bronze_medicaments"))
q.awaitTermination()
display(spark.sql("SELECT COUNT(*) AS lignes, COUNT(DISTINCT source_file) AS fichiers FROM bronze_medicaments"))

# COMMAND ----------

# MAGIC %md ### Agrégat streaming (lecture en flux de la table bronze Delta)

# COMMAND ----------

from pyspark.sql import functions as F
spark.sql("DROP TABLE IF EXISTS stream_agg_pg_forme")
agg = (spark.readStream.table("bronze_medicaments")
       .groupBy("PRINCEPS_GENERIQUE", "FORME")
       .agg(F.count("*").alias("nb_produits"),
            F.round(F.avg(F.when(F.col("PPV") > 0, F.col("PPV"))), 2).alias("ppv_moyen")))
(agg.writeStream.outputMode("complete")
 .option("checkpointLocation", f"{CHECKPOINTS}/agg_pg_forme")
 .trigger(availableNow=True).toTable("stream_agg_pg_forme").awaitTermination())
display(spark.sql("""SELECT PRINCEPS_GENERIQUE, SUM(nb_produits) nb_produits FROM stream_agg_pg_forme
                     GROUP BY 1"""))
display(spark.sql("SELECT * FROM stream_agg_pg_forme ORDER BY nb_produits DESC LIMIT 15"))

# COMMAND ----------

# MAGIC %md ## 3. Silver : nettoyage et features en Spark SQL
# MAGIC Mêmes règles qu'en local (`src/preprocessing.py`).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW nettoye AS
# MAGIC SELECT CODE, upper(trim(NOM)) AS NOM, upper(regexp_replace(trim(DCI1), ' +', ' ')) AS DCI1,
# MAGIC        nullif(trim(DOSAGE1), '') AS DOSAGE1,
# MAGIC        nullif(upper(regexp_replace(trim(UNITE_DOSAGE1), '[µμ]', 'MC')), '') AS UNITE_DOSAGE1,
# MAGIC        upper(trim(FORME)) AS FORME, upper(regexp_replace(trim(PRESENTATION), ',', '.')) AS PRESENTATION,
# MAGIC        PPV, PH, PRIX_BR, upper(trim(PRINCEPS_GENERIQUE)) AS PRINCEPS_GENERIQUE,
# MAGIC        upper(trim(TAUX_REMBOURSEMENT)) AS TAUX_REMBOURSEMENT_TXT
# MAGIC FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY CODE ORDER BY ingestion_ts) rn FROM bronze_medicaments) WHERE rn = 1;
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW dedup AS
# MAGIC SELECT * EXCEPT (rn) FROM (
# MAGIC   SELECT *, ROW_NUMBER() OVER (PARTITION BY NOM, DCI1, DOSAGE1, UNITE_DOSAGE1, FORME, PRESENTATION,
# MAGIC          PPV, PH, PRIX_BR, PRINCEPS_GENERIQUE, TAUX_REMBOURSEMENT_TXT ORDER BY CODE) rn FROM nettoye) WHERE rn = 1;
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW features AS
# MAGIC SELECT *, CASE unite_brute WHEN 'MG' THEN dosage_principal WHEN 'G' THEN dosage_principal * 1000
# MAGIC                            WHEN 'MCG' THEN dosage_principal / 1000 END AS dosage_mg
# MAGIC FROM (
# MAGIC SELECT *,
# MAGIC   CAST(regexp_extract(TAUX_REMBOURSEMENT_TXT, '([0-9]+)', 1) AS INT) AS taux_remboursement,
# MAGIC   CASE WHEN PRINCEPS_GENERIQUE = 'G' THEN 1 ELSE 0 END AS is_generique,
# MAGIC   length(DCI1) - length(replace(DCI1, '/', '')) + 1 AS nb_dci,
# MAGIC   trim(split(DCI1, '/')[0]) AS dci_premiere,
# MAGIC   CAST(nullif(regexp_extract(replace(DOSAGE1, ',', '.'), '([0-9]*[.]?[0-9]+)', 1), '') AS DOUBLE) AS dosage_principal,
# MAGIC   coalesce(nullif(trim(split(UNITE_DOSAGE1, '/')[0]), ''), 'INCONNUE') AS unite_brute,
# MAGIC   CAST(nullif(regexp_extract(PRESENTATION, '([0-9]+) +(COMPRIME|GELULE|SACHET|AMPOULE|FLACON|SUPPOSITOIRE|CAPSULE|SERINGUE|DOSE|CARTOUCHE|OVULE|STYLO|POCHE|RECIPIENT|DISPOSITIF|PATCH|UNIDOSE|DRAGEE|PASTILLE|LYOPHILISAT|TUBE|COMPRESSE|STICK|INJECTEUR|BLISTER|GLOBULE|IMPLANT|TAMPON|POT|KIT)', 1), '') AS INT) AS nb_unites,
# MAGIC   CASE regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(ML|L)( |$)', 2)
# MAGIC        WHEN 'ML' THEN CAST(regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(ML|L)( |$)', 1) AS DOUBLE)
# MAGIC        WHEN 'L'  THEN CAST(regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(ML|L)( |$)', 1) AS DOUBLE) * 1000 END AS volume_ml,
# MAGIC   CASE regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(G|KG)( |$)', 2)
# MAGIC        WHEN 'G'  THEN CAST(regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(G|KG)( |$)', 1) AS DOUBLE)
# MAGIC        WHEN 'KG' THEN CAST(regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(G|KG)( |$)', 1) AS DOUBLE) * 1000 END AS masse_g,
# MAGIC   coalesce(nullif(regexp_extract(PRESENTATION, '^[0-9]+ +([A-Z]+)', 1), ''), 'AUTRE') AS conditionnement_brut,
# MAGIC   CASE
# MAGIC     WHEN FORME RLIKE 'COLLYRE|OPHTALM|OCCULAIRE' THEN 'COLLYRE'
# MAGIC     WHEN FORME RLIKE 'INHAL|NEBULIS|PULVERISATION|NASAL|GAZ' THEN 'INHALATION'
# MAGIC     WHEN FORME RLIKE 'INJECT|PERFUSION|PARENTERAL|SOLUTE|DIALYSE|HEMODIALYSE|IV$|I\\.M\\.|IMPLANT|INTRAVESICAL' THEN 'INJECTABLE'
# MAGIC     WHEN FORME RLIKE 'SUPPOSITOIRE|OVULE|RECTAL|VAGINAL|GYNECOLOG|INTRA-UT' THEN 'SUPPOSITOIRE_OVULE'
# MAGIC     WHEN FORME RLIKE 'COMPRIME|DRAGEE|PASTILLE' THEN 'COMPRIME'
# MAGIC     WHEN FORME RLIKE 'GELULE|CAPSULE' THEN 'GELULE'
# MAGIC     WHEN FORME RLIKE 'POUDRE|GRANULE|LYOPHILISAT' THEN 'POUDRE'
# MAGIC     WHEN FORME RLIKE 'BUVABLE|SIROP|ORAL|GOUTTE|BUCCAL|BAIN DE BOUCHE|COLLUTOIRE|GLOBULE|BOULETTE' THEN 'BUVABLE'
# MAGIC     WHEN FORME RLIKE 'CREME|POMMADE|GEL|LOTION|PATE|EMULSION|APPLICATION|SHAMPOOING|MOUSSE|DENTI|TRANSDERM|PANSEMENT|COMPRESSE|AURICUL|DENTAIRE' THEN 'CREME_POMMADE'
# MAGIC     ELSE 'AUTRE' END AS forme_groupe
# MAGIC FROM dedup);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE silver_medicaments_all AS
# MAGIC SELECT f.*,
# MAGIC   CASE WHEN coalesce(d.n, 0) >= 5  THEN f.dci_premiere ELSE 'AUTRE' END AS dci_principale,
# MAGIC   CASE WHEN coalesce(u.n, 0) >= 10 THEN f.unite_brute ELSE 'AUTRE' END AS unite_principale,
# MAGIC   CASE WHEN coalesce(c.n, 0) >= 10 THEN f.conditionnement_brut ELSE 'AUTRE' END AS conditionnement,
# MAGIC   CASE WHEN coalesce(fo.n, 0) >= 10 THEN f.FORME ELSE f.forme_groupe END AS forme_detail,
# MAGIC   CASE WHEN PPV < 20 THEN '01. < 20 DH' WHEN PPV < 50 THEN '02. 20-50 DH' WHEN PPV < 100 THEN '03. 50-100 DH'
# MAGIC        WHEN PPV < 200 THEN '04. 100-200 DH' WHEN PPV < 500 THEN '05. 200-500 DH'
# MAGIC        WHEN PPV < 1000 THEN '06. 500-1000 DH' WHEN PPV < 5000 THEN '07. 1000-5000 DH' ELSE '08. > 5000 DH' END AS tranche_prix
# MAGIC FROM features f
# MAGIC LEFT JOIN (SELECT dci_premiere, COUNT(*) n FROM features WHERE PPV > 0 GROUP BY 1) d USING (dci_premiere)
# MAGIC LEFT JOIN (SELECT unite_brute, COUNT(*) n FROM features WHERE PPV > 0 GROUP BY 1) u USING (unite_brute)
# MAGIC LEFT JOIN (SELECT conditionnement_brut, COUNT(*) n FROM features WHERE PPV > 0 GROUP BY 1) c USING (conditionnement_brut)
# MAGIC LEFT JOIN (SELECT FORME, COUNT(*) n FROM features WHERE PPV > 0 GROUP BY 1) fo USING (FORME);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE silver_medicaments AS SELECT * FROM silver_medicaments_all WHERE PPV > 0;
# MAGIC SELECT COUNT(*) AS produits_silver FROM silver_medicaments;

# COMMAND ----------

# MAGIC %md ## 4. Gold : agrégats décisionnels (tables Delta)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_prix_par_forme AS
# MAGIC SELECT forme_groupe, COUNT(*) nb_produits, ROUND(AVG(PPV), 2) prix_moyen,
# MAGIC        ROUND(percentile_approx(PPV, 0.5), 2) prix_median, ROUND(100 * AVG(is_generique), 1) pct_generiques
# MAGIC FROM silver_medicaments GROUP BY forme_groupe;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE gold_economie_generique AS
# MAGIC WITH paires AS (
# MAGIC   SELECT DCI1, DOSAGE1, forme_groupe, coalesce(nb_unites, -1) nb_u,
# MAGIC          AVG(CASE WHEN PRINCEPS_GENERIQUE = 'P' THEN PPV END) ppv_princeps,
# MAGIC          AVG(CASE WHEN PRINCEPS_GENERIQUE = 'G' THEN PPV END) ppv_generique
# MAGIC   FROM silver_medicaments WHERE DCI1 NOT IN ('MULTIPLE', 'ASSOCIATION')
# MAGIC   GROUP BY 1, 2, 3, 4 HAVING ppv_princeps IS NOT NULL AND ppv_generique IS NOT NULL)
# MAGIC SELECT DCI1 dci, COUNT(*) nb_presentations, ROUND(AVG(ppv_princeps - ppv_generique), 2) ecart_moyen_dh,
# MAGIC        ROUND(100 * AVG((ppv_princeps - ppv_generique) / ppv_princeps), 1) economie_pct
# MAGIC FROM paires GROUP BY DCI1;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE gold_produits_hospitaliers AS
# MAGIC SELECT CODE, NOM, DCI1, FORME, PRESENTATION, PH FROM nettoye WHERE PPV = 0;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE gold_remboursement_par_forme AS
# MAGIC SELECT forme_groupe, COUNT(*) nb_produits,
# MAGIC        ROUND(100 * AVG(CASE WHEN taux_remboursement > 0 THEN 1 ELSE 0 END), 1) pct_rembourses
# MAGIC FROM silver_medicaments GROUP BY forme_groupe;
# MAGIC
# MAGIC SELECT * FROM gold_prix_par_forme ORDER BY prix_median DESC;

# COMMAND ----------

# MAGIC %sql SELECT * FROM gold_economie_generique ORDER BY ecart_moyen_dh DESC LIMIT 20

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT tranche_prix, COUNT(*) nb_produits FROM silver_medicaments GROUP BY 1 ORDER BY 1

# COMMAND ----------

# MAGIC %md ## 5. MLlib : régression de log1p(PPV)
# MAGIC Features sans fuite : **PH et PRIX_BR exclus** (prix dérivés du PPV), CODE et NOM exclus (identifiants).

# COMMAND ----------

from pyspark.ml import Pipeline
from pyspark.ml.feature import SQLTransformer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor, GBTRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

# Serverless : MLlib passe par Spark Connect (environnement 4). Le cache des DataFrames utilisé par
# CrossValidator doit être écrit dans un Volume Unity Catalog.
os.environ["SPARKML_TEMP_DFS_PATH"] = f"{BASE}/sparkml_tmp"

CAT = ["forme_groupe", "forme_detail", "conditionnement", "unite_principale", "dci_principale"]
FE = SQLTransformer(statement="""
SELECT *, log1p(coalesce(dosage_mg, 0)) f_log_dosage_mg, log1p(coalesce(dosage_principal, 0)) f_log_dosage_brut,
  log1p(coalesce(nb_unites, 1)) f_log_nb_unites, log1p(coalesce(volume_ml, 0)) f_log_volume_ml,
  log1p(coalesce(masse_g, 0)) f_log_masse_g,
  log1p(coalesce(dosage_mg, 0) * coalesce(nb_unites, 1)) f_log_dosage_total_mg,
  log1p(coalesce(volume_ml, 0) * coalesce(nb_unites, 1)) f_log_volume_total_ml,
  CASE WHEN dosage_mg IS NULL THEN 1.0 ELSE 0.0 END f_dosage_manquant,
  CASE WHEN nb_unites IS NULL THEN 1.0 ELSE 0.0 END f_nb_unites_manquant,
  CASE WHEN volume_ml IS NULL THEN 1.0 ELSE 0.0 END f_volume_manquant,
  CAST(nb_dci AS DOUBLE) f_nb_dci, CAST(is_generique AS DOUBLE) f_is_generique,
  CAST(taux_remboursement AS DOUBLE) / 100 f_taux_remboursement
FROM __THIS__""")
NUM = ["f_log_dosage_mg", "f_log_dosage_brut", "f_log_nb_unites", "f_log_volume_ml", "f_log_masse_g",
       "f_log_dosage_total_mg", "f_log_volume_total_ml",
       "f_dosage_manquant", "f_nb_unites_manquant", "f_volume_manquant", "f_nb_dci", "f_is_generique",
       "f_taux_remboursement"]

def stages():
    return ([FE] + [StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep") for c in CAT]
            + [OneHotEncoder(inputCols=[c + "_idx" for c in CAT], outputCols=[c + "_ohe" for c in CAT],
                             handleInvalid="keep"),
               VectorAssembler(inputCols=[c + "_ohe" for c in CAT] + NUM, outputCol="features")])

data = spark.sql("SELECT *, log1p(PPV) AS label FROM silver_medicaments")
train, test = data.randomSplit([0.8, 0.2], seed=42)
ev = RegressionEvaluator(labelCol="label")

modeles = {
    "LinearRegression": Pipeline(stages=stages() + [StandardScaler(inputCol="features", outputCol="fs"),
                                                    LinearRegression(featuresCol="fs", labelCol="label", regParam=0.01)]),
    "RandomForest": Pipeline(stages=stages() + [RandomForestRegressor(labelCol="label", numTrees=100, maxDepth=12,
                                                                             minInstancesPerNode=2, seed=42)]),
    "GBT": Pipeline(stages=stages() + [GBTRegressor(labelCol="label", maxIter=150, maxDepth=6, stepSize=0.1,
                                                            subsamplingRate=0.8, seed=42)]),
}
def metriques(nom, p):
    """Mêmes métriques qu'en local : échelle log (RMSE, MAE, R²) et en DH (MAE, MAPE médiane)."""
    p = p.selectExpr("label", "prediction", "PPV", "expm1(prediction) AS ppv_predit")
    dh = p.selectExpr("AVG(ABS(ppv_predit - PPV)) AS mae_dh",
                      "percentile_approx(ABS(ppv_predit - PPV) / PPV, 0.5) * 100 AS mape",
                      "AVG(CASE WHEN ABS(ppv_predit - PPV) / PPV <= 0.2 THEN 1.0 ELSE 0.0 END) * 100 AS p20").first()
    return {"modele": nom, "rmse_log": round(ev.evaluate(p, {ev.metricName: "rmse"}), 4),
            "mae_log": round(ev.evaluate(p, {ev.metricName: "mae"}), 4),
            "r2_log": round(ev.evaluate(p, {ev.metricName: "r2"}), 4), "mae_dh": round(float(dh.mae_dh), 1),
            "mape_mediane_pct": round(float(dh.mape), 1), "part_erreur_moins_20pct": round(float(dh.p20), 1)}

print("train =", train.count(), "| test =", test.count())
resultats = []
for nom, pipe in modeles.items():
    resultats.append(metriques(nom, pipe.fit(train).transform(test)))
    print(resultats[-1])
display(spark.createDataFrame(resultats))

# COMMAND ----------

# Validation croisée 3 folds sur le GBT (même grille qu'en local, qui inclut la configuration par défaut)
gbt = GBTRegressor(labelCol="label", subsamplingRate=0.8, seed=42)
grid = (ParamGridBuilder().addGrid(gbt.maxDepth, [4, 6]).addGrid(gbt.stepSize, [0.05, 0.1])
        .addGrid(gbt.maxIter, [150]).build())
cv = CrossValidator(estimator=Pipeline(stages=stages() + [gbt]), estimatorParamMaps=grid,
                    evaluator=RegressionEvaluator(labelCol="label"), numFolds=3, seed=42, parallelism=4)
cv_model = cv.fit(train)
pred = cv_model.bestModel.transform(test).selectExpr("*", "expm1(prediction) AS ppv_predit")
best = cv_model.bestModel.stages[-1]
best_params = {"maxDepth": best.getOrDefault("maxDepth"), "stepSize": best.getOrDefault("stepSize"),
               "maxIter": best.getOrDefault("maxIter")}
resultats.append(dict(metriques("GBT (CV 3 folds)", pred), params=str(best_params)))
print("CV ->", best_params, resultats[-1])
print("RMSE moyen CV par combinaison :", [round(x, 4) for x in cv_model.avgMetrics])

# Table Delta des métriques (comparaison avec les métriques locales)
spark.createDataFrame([{**r, "params": r.get("params", "")} for r in resultats]) \
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_model_metrics")
display(spark.table("gold_model_metrics"))

# COMMAND ----------

# Réel vs prédit (choisir « Scatter » dans la visualisation display)
display(pred.select("NOM", "forme_groupe", "PPV", "ppv_predit"))

# COMMAND ----------

# Sauvegarde : table Delta des prédictions + modèle dans le Volume
pred.select("CODE", "NOM", "DCI1", "FORME", "forme_groupe", "PPV", "ppv_predit").write.mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold_predictions_test")
cv_model.bestModel.write().overwrite().save(f"{BASE}/models/best_model")

# COMMAND ----------

# MAGIC %md ## 6. Anomalies de prix (PPV réel ≥ 3 × prix attendu et surcoût ≥ 100 DH, mêmes seuils qu'en local)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT NOM, DCI1, FORME, PPV, ROUND(ppv_predit, 2) ppv_predit, ROUND(PPV / ppv_predit, 2) ratio
# MAGIC FROM gold_predictions_test WHERE PPV >= 3 * ppv_predit AND PPV - ppv_predit >= 100 ORDER BY PPV - ppv_predit DESC

# COMMAND ----------

# MAGIC %md ## 7. Résumé de l'exécution (renvoyé à la CLI par `dbutils.notebook.exit`)

# COMMAND ----------

import json
resume = {
    "bronze_lignes": spark.table("bronze_medicaments").count(),
    "silver_produits": spark.table("silver_medicaments").count(),
    "hospitaliers": spark.table("gold_produits_hospitaliers").count(),
    "tables_delta": sorted(r.tableName for r in spark.sql("SHOW TABLES").collect() if not r.isTemporary),
    "anomalies_test": spark.sql("""SELECT COUNT(*) n FROM gold_predictions_test
                                   WHERE PPV >= 3 * ppv_predit AND PPV - ppv_predit >= 100""").first().n,
    "metriques": resultats,
}
print(json.dumps(resume, ensure_ascii=False, indent=1, default=float))   # Decimal -> float
dbutils.notebook.exit(json.dumps(resume, ensure_ascii=False, default=float))

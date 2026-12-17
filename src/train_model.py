"""Étape 3 - Régression du PPV avec Spark MLlib.

- Cible : log1p(PPV) (distribution très asymétrique). On revient en DH avec expm1.
- Features : forme_groupe, conditionnement, unite_principale, dci_principale (one-hot),
  log du dosage, du nombre d'unités, du volume, indicateurs de valeurs manquantes,
  nb_dci, is_generique, taux_remboursement.
- PAS de PH, PRIX_BR (prix dérivés du PPV -> fuite de données), ni CODE / NOM (identifiants).
- Modèles : LinearRegression (baseline + StandardScaler), RandomForest, GBT.
- Split 80/20 (seed 42) puis CrossValidator 3 folds sur le meilleur modèle.
- Sorties : models/best_model (PipelineModel) + tables de métriques dans data/gold/.
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import config  # noqa: E402
from src.spark_session import get_spark  # noqa: E402

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.evaluation import RegressionEvaluator  # noqa: E402
from pyspark.ml.feature import (OneHotEncoder, SQLTransformer, StandardScaler,  # noqa: E402
                                StringIndexer, VectorAssembler)
from pyspark.ml.regression import (GBTRegressor, LinearRegression,  # noqa: E402
                                   RandomForestRegressor)
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder  # noqa: E402

SEED = config.SEED

# Colonnes brutes attendues en entrée du pipeline (c'est aussi le contrat de l'API /predict)
INPUT_COLS = ["forme_groupe", "forme_detail", "conditionnement", "unite_principale", "dci_principale",
              "dosage_mg", "dosage_principal", "nb_unites", "volume_ml", "masse_g",
              "nb_dci", "is_generique", "taux_remboursement"]
CAT_COLS = ["forme_groupe", "forme_detail", "conditionnement", "unite_principale", "dci_principale"]

# Feature engineering intégré au pipeline (Spark SQL) : log + imputation 0 + indicateurs.
# Comme il fait partie du PipelineModel, l'API n'a qu'à fournir les colonnes brutes.
FE_SQL = """
SELECT *,
    log1p(coalesce(dosage_mg, 0))                         AS f_log_dosage_mg,
    log1p(coalesce(dosage_principal, 0))                  AS f_log_dosage_brut,
    log1p(coalesce(nb_unites, 1))                         AS f_log_nb_unites,
    log1p(coalesce(volume_ml, 0))                         AS f_log_volume_ml,
    log1p(coalesce(masse_g, 0))                           AS f_log_masse_g,
    -- quantité totale de principe actif / de produit dans la boîte
    log1p(coalesce(dosage_mg, 0) * coalesce(nb_unites, 1)) AS f_log_dosage_total_mg,
    log1p(coalesce(volume_ml, 0) * coalesce(nb_unites, 1)) AS f_log_volume_total_ml,
    CASE WHEN dosage_mg IS NULL THEN 1.0 ELSE 0.0 END     AS f_dosage_manquant,
    CASE WHEN nb_unites IS NULL THEN 1.0 ELSE 0.0 END     AS f_nb_unites_manquant,
    CASE WHEN volume_ml IS NULL THEN 1.0 ELSE 0.0 END     AS f_volume_manquant,
    CAST(coalesce(nb_dci, 1) AS DOUBLE)                   AS f_nb_dci,
    CAST(coalesce(is_generique, 0) AS DOUBLE)             AS f_is_generique,
    CAST(coalesce(taux_remboursement, 0) AS DOUBLE) / 100 AS f_taux_remboursement
FROM __THIS__
"""
NUM_FEATURES = ["f_log_dosage_mg", "f_log_dosage_brut", "f_log_nb_unites", "f_log_volume_ml",
                "f_log_masse_g", "f_log_dosage_total_mg", "f_log_volume_total_ml", "f_dosage_manquant", "f_nb_unites_manquant", "f_volume_manquant",
                "f_nb_dci", "f_is_generique", "f_taux_remboursement"]


def feature_stages():
    """Étapes communes : SQL -> StringIndexer -> OneHotEncoder -> VectorAssembler."""
    sql = SQLTransformer(statement=FE_SQL)
    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT_COLS]
    encoder = OneHotEncoder(inputCols=[f"{c}_idx" for c in CAT_COLS],
                            outputCols=[f"{c}_ohe" for c in CAT_COLS], handleInvalid="keep")
    assembler = VectorAssembler(inputCols=[f"{c}_ohe" for c in CAT_COLS] + NUM_FEATURES,
                                outputCol="features")
    return [sql] + indexers + [encoder, assembler]


def build_pipelines():
    lr = LinearRegression(featuresCol="features_scaled", labelCol="label",
                          regParam=0.01, elasticNetParam=0.0, maxIter=200)
    scaler = StandardScaler(inputCol="features", outputCol="features_scaled", withMean=False, withStd=True)
    rf = RandomForestRegressor(featuresCol="features", labelCol="label", numTrees=100,
                               maxDepth=12, minInstancesPerNode=2, seed=SEED)
    gbt = GBTRegressor(featuresCol="features", labelCol="label", maxIter=150, maxDepth=6,
                       stepSize=0.1, subsamplingRate=0.8, seed=SEED)
    return {
        "LinearRegression": (Pipeline(stages=feature_stages() + [scaler, lr]), lr),
        "RandomForest": (Pipeline(stages=feature_stages() + [rf]), rf),
        "GBT": (Pipeline(stages=feature_stages() + [gbt]), gbt),
    }


def evaluate(spark, pred_df, model_name: str) -> dict:
    """Métriques en échelle log (RMSE, MAE, R²) et en DH (MAE, MAPE médiane)."""
    ev = RegressionEvaluator(labelCol="label", predictionCol="prediction")
    m = {"modele": model_name,
         "rmse_log": ev.setMetricName("rmse").evaluate(pred_df),
         "mae_log": ev.setMetricName("mae").evaluate(pred_df),
         "r2_log": ev.setMetricName("r2").evaluate(pred_df)}
    pred_df.createOrReplaceTempView("pred_eval")
    dh = spark.sql("""
        SELECT AVG(ABS(expm1(prediction) - PPV))                                 AS mae_dh,
               percentile_approx(ABS(expm1(prediction) - PPV) / PPV, 0.5, 10000) AS mape_mediane,
               AVG(CASE WHEN ABS(expm1(prediction) - PPV) / PPV <= 0.2 THEN 1 ELSE 0 END) AS part_erreur_20pct,
               corr(expm1(prediction), PPV) * corr(expm1(prediction), PPV)       AS r2_dh_approx
        FROM pred_eval
    """).first()
    m.update({"mae_dh": dh["mae_dh"], "mape_mediane_pct": 100 * dh["mape_mediane"],
              "part_erreur_moins_20pct": 100 * dh["part_erreur_20pct"],
              "r2_dh_approx": dh["r2_dh_approx"]})
    return {k: (round(v, 4) if isinstance(v, float) else v) for k, v in m.items()}


def feature_importance(model, transformed_df, top: int = 30):
    """Associe les importances du modèle d'arbres aux noms des features (métadonnées ML)."""
    meta = transformed_df.schema["features"].metadata["ml_attr"]["attrs"]
    names = {}
    for kind in meta.values():
        for a in kind:
            names[a["idx"]] = a["name"]
    imp = model.featureImportances.toArray()
    rows = sorted(((names.get(i, str(i)), float(v)) for i, v in enumerate(imp)), key=lambda x: -x[1])
    # Agrégation par variable d'origine (somme des modalités one-hot)
    by_var = {}
    for name, v in rows:
        base = next((c for c in CAT_COLS if name.startswith(f"{c}_ohe")), name)
        by_var[base] = by_var.get(base, 0.0) + v
    return rows[:top], sorted(by_var.items(), key=lambda x: -x[1])


def run(spark) -> list:
    """Entraîne, évalue et sauvegarde ; renvoie la liste des métriques (session non arrêtée)."""
    t0 = time.time()
    silver = spark.read.parquet(config.spark_path(config.SILVER_TABLE))
    silver.createOrReplaceTempView("medicaments")

    # Jeu ML : cible log1p(PPV) ; colonnes de fuite (PH, PRIX_BR) volontairement absentes des features
    data = spark.sql(f"""
        SELECT CODE, NOM, DCI1, FORME, PRESENTATION, PRINCEPS_GENERIQUE, PPV, tranche_prix,
               {', '.join(INPUT_COLS)}, log1p(PPV) AS label
        FROM medicaments WHERE PPV > 0
    """)
    data.cache()
    train, test = data.randomSplit([0.8, 0.2], seed=SEED)
    train.cache(); test.cache()
    print(f"[ml] train={train.count()} | test={test.count()}")

    # --- 1) Comparaison des trois modèles -----------------------------------------
    results, fitted = [], {}
    for name, (pipe, _) in build_pipelines().items():
        t = time.time()
        model = pipe.fit(train)
        m = evaluate(spark, model.transform(test), name)
        m["duree_s"] = round(time.time() - t, 1)
        results.append(m)
        fitted[name] = model
        print(f"[ml] {name:16s} RMSE_log={m['rmse_log']:.4f} R2_log={m['r2_log']:.4f} "
              f"MAE={m['mae_dh']:.1f} DH MAPE_med={m['mape_mediane_pct']:.1f}% ({m['duree_s']}s)")

    best_name = min(results, key=lambda r: r["rmse_log"])["modele"]
    print(f"[ml] Meilleur modèle avant tuning : {best_name}")

    # --- 2) Validation croisée 3 folds sur le meilleur modèle ---------------------
    pipe, est = build_pipelines()[best_name]
    grid = ParamGridBuilder()
    if best_name == "GBT":
        # la grille contient la configuration par défaut (profondeur 6, pas 0.1, 150 arbres)
        grid = grid.addGrid(est.maxDepth, [4, 6]).addGrid(est.stepSize, [0.05, 0.1]).addGrid(est.maxIter, [150])
    elif best_name == "RandomForest":
        grid = grid.addGrid(est.maxDepth, [10, 15]).addGrid(est.numTrees, [150, 300])
    else:
        grid = grid.addGrid(est.regParam, [0.001, 0.01, 0.1]).addGrid(est.elasticNetParam, [0.0, 0.5])
    cv = CrossValidator(estimator=pipe, estimatorParamMaps=grid.build(),
                        evaluator=RegressionEvaluator(labelCol="label", metricName="rmse"),
                        numFolds=3, seed=SEED, parallelism=4)
    t = time.time()
    cv_model = cv.fit(train)
    best_params = cv_model.getEstimatorParamMaps()[int(min(range(len(cv_model.avgMetrics)),
                                                           key=lambda i: cv_model.avgMetrics[i]))]
    best_params = {p.name: v for p, v in best_params.items()}
    best_model = cv_model.bestModel
    test_pred = best_model.transform(test)
    m = evaluate(spark, test_pred, f"{best_name} (CV 3 folds)")
    m["duree_s"] = round(time.time() - t, 1)
    m["params"] = json.dumps(best_params)
    results.append(m)
    print(f"[ml] CV -> params={best_params} | RMSE_log={m['rmse_log']:.4f} R2_log={m['r2_log']:.4f} "
          f"MAE={m['mae_dh']:.1f} DH MAPE_med={m['mape_mediane_pct']:.1f}%")
    print("[ml] RMSE moyen CV par combinaison :", [round(float(x), 4) for x in cv_model.avgMetrics])

    # Le modèle retenu est celui choisi par la validation croisée (sélection sur le train
    # uniquement). Le jeu de test ne sert qu'à l'évaluation finale : pas de choix « au test ».
    final_name = f"{best_name} (CV 3 folds)"

    # --- 3) Sauvegardes -----------------------------------------------------------------
    best_model.write().overwrite().save(config.spark_path(config.BEST_MODEL))
    print(f"[ml] PipelineModel sauvegardé : {config.BEST_MODEL.relative_to(config.ROOT)}")

    for r in results:
        r["retenu"] = r["modele"] == final_name
        r.setdefault("params", "")
    metrics_df = spark.createDataFrame(results)
    metrics_df.coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.GOLD / "model_metrics"))

    test_pred.createOrReplaceTempView("pred_test")
    preds = spark.sql("""
        SELECT CODE, NOM, DCI1, FORME, forme_groupe, PRESENTATION, PRINCEPS_GENERIQUE, tranche_prix,
               PPV, ROUND(expm1(prediction), 2) AS ppv_predit,
               ROUND(expm1(prediction) - PPV, 2) AS erreur_dh,
               ROUND(100 * ABS(expm1(prediction) - PPV) / PPV, 1) AS erreur_abs_pct,
               label, prediction
        FROM pred_test
    """)
    preds.coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.GOLD / "predictions_test"))
    spark.read.parquet(config.spark_path(config.GOLD / "predictions_test")).createOrReplaceTempView("p")

    # Erreurs par tranche de prix et par famille de forme (Spark SQL)
    for name, grp in (("erreurs_par_tranche", "tranche_prix"), ("erreurs_par_forme", "forme_groupe")):
        spark.sql(f"""
            SELECT {grp}, COUNT(*) AS n,
                   ROUND(AVG(ABS(erreur_dh)), 2)                          AS mae_dh,
                   ROUND(percentile_approx(erreur_abs_pct, 0.5, 10000), 1) AS mape_mediane_pct,
                   ROUND(SQRT(AVG(POW(prediction - label, 2))), 4)         AS rmse_log
            FROM p GROUP BY {grp} ORDER BY {grp}
        """).coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.GOLD / name))

    # Importance des features (modèles d'arbres)
    final_stage = best_model.stages[-1]
    if hasattr(final_stage, "featureImportances"):
        top, by_var = feature_importance(final_stage, test_pred)
        spark.createDataFrame(top, ["feature", "importance"]).coalesce(1).write.mode("overwrite") \
            .parquet(config.spark_path(config.GOLD / "feature_importance"))
        spark.createDataFrame(by_var, ["variable", "importance"]).coalesce(1).write.mode("overwrite") \
            .parquet(config.spark_path(config.GOLD / "feature_importance_variable"))
        print("[ml] Importance par variable :", [(v, round(i, 3)) for v, i in by_var[:8]])

    # --- 4) Détection d'anomalies : prédictions hors échantillon (3 folds) -------------
    # Chaque produit est prédit par un modèle qui ne l'a pas vu à l'entraînement.
    folds = data.randomSplit([1 / 3] * 3, seed=SEED)
    final_pipe = build_pipelines()[best_name][0]
    est_final = final_pipe.getStages()[-1]
    for k, v in best_params.items():  # on reprend les hyperparamètres retenus par la CV
        est_final.set(est_final.getParam(k), v)
    oof = None
    for i, fold in enumerate(folds):
        rest = data.join(fold.select("CODE"), "CODE", "left_anti")
        pm = final_pipe.fit(rest)
        p = pm.transform(fold).select("CODE", "prediction")
        oof = p if oof is None else oof.unionByName(p)
    oof.join(data, "CODE").createOrReplaceTempView("oof")
    anomalies = spark.sql("""
        SELECT CODE, NOM, DCI1, FORME, forme_groupe, PRESENTATION, PRINCEPS_GENERIQUE, dci_principale,
               PPV, ROUND(expm1(prediction), 2) AS ppv_predit,
               ROUND(PPV / expm1(prediction), 2)  AS ratio_reel_predit,
               ROUND(PPV - expm1(prediction), 2)  AS surcout_dh,
               ROUND(label - prediction, 3)       AS residu_log,
               CASE WHEN dci_principale = 'AUTRE' THEN 'molécule rare (peu de comparables)'
                    ELSE 'écart aux produits comparables' END AS type_signal
        FROM oof
    """)
    anomalies.coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.GOLD / "predictions_oof"))
    spark.read.parquet(config.spark_path(config.GOLD / "predictions_oof")).createOrReplaceTempView("oof_all")
    spark.sql("""
        SELECT * FROM oof_all WHERE ratio_reel_predit >= 3 AND surcout_dh >= 100
        ORDER BY surcout_dh DESC
    """).coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.GOLD / "anomalies_prix"))
    n_anom = spark.read.parquet(config.spark_path(config.GOLD / "anomalies_prix")).count()
    print(f"[ml] Anomalies (PPV >= 3x prédiction et surcoût >= 100 DH) : {n_anom}")

    # --- 5) Options pour le formulaire du simulateur -----------------------------------
    options = {c: [r[0] for r in spark.sql(
        f"SELECT {c}, COUNT(*) n FROM medicaments GROUP BY {c} ORDER BY n DESC").collect()]
        for c in CAT_COLS}
    # Formes détaillées de chaque famille, de la plus fréquente à la moins fréquente
    formes = spark.sql("""
        SELECT forme_groupe, forme_detail, COUNT(*) n FROM medicaments
        GROUP BY forme_groupe, forme_detail ORDER BY forme_groupe, n DESC
    """).collect()
    options["formes_par_groupe"] = {}
    for r in formes:
        options["formes_par_groupe"].setdefault(r["forme_groupe"], []).append(r["forme_detail"])
    options["modele"] = final_name
    (config.MODELS / "options.json").write_text(json.dumps(options, ensure_ascii=False, indent=1), encoding="utf-8")
    (config.MODELS / "metrics.json").write_text(json.dumps(results, ensure_ascii=False, indent=1), encoding="utf-8")

    print("\n===== RÉCAPITULATIF =====")
    metrics_df.select("modele", "rmse_log", "mae_log", "r2_log", "mae_dh", "mape_mediane_pct",
                      "part_erreur_moins_20pct", "retenu").show(truncate=False)
    print(f"[ml] Terminé en {time.time() - t0:.0f}s")
    train.unpersist(); test.unpersist(); data.unpersist()
    return results


def main() -> None:
    spark = get_spark("TrainModel")
    run(spark)
    spark.stop()


if __name__ == "__main__":
    main()

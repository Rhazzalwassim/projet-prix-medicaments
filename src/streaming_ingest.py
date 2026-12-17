"""Étape 1 - Ingestion temps réel (couche BRONZE) avec Spark Structured Streaming.

Deux requêtes streaming tournent en parallèle sur le dossier data/stream_input/ :

1. `bronze`  : écrit chaque micro-lot brut en Parquet dans data/bronze/medicaments,
               enrichi d'une colonne `ingestion_ts` et du fichier source.
2. `agregats`: agrégat continu (mode complete) du nombre de produits et du PPV moyen
               par PRINCEPS_GENERIQUE et par FORME, affiché en console pendant la démo
               et sauvegardé dans data/gold/stream_agg_* pour l'interface.

Chaque requête a son propre dossier de checkpoint (reprise après arrêt).
Delta Lake n'est pas utilisé en local (Parquet uniquement) ; voir databricks/.

Usage :
    python src/streaming_ingest.py                    # écoute en continu (Ctrl+C pour arrêter)
    python src/streaming_ingest.py --available-now    # traite les fichiers présents puis s'arrête
    python src/streaming_ingest.py --timeout 120      # s'arrête après 120 s
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import config  # noqa: E402
from src.schema import CSV_OPTIONS, MEDICAMENTS_SCHEMA  # noqa: E402
from src.spark_session import get_spark  # noqa: E402


def write_status(**kwargs) -> None:
    """Écrit l'état du flux dans un petit JSON lu par l'API (/stream/status)."""
    status = {}
    if config.STREAM_STATUS.exists():
        try:
            status = json.loads(config.STREAM_STATUS.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            status = {}
    status.update(kwargs)
    status["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    config.STREAM_STATUS.write_text(json.dumps(status, ensure_ascii=False, indent=2), encoding="utf-8")


def process_aggregates(batch_df, batch_id: int) -> None:
    """foreachBatch : reçoit l'agrégat complet (PG x FORME) à chaque micro-lot."""
    batch_df.persist()
    spark = batch_df.sparkSession
    batch_df.createOrReplaceTempView("stream_agg")

    # Vue 1 : par princeps / générique
    agg_pg = spark.sql("""
        SELECT PRINCEPS_GENERIQUE,
               SUM(nb_produits)                                   AS nb_produits,
               ROUND(SUM(somme_ppv) / NULLIF(SUM(nb_ppv_pos), 0), 2) AS ppv_moyen
        FROM stream_agg GROUP BY PRINCEPS_GENERIQUE ORDER BY PRINCEPS_GENERIQUE
    """)
    # Vue 2 : par forme (top 15)
    agg_forme = spark.sql("""
        SELECT FORME,
               SUM(nb_produits)                                   AS nb_produits,
               ROUND(SUM(somme_ppv) / NULLIF(SUM(nb_ppv_pos), 0), 2) AS ppv_moyen
        FROM stream_agg GROUP BY FORME ORDER BY nb_produits DESC
    """)
    pg_rows = agg_pg.collect()
    total = sum(r["nb_produits"] for r in pg_rows)

    print(f"\n========== Micro-lot {batch_id} | {total} produits ingérés ==========")
    agg_pg.show(truncate=False)
    agg_forme.show(10, truncate=False)

    # Sauvegarde pour l'interface Streamlit (petites tables, un seul fichier)
    agg_pg.coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.GOLD / "stream_agg_pg"))
    agg_forme.coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.GOLD / "stream_agg_forme"))
    write_status(
        last_batch_id=batch_id,
        total_produits=total,
        par_type={r["PRINCEPS_GENERIQUE"]: {"nb": r["nb_produits"], "ppv_moyen": r["ppv_moyen"]} for r in pg_rows},
        etat="en cours",
    )
    batch_df.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--available-now", action="store_true",
                        help="traite tous les fichiers présents puis s'arrête")
    parser.add_argument("--timeout", type=int, default=0, help="arrêt après N secondes (0 = jamais)")
    args = parser.parse_args()

    config.ensure_dirs()
    spark = get_spark("StreamingIngest")

    # --- Source : dossier surveillé, schéma explicite, 1 fichier par micro-lot ---
    raw_stream = (
        spark.readStream.format("csv")
        .options(**CSV_OPTIONS)
        .schema(MEDICAMENTS_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .load(config.spark_path(config.STREAM_INPUT))
    )
    raw_stream.createOrReplaceTempView("flux_medicaments")

    # Enrichissement en Spark SQL : horodatage d'ingestion + fichier source
    bronze_stream = spark.sql("""
        SELECT *, current_timestamp() AS ingestion_ts, input_file_name() AS source_file
        FROM flux_medicaments
    """)

    def trig(w):
        return w.trigger(availableNow=True) if args.available_now else w.trigger(processingTime="2 seconds")

    # --- Requête 1 : couche bronze en Parquet (append) ---
    q_bronze = trig(
        bronze_stream.writeStream.queryName("bronze")
        .format("parquet")
        .outputMode("append")
        .option("path", config.spark_path(config.BRONZE_TABLE))
        .option("checkpointLocation", config.spark_path(config.CHECKPOINTS / "bronze"))
    ).start()

    # --- Requête 2 : agrégat streaming (mode complete) ---
    agg_stream = spark.sql("""
        SELECT PRINCEPS_GENERIQUE, FORME,
               COUNT(*)                                   AS nb_produits,
               SUM(CASE WHEN PPV > 0 THEN PPV ELSE 0 END) AS somme_ppv,
               SUM(CASE WHEN PPV > 0 THEN 1 ELSE 0 END)   AS nb_ppv_pos
        FROM flux_medicaments
        GROUP BY PRINCEPS_GENERIQUE, FORME
    """)
    q_agg = trig(
        agg_stream.writeStream.queryName("agregats")
        .outputMode("complete")
        .foreachBatch(process_aggregates)
        .option("checkpointLocation", config.spark_path(config.CHECKPOINTS / "agregats"))
    ).start()

    write_status(etat="démarré", source=config.spark_path(config.STREAM_INPUT))
    print("[streaming] Requêtes démarrées : bronze + agregats. Ctrl+C pour arrêter.")

    start = time.time()
    try:
        while any(q.isActive for q in (q_bronze, q_agg)):
            time.sleep(2)
            if args.timeout and time.time() - start > args.timeout:
                print("[streaming] Timeout atteint, arrêt des requêtes.")
                break
    except KeyboardInterrupt:
        print("\n[streaming] Arrêt demandé.")
    finally:
        for q in (q_bronze, q_agg):
            if q.isActive:
                q.stop()
        for q in (q_bronze, q_agg):
            if q.exception():
                print(f"[streaming] Erreur dans {q.name} : {q.exception()}")
        n = spark.read.parquet(config.spark_path(config.BRONZE_TABLE)).count() \
            if (config.BRONZE_TABLE / "_spark_metadata").exists() else 0
        write_status(etat="arrêté", lignes_bronze=n)
        print(f"[streaming] Lignes dans la couche bronze : {n}")
        spark.stop()


if __name__ == "__main__":
    main()

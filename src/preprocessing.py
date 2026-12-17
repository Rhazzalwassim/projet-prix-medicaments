"""Étape 2 - Prétraitement en Spark SQL : couches SILVER et GOLD.

Toutes les transformations sont écrites en SQL (createOrReplaceTempView + spark.sql).

Source : la couche bronze (issue du streaming) si elle contient le référentiel complet,
sinon le CSV brut (même schéma explicite). Option --source bronze|raw|auto.

Sorties :
  data/silver/medicaments      -> lignes PPV > 0, dédoublonnées (base du ML et de l'exploration)
  data/silver/medicaments_all  -> toutes les lignes dédoublonnées (y compris PPV = 0)
  data/gold/*                  -> tables agrégées pour l'interface
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import config  # noqa: E402
from src.schema import CSV_OPTIONS, MEDICAMENTS_SCHEMA  # noqa: E402
from src.spark_session import get_spark  # noqa: E402

RAW_COLS = ["NOM", "DCI1", "DOSAGE1", "UNITE_DOSAGE1", "FORME", "PRESENTATION",
            "PPV", "PH", "PRIX_BR", "PRINCEPS_GENERIQUE", "TAUX_REMBOURSEMENT"]

# Seuil de regroupement des modalités rares dans « AUTRE »
MIN_OCC_DCI = 5
MIN_OCC_CAT = 10


# ---------------------------------------------------------------------------
# Chargement
# ---------------------------------------------------------------------------
def load_source(spark, source: str):
    """Charge bronze (Parquet) ou le CSV brut, et expose la vue `brut`."""
    bronze_ok = (config.BRONZE_TABLE / "_spark_metadata").exists()
    if source == "auto":
        source = "raw"
        if bronze_ok:
            n_bronze = spark.read.parquet(config.spark_path(config.BRONZE_TABLE)).select("CODE").distinct().count()
            n_raw = spark.read.options(**CSV_OPTIONS).schema(MEDICAMENTS_SCHEMA) \
                .csv(config.spark_path(config.RAW_CSV)).count()
            source = "bronze" if n_bronze >= n_raw else "raw"
            print(f"[preprocessing] bronze : {n_bronze} codes distincts / {n_raw} attendus")
    if source == "bronze":
        df = spark.read.parquet(config.spark_path(config.BRONZE_TABLE))
        # Un rejeu du flux peut réingérer un lot : on garde une ligne par CODE
        df.createOrReplaceTempView("bronze")
        df = spark.sql(f"""
            SELECT {', '.join(['CODE'] + RAW_COLS)} FROM (
              SELECT *, ROW_NUMBER() OVER (PARTITION BY CODE ORDER BY ingestion_ts) AS rn FROM bronze
            ) WHERE rn = 1
        """)
    else:
        df = spark.read.options(**CSV_OPTIONS).schema(MEDICAMENTS_SCHEMA).csv(config.spark_path(config.RAW_CSV))
    print(f"[preprocessing] Source utilisée : {source} ({df.count()} lignes)")
    df.createOrReplaceTempView("brut")
    return source


# ---------------------------------------------------------------------------
# Nettoyage + features (Spark SQL)
# ---------------------------------------------------------------------------
SQL_NETTOYAGE = """
-- 1) Nettoyage : trim, majuscules, µ -> MC (Java met « µ » en majuscule grecque)
SELECT
    CODE,
    upper(trim(NOM))                                              AS NOM,
    upper(regexp_replace(trim(DCI1), ' +', ' '))                  AS DCI1,
    nullif(trim(DOSAGE1), '')                                     AS DOSAGE1,
    nullif(upper(regexp_replace(trim(UNITE_DOSAGE1), '[µμ]', 'MC')), '') AS UNITE_DOSAGE1,
    upper(trim(FORME))                                            AS FORME,
    upper(regexp_replace(trim(PRESENTATION), ',', '.'))           AS PRESENTATION,
    PPV, PH, PRIX_BR,
    upper(trim(PRINCEPS_GENERIQUE))                               AS PRINCEPS_GENERIQUE,
    upper(trim(TAUX_REMBOURSEMENT))                               AS TAUX_REMBOURSEMENT_TXT
FROM brut
WHERE CODE IS NOT NULL
"""

SQL_DEDUP = """
-- 2) Dédoublonnage sur toutes les colonnes sauf CODE (même produit, plusieurs EAN)
SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY NOM, DCI1, DOSAGE1, UNITE_DOSAGE1, FORME, PRESENTATION,
                     PPV, PH, PRIX_BR, PRINCEPS_GENERIQUE, TAUX_REMBOURSEMENT_TXT
        ORDER BY CODE) AS rn
    FROM nettoye
) WHERE rn = 1
"""

SQL_FEATURES = r"""
-- 3) Variables dérivées
SELECT *,
    -- conversion du dosage en mg quand l'unité le permet
    CASE unite_brute
        WHEN 'MG' THEN dosage_principal
        WHEN 'G'   THEN dosage_principal * 1000
        WHEN 'MCG' THEN dosage_principal / 1000
        ELSE NULL END                                                     AS dosage_mg
FROM (
  SELECT *,
    CAST(regexp_extract(TAUX_REMBOURSEMENT_TXT, '([0-9]+)', 1) AS INT)        AS taux_remboursement,
    CASE WHEN PRINCEPS_GENERIQUE = 'G' THEN 1 ELSE 0 END                  AS is_generique,
    length(DCI1) - length(replace(DCI1, '/', '')) + 1                     AS nb_dci,
    CASE WHEN DCI1 LIKE '%/%' THEN 1 ELSE 0 END                           AS is_association,
    trim(split(DCI1, '/')[0])                                             AS dci_premiere,
    -- premier nombre du dosage (virgule -> point)
    CAST(nullif(regexp_extract(replace(DOSAGE1, ',', '.'), '([0-9]*[.]?[0-9]+)', 1), '') AS DOUBLE)
                                                                          AS dosage_principal,
    -- première unité ("MG / MG" -> MG, "MG/5ML" -> MG)
    coalesce(nullif(trim(split(UNITE_DOSAGE1, '/')[0]), ''), 'INCONNUE')  AS unite_brute,
    -- nombre d'unités de prise dans la boîte
    CAST(nullif(regexp_extract(PRESENTATION,
        '([0-9]+) +(COMPRIME|GELULE|SACHET|AMPOULE|FLACON|SUPPOSITOIRE|CAPSULE|SERINGUE|DOSE|CARTOUCHE|OVULE|STYLO|POCHE|RECIPIENT|DISPOSITIF|PATCH|UNIDOSE|DRAGEE|PASTILLE|LYOPHILISAT|TUBE|COMPRESSE|STICK|INJECTEUR|BLISTER|GLOBULE|IMPLANT|TAMPON|POT|KIT)',
        1), '') AS INT)                                                   AS nb_unites,
    -- volume en ml (L converti)
    CASE regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(ML|L)( |$)', 2)
        WHEN 'ML' THEN CAST(regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(ML|L)( |$)', 1) AS DOUBLE)
        WHEN 'L'  THEN CAST(regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(ML|L)( |$)', 1) AS DOUBLE) * 1000
        ELSE NULL END                                                     AS volume_ml,
    -- masse en g pour les tubes / pots (crèmes, pommades)
    CASE regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(G|KG)( |$)', 2)
        WHEN 'G'  THEN CAST(regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(G|KG)( |$)', 1) AS DOUBLE)
        WHEN 'KG' THEN CAST(regexp_extract(PRESENTATION, '([0-9]*[.]?[0-9]+) *(G|KG)( |$)', 1) AS DOUBLE) * 1000
        ELSE NULL END                                                     AS masse_g,
    coalesce(nullif(regexp_extract(PRESENTATION, '^[0-9]+ +([A-Z]+)', 1), ''), 'AUTRE') AS conditionnement_brut,
    -- regroupement des 182 formes en 10 familles (l'ordre des WHEN compte)
    CASE
        WHEN FORME RLIKE 'COLLYRE|OPHTALM|OCCULAIRE'                           THEN 'COLLYRE'
        WHEN FORME RLIKE 'INHAL|NEBULIS|PULVERISATION|NASAL|GAZ'               THEN 'INHALATION'
        WHEN FORME RLIKE 'INJECT|PERFUSION|PARENTERAL|SOLUTE|DIALYSE|HEMODIALYSE|IV$|I\\.M\\.|IMPLANT|INTRAVESICAL'
                                                                               THEN 'INJECTABLE'
        WHEN FORME RLIKE 'SUPPOSITOIRE|OVULE|RECTAL|VAGINAL|GYNECOLOG|INTRA-UT'  THEN 'SUPPOSITOIRE_OVULE'
        WHEN FORME RLIKE 'COMPRIME|DRAGEE|PASTILLE'                            THEN 'COMPRIME'
        WHEN FORME RLIKE 'GELULE|CAPSULE'                                      THEN 'GELULE'
        WHEN FORME RLIKE 'POUDRE|GRANULE|LYOPHILISAT'                          THEN 'POUDRE'
        WHEN FORME RLIKE 'BUVABLE|SIROP|ORAL|GOUTTE|BUCCAL|BAIN DE BOUCHE|COLLUTOIRE|GLOBULE|BOULETTE'
                                                                               THEN 'BUVABLE'
        WHEN FORME RLIKE 'CREME|POMMADE|GEL|LOTION|PATE|EMULSION|APPLICATION|SHAMPOOING|MOUSSE|DENTI|TRANSDERM|PANSEMENT|COMPRESSE|AURICUL|DENTAIRE'
                                                                               THEN 'CREME_POMMADE'
        ELSE 'AUTRE'
    END                                                                   AS forme_groupe
  FROM dedup
)
"""

SQL_RARES = """
-- 4) Modalités rares -> AUTRE (comptées sur les produits avec prix public)
SELECT f.*,
    CASE WHEN coalesce(d.n, 0) >= {min_dci} THEN f.dci_premiere ELSE 'AUTRE' END     AS dci_principale,
    CASE WHEN coalesce(u.n, 0) >= {min_cat} THEN f.unite_brute ELSE 'AUTRE' END      AS unite_principale_grp,
    CASE WHEN coalesce(c.n, 0) >= {min_cat} THEN f.conditionnement_brut ELSE 'AUTRE' END AS conditionnement,
    -- forme détaillée (ex. COMPRIME PELLICULE, GELULE LP) ; formes rares -> leur famille
    CASE WHEN coalesce(fo.n, 0) >= {min_cat} THEN f.FORME ELSE f.forme_groupe END     AS forme_detail,
    CASE WHEN f.dosage_mg IS NULL THEN 1 ELSE 0 END                                   AS dosage_manquant,
    CASE WHEN f.nb_unites IS NULL THEN 1 ELSE 0 END                                   AS nb_unites_manquant,
    CASE WHEN f.volume_ml IS NULL THEN 1 ELSE 0 END                                   AS volume_manquant
FROM features f
LEFT JOIN (SELECT dci_premiere, COUNT(*) n FROM features WHERE PPV > 0 GROUP BY dci_premiere) d
       ON f.dci_premiere = d.dci_premiere
LEFT JOIN (SELECT unite_brute, COUNT(*) n FROM features WHERE PPV > 0 GROUP BY unite_brute) u
       ON f.unite_brute = u.unite_brute
LEFT JOIN (SELECT conditionnement_brut, COUNT(*) n FROM features WHERE PPV > 0 GROUP BY conditionnement_brut) c
       ON f.conditionnement_brut = c.conditionnement_brut
LEFT JOIN (SELECT FORME, COUNT(*) n FROM features WHERE PPV > 0 GROUP BY FORME) fo
       ON f.FORME = fo.FORME
"""

FINAL_COLS = """
    CODE, NOM, DCI1, DOSAGE1, UNITE_DOSAGE1, FORME, PRESENTATION,
    PPV, PH, PRIX_BR, PRINCEPS_GENERIQUE, TAUX_REMBOURSEMENT_TXT,
    taux_remboursement, is_generique, nb_dci, is_association,
    dci_premiere, dci_principale, dosage_principal,
    unite_principale_grp AS unite_principale, dosage_mg, dosage_manquant,
    nb_unites, nb_unites_manquant, volume_ml, volume_manquant, masse_g,
    conditionnement, forme_groupe, forme_detail,
    CASE WHEN PPV < 20 THEN '01. < 20 DH'
         WHEN PPV < 50 THEN '02. 20-50 DH'
         WHEN PPV < 100 THEN '03. 50-100 DH'
         WHEN PPV < 200 THEN '04. 100-200 DH'
         WHEN PPV < 500 THEN '05. 200-500 DH'
         WHEN PPV < 1000 THEN '06. 500-1000 DH'
         WHEN PPV < 5000 THEN '07. 1000-5000 DH'
         ELSE '08. > 5000 DH' END AS tranche_prix
"""


def build_silver(spark):
    """Enchaîne les requêtes SQL et écrit les tables silver."""
    spark.sql(SQL_NETTOYAGE).createOrReplaceTempView("nettoye")
    spark.sql(SQL_DEDUP).drop("rn").createOrReplaceTempView("dedup")
    spark.sql(SQL_FEATURES).createOrReplaceTempView("features")
    spark.sql(SQL_RARES.format(min_dci=MIN_OCC_DCI, min_cat=MIN_OCC_CAT)).createOrReplaceTempView("features_grp")

    all_df = spark.sql(f"SELECT {FINAL_COLS} FROM features_grp")
    all_df.createOrReplaceTempView("medicaments_all")
    silver = spark.sql("SELECT * FROM medicaments_all WHERE PPV > 0")
    silver.createOrReplaceTempView("medicaments")

    all_df.coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.SILVER_ALL))
    silver.coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.SILVER_TABLE))
    # On relit depuis le disque pour la suite (plan d'exécution plus court)
    spark.read.parquet(config.spark_path(config.SILVER_ALL)).createOrReplaceTempView("medicaments_all")
    spark.read.parquet(config.spark_path(config.SILVER_TABLE)).createOrReplaceTempView("medicaments")

    n_brut = spark.sql("SELECT COUNT(*) FROM nettoye").first()[0]
    n_dedup = spark.sql("SELECT COUNT(*) FROM medicaments_all").first()[0]
    n_silver = spark.sql("SELECT COUNT(*) FROM medicaments").first()[0]
    print(f"[silver] brut={n_brut} | après dédoublonnage={n_dedup} (-{n_brut - n_dedup}) | "
          f"PPV>0={n_silver}")


# ---------------------------------------------------------------------------
# Tables GOLD (requêtes d'agrégation)
# ---------------------------------------------------------------------------
GOLD_QUERIES = {
    # Indicateurs clés du tableau de bord
    "kpis": """
        SELECT COUNT(*)                                        AS nb_produits,
               COUNT(DISTINCT NOM)                             AS nb_noms_commerciaux,
               COUNT(DISTINCT DCI1)                            AS nb_dci,
               ROUND(100 * AVG(is_generique), 1)               AS pct_generiques,
               ROUND(100 * AVG(CASE WHEN taux_remboursement > 0 THEN 1 ELSE 0 END), 1) AS pct_rembourses,
               ROUND(percentile_approx(PPV, 0.5, 10000), 2)    AS prix_median,
               ROUND(AVG(PPV), 2)                              AS prix_moyen,
               MAX(PPV)                                        AS prix_max,
               (SELECT COUNT(*) FROM nettoye WHERE PPV = 0)  AS nb_hospitaliers
        FROM medicaments
    """,
    # Prix moyen et médian par famille de forme
    "prix_par_forme": """
        SELECT forme_groupe,
               COUNT(*)                                      AS nb_produits,
               ROUND(AVG(PPV), 2)                            AS prix_moyen,
               ROUND(percentile_approx(PPV, 0.5, 10000), 2)  AS prix_median,
               ROUND(MIN(PPV), 2) AS prix_min, ROUND(MAX(PPV), 2) AS prix_max,
               ROUND(100 * AVG(is_generique), 1)             AS pct_generiques
        FROM medicaments GROUP BY forme_groupe ORDER BY prix_median DESC
    """,
    # Princeps vs génériques STRICTEMENT comparables : même DCI, même dosage,
    # même famille de forme et même nombre d'unités par boîte.
    "economie_generique": """
        WITH paires AS (
            SELECT DCI1, DOSAGE1, forme_groupe, coalesce(nb_unites, -1) AS nb_u,
                   AVG(CASE WHEN PRINCEPS_GENERIQUE = 'P' THEN PPV END)      AS ppv_princeps,
                   AVG(CASE WHEN PRINCEPS_GENERIQUE = 'G' THEN PPV END)      AS ppv_generique,
                   MIN(CASE WHEN PRINCEPS_GENERIQUE = 'G' THEN PPV END)      AS ppv_generique_min,
                   SUM(CASE WHEN PRINCEPS_GENERIQUE = 'P' THEN 1 ELSE 0 END) AS n_princeps,
                   SUM(CASE WHEN PRINCEPS_GENERIQUE = 'G' THEN 1 ELSE 0 END) AS n_generiques
            FROM medicaments
            WHERE DCI1 NOT IN ('MULTIPLE', 'ASSOCIATION')
            GROUP BY DCI1, DOSAGE1, forme_groupe, coalesce(nb_unites, -1)
            HAVING n_princeps > 0 AND n_generiques > 0
        )
        SELECT DCI1 AS dci,
               COUNT(*)                                                     AS nb_presentations_comparees,
               SUM(n_princeps) AS n_princeps, SUM(n_generiques) AS n_generiques,
               ROUND(AVG(ppv_princeps), 2)                                  AS ppv_moyen_princeps,
               ROUND(AVG(ppv_generique), 2)                                 AS ppv_moyen_generique,
               ROUND(AVG(ppv_princeps - ppv_generique), 2)                  AS ecart_moyen_dh,
               ROUND(AVG(ppv_princeps - ppv_generique_min), 2)              AS ecart_max_dh,
               ROUND(100 * AVG((ppv_princeps - ppv_generique) / ppv_princeps), 1) AS economie_pct
        FROM paires GROUP BY DCI1
        ORDER BY ecart_moyen_dh DESC
    """,
    # Synthèse globale de l'écart princeps / générique (présentations comparables)
    "economie_generique_synthese": """
        WITH paires AS (
            SELECT DCI1, DOSAGE1, forme_groupe, coalesce(nb_unites, -1) AS nb_u,
                   AVG(CASE WHEN PRINCEPS_GENERIQUE = 'P' THEN PPV END) AS ppv_princeps,
                   AVG(CASE WHEN PRINCEPS_GENERIQUE = 'G' THEN PPV END) AS ppv_generique
            FROM medicaments
            GROUP BY DCI1, DOSAGE1, forme_groupe, coalesce(nb_unites, -1)
            HAVING COUNT(CASE WHEN PRINCEPS_GENERIQUE = 'P' THEN 1 END) > 0
               AND COUNT(CASE WHEN PRINCEPS_GENERIQUE = 'G' THEN 1 END) > 0
        )
        SELECT COUNT(*)                                                         AS nb_paires,
               COUNT(DISTINCT DCI1)                                             AS nb_dci,
               ROUND(100 * percentile_approx((ppv_princeps - ppv_generique) / ppv_princeps, 0.5, 10000), 1)
                                                                                AS economie_mediane_pct,
               ROUND(100 * AVG((ppv_princeps - ppv_generique) / ppv_princeps), 1) AS economie_moyenne_pct,
               ROUND(100 * AVG(CASE WHEN ppv_generique < ppv_princeps THEN 1 ELSE 0 END), 1)
                                                                                AS pct_paires_generique_moins_cher
        FROM paires
    """,
    # Catalogue nettoyé pour la page d'exploration de l'interface
    "catalogue": """
        SELECT CODE, NOM, DCI1, dci_principale, DOSAGE1, UNITE_DOSAGE1, FORME, forme_groupe, forme_detail,
               PRESENTATION, conditionnement, nb_unites, volume_ml, PRINCEPS_GENERIQUE,
               taux_remboursement, PPV, tranche_prix
        FROM medicaments
    """,
    # Top 20 des produits les plus chers
    "top20_chers": """
        SELECT NOM, DCI1, FORME, PRESENTATION, PRINCEPS_GENERIQUE, TAUX_REMBOURSEMENT_TXT AS taux, PPV
        FROM medicaments ORDER BY PPV DESC LIMIT 20
    """,
    # Distribution par tranche de prix
    "distribution_prix": """
        SELECT tranche_prix, COUNT(*) AS nb_produits,
               ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct,
               ROUND(100 * AVG(is_generique), 1)               AS pct_generiques,
               ROUND(100 * AVG(CASE WHEN taux_remboursement > 0 THEN 1 ELSE 0 END), 1) AS pct_rembourses
        FROM medicaments GROUP BY tranche_prix ORDER BY tranche_prix
    """,
    # Part des produits remboursés par forme
    "remboursement_par_forme": """
        SELECT forme_groupe, COUNT(*) AS nb_produits,
               SUM(CASE WHEN taux_remboursement > 0 THEN 1 ELSE 0 END) AS nb_rembourses,
               ROUND(100 * AVG(CASE WHEN taux_remboursement > 0 THEN 1 ELSE 0 END), 1) AS pct_rembourses,
               ROUND(percentile_approx(CASE WHEN taux_remboursement > 0 THEN PPV END, 0.5, 10000), 2) AS prix_median_rembourses,
               ROUND(percentile_approx(CASE WHEN taux_remboursement = 0 THEN PPV END, 0.5, 10000), 2) AS prix_median_non_rembourses
        FROM medicaments GROUP BY forme_groupe ORDER BY pct_rembourses DESC
    """,
    # Princeps vs génériques : vue globale
    "princeps_vs_generiques": """
        SELECT PRINCEPS_GENERIQUE, COUNT(*) AS nb_produits,
               ROUND(AVG(PPV), 2) AS prix_moyen,
               ROUND(percentile_approx(PPV, 0.5, 10000), 2) AS prix_median,
               ROUND(100 * AVG(CASE WHEN taux_remboursement > 0 THEN 1 ELSE 0 END), 1) AS pct_rembourses
        FROM medicaments GROUP BY PRINCEPS_GENERIQUE
    """,
    # Produits hospitaliers (PPV = 0, PH > 0) analysés à part : tous les codes EAN
    # (avant dédoublonnage), avec la famille de forme récupérée depuis silver.
    "produits_hospitaliers": """
        SELECT n.CODE, n.NOM, n.DCI1, n.FORME, n.PRESENTATION, n.PRINCEPS_GENERIQUE, n.PH, f.forme_groupe
        FROM nettoye n
        LEFT JOIN (SELECT DISTINCT FORME, forme_groupe FROM medicaments_all) f ON n.FORME = f.FORME
        WHERE n.PPV = 0 ORDER BY n.PH DESC
    """,
    "hospitaliers_par_forme": """
        SELECT f.forme_groupe, COUNT(*) AS nb_produits, ROUND(AVG(n.PH), 2) AS ph_moyen,
               ROUND(percentile_approx(n.PH, 0.5, 10000), 2) AS ph_median
        FROM nettoye n
        LEFT JOIN (SELECT DISTINCT FORME, forme_groupe FROM medicaments_all) f ON n.FORME = f.FORME
        WHERE n.PPV = 0 GROUP BY f.forme_groupe ORDER BY nb_produits DESC
    """,
}


def build_gold(spark):
    config.GOLD.mkdir(parents=True, exist_ok=True)
    for name, query in GOLD_QUERIES.items():
        df = spark.sql(query)
        df.coalesce(1).write.mode("overwrite").parquet(config.spark_path(config.GOLD / name))
        print(f"[gold] {name:28s} {df.count():5d} lignes")


def run(spark, source: str = "auto") -> None:
    """Enchaîne chargement, silver et gold (utilisable depuis le notebook)."""
    load_source(spark, source)
    build_silver(spark)
    build_gold(spark)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["auto", "bronze", "raw"], default="auto")
    args = parser.parse_args()

    spark = get_spark("Preprocessing")
    run(spark, args.source)

    # Aperçu rapide pour contrôle
    spark.read.parquet(config.spark_path(config.GOLD / "kpis")).show(truncate=False)
    spark.read.parquet(config.spark_path(config.GOLD / "prix_par_forme")).show(truncate=False)
    spark.read.parquet(config.spark_path(config.GOLD / "economie_generique")).show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

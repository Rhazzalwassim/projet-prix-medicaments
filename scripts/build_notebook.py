"""Génère notebooks/projet_prix_medicaments.ipynb : notebook commenté en français, exécutable de bout en bout.

Chaque étape du pipeline est précédée d'une cellule « Ce que fait cette cellule » et le code est commenté
ligne par ligne. Les traitements eux-mêmes sont ceux des modules du projet (src/), pour garantir que le notebook
donne exactement les mêmes résultats que run_all.bat.

    python scripts/build_notebook.py
    python -m nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=3600 ^
        --ExecutePreprocessor.kernel_name=prix-medicaments notebooks/projet_prix_medicaments.ipynb
"""
from pathlib import Path

import nbformat as nbf

ROOT = Path(__file__).resolve().parent.parent
nb = nbf.v4.new_notebook()
cells = []


def md(s):
    """Ajoute une cellule de texte (Markdown)."""
    cells.append(nbf.v4.new_markdown_cell(s.strip()))


def code(s):
    """Ajoute une cellule de code Python."""
    cells.append(nbf.v4.new_code_cell(s.strip()))


# =====================================================================================================
# Introduction
# =====================================================================================================
md("""
# Prédiction du prix public de vente (PPV) des médicaments au Maroc

**Module** : Processus décisionnel Big Data · **Réalisé par** : Omar Bourezgui et Wassim Rhazzal ·
**Encadré par** : Pr. Ghizlane Bouahouat

**Source** : « Référentiel des médicaments » (CNOPS 2014), publié sur data.gov.ma :
<https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments>

**Problématique décisionnelle** : peut-on expliquer et prédire le PPV d'un médicament à partir de ses
caractéristiques (forme, DCI, dosage, conditionnement, statut princeps/générique, remboursement) afin de :
- fixer un **prix de référence** pour un nouveau générique ;
- repérer les produits dont le prix est **anormalement élevé** au regard de produits comparables ;
- chiffrer les **économies possibles** par la substitution générique (CNOPS / assurés).

Ce notebook déroule le pipeline de bout en bout :

| Étape | Technologie | Résultat |
|---|---|---|
| 1. Collecte | API CKAN de data.gov.ma | `data/raw/medicaments.csv` |
| 2. Ingestion | Spark Structured Streaming | couche **bronze** (Parquet) |
| 3. Prétraitement | Spark SQL | couches **silver** (produits nettoyés) et **gold** (indicateurs) |
| 4. Modélisation | Spark MLlib | modèle de prix + métriques |
| 5. Restitution | pandas / matplotlib | anomalies de prix, interprétation |
""")

# =====================================================================================================
# 0. Initialisation
# =====================================================================================================
md("""
## 0. Initialisation de Spark (local, Windows)

**Ce que fait cette cellule** : elle localise la racine du projet, importe la configuration (tous les chemins
sont centralisés dans `src/config.py`) et crée **une seule SparkSession** réutilisée par tout le notebook.

`get_spark()` (dans `src/spark_session.py`) règle les points propres à Windows : interpréteur Python des workers,
`HADOOP_HOME` pour winutils, exécution locale sur tous les cœurs (`local[*]`), 4 Go de mémoire, 8 partitions de
shuffle (adapté à un petit jeu de données) et fuseau horaire UTC.
""")
code("""
import sys, json, time, threading
from pathlib import Path

# Racine du projet : le notebook peut être lancé depuis notebooks/ ou depuis la racine
ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
sys.path.insert(0, str(ROOT))            # permet d'importer les modules du projet (src/...)

import pandas as pd                      # pandas sert uniquement à l'affichage des petites tables gold
import matplotlib.pyplot as plt
pd.set_option("display.max_columns", 30); pd.set_option("display.width", 200)

from src import config                   # chemins (pathlib) et paramètres du projet
from src.spark_session import get_spark  # SparkSession configurée pour Windows
spark = get_spark("Notebook-PrixMedicaments")
print("Spark", spark.version, "| racine du projet :", ROOT.name)
""")

# =====================================================================================================
# 1. Collecte
# =====================================================================================================
md("""
## 1. Collecte depuis data.gov.ma

**Ce que fait cette cellule** : elle exécute `scripts/download_data.py`, qui :
1. interroge l'API CKAN du portail (`package_show?id=referentiel-des-medicaments`) pour trouver le fichier xlsx ;
2. le télécharge (ou, si le portail est indisponible, utilise la copie locale en secours) ;
3. le convertit en **CSV UTF-8 séparé par « ; »**, car Spark ne lit pas le format Excel nativement ;
4. affiche un profil rapide (lignes, colonnes, valeurs manquantes) pour vérifier le schéma.
""")
code("""
import runpy
# Exécute le script de collecte comme s'il était lancé en ligne de commande
runpy.run_path(str(ROOT / "scripts" / "download_data.py"), run_name="__main__");
""")

md("""
### Premier contact avec Spark : schéma explicite et contrôles en Spark SQL

**Ce que fait cette cellule** : elle lit le CSV avec un **schéma explicite** (`StructType` des 12 colonnes,
défini dans `src/schema.py`) plutôt que de laisser Spark deviner les types : c'est plus rapide et plus sûr
(un prix est toujours un `double`, un code EAN un `long`). Elle enregistre ensuite le DataFrame comme
**vue temporaire** pour l'interroger en SQL et mesure les pièges du jeu de données.
""")
code("""
from src.schema import MEDICAMENTS_SCHEMA, CSV_OPTIONS   # schéma des 12 colonnes + options CSV (« ; », UTF-8)

brut = (spark.read.options(**CSV_OPTIONS)
        .schema(MEDICAMENTS_SCHEMA)                       # types imposés : pas d'inférence
        .csv(config.spark_path(config.RAW_CSV)))          # chemin converti au format attendu par Spark
brut.createOrReplaceTempView("brut_csv")                  # la table devient interrogeable en SQL
brut.printSchema()

# Contrôles de qualité en Spark SQL
spark.sql(\"\"\"
SELECT COUNT(*)                                            AS lignes,
       SUM(CASE WHEN PPV = 0 THEN 1 ELSE 0 END)            AS ppv_nul,            -- prix public absent
       SUM(CASE WHEN PPV = 0 AND PH > 0 THEN 1 ELSE 0 END) AS hospitaliers,       -- vendus seulement à l'hôpital
       ROUND(AVG(CASE WHEN PRIX_BR = PPV THEN 1 ELSE 0 END) * 100, 1) AS pct_prix_br_egal_ppv,  -- risque de fuite
       ROUND(percentile_approx(PPV, 0.5), 2)               AS ppv_median,
       MAX(PPV)                                            AS ppv_max
FROM brut_csv
\"\"\").show()
""")
md("""
**Lecture** : 208 produits ont un PPV nul mais un prix hospitalier : ce sont des produits réservés à
l'hôpital. Ils sont exclus de l'apprentissage et analysés à part. `PRIX_BR` est égal au PPV dans 88 % des
cas et `PH` en est dérivé : les utiliser comme variables explicatives serait une **fuite de données**
(le modèle « tricherait » avec des prix qui n'existent pas encore pour un nouveau médicament).
""")

# =====================================================================================================
# 2. Streaming
# =====================================================================================================
md("""
## 2. Ingestion temps réel : Spark Structured Streaming (couche bronze)

Le référentiel est un fichier statique : on **simule un flux**. Un simulateur publie le fichier par lots de
200 lignes dans `data/stream_input/`, et Spark surveille ce dossier.

**Ce que fait cette cellule** :
1. `reset_stream.py` vide le dossier d'entrée, la couche bronze et les checkpoints, pour repartir de zéro ;
2. `readStream` déclare la source : dossier CSV, schéma explicite, `maxFilesPerTrigger=1` (**un fichier = un
   micro-lot**) ;
3. une requête SQL ajoute `ingestion_ts` (heure d'arrivée) et `source_file` (lot d'origine) ;
4. **requête 1** : écrit chaque micro-lot en Parquet dans la couche bronze (mode *append*), avec un
   **checkpoint** qui mémorise les fichiers déjà traités (reprise sans doublon après un arrêt) ;
5. **requête 2** : agrégat continu (nombre de produits et PPV moyen par type princeps / générique), en mode
   *complete* (le résultat est recalculé en entier à chaque micro-lot) et stocké en mémoire ;
6. le simulateur est lancé dans un thread (un lot toutes les 0,5 s), et on affiche l'agrégat toutes les 8 s
   pour **voir les chiffres évoluer** pendant que les données arrivent.

En démo, simulateur et ingestion tournent dans deux terminaux séparés (voir README).
""")
code("""
# 1. Repartir d'un état propre (dossier d'entrée, bronze et checkpoints vidés)
runpy.run_path(str(ROOT / "scripts" / "reset_stream.py"), run_name="__main__")

# 2. Source en flux : Spark surveille le dossier et lit un nouveau fichier CSV par micro-lot
flux = (spark.readStream.format("csv").options(**CSV_OPTIONS).schema(MEDICAMENTS_SCHEMA)
        .option("maxFilesPerTrigger", 1)                 # un fichier = un micro-lot
        .load(config.spark_path(config.STREAM_INPUT)))
flux.createOrReplaceTempView("flux_medicaments")        # le flux est lui aussi interrogeable en SQL

# 3. Enrichissement : horodatage d'ingestion et fichier d'origine de chaque ligne
bronze_stream = spark.sql("SELECT *, current_timestamp() AS ingestion_ts, input_file_name() AS source_file "
                          "FROM flux_medicaments")

# 4. Requête 1 : écriture de la couche bronze en Parquet, avec son propre checkpoint
q_bronze = (bronze_stream.writeStream.queryName("bronze_nb").format("parquet").outputMode("append")
            .option("path", config.spark_path(config.BRONZE_TABLE))
            .option("checkpointLocation", config.spark_path(config.CHECKPOINTS / "bronze"))
            .trigger(processingTime="1 second").start())   # Spark vérifie le dossier chaque seconde

# 5. Requête 2 : agrégat continu, recalculé en entier à chaque micro-lot (mode complete)
agg = spark.sql(\"\"\"SELECT PRINCEPS_GENERIQUE, COUNT(*) AS nb_produits,
                         ROUND(AVG(CASE WHEN PPV > 0 THEN PPV END), 2) AS ppv_moyen  -- PPV nuls ignorés
                  FROM flux_medicaments GROUP BY PRINCEPS_GENERIQUE\"\"\")
q_agg = (agg.writeStream.queryName("agg_live").format("memory").outputMode("complete")  # table en mémoire
         .option("checkpointLocation", config.spark_path(config.CHECKPOINTS / "agg_notebook")).start())

# 6. Simulateur dans un thread : il publie 200 lignes toutes les 0,5 s pendant que Spark les consomme
sim = threading.Thread(target=lambda: __import__("subprocess").run(
    [sys.executable, str(ROOT / "scripts" / "stream_simulator.py"), "--interval", "0.5"], capture_output=True))
sim.start()
for i in range(6):                       # 6 instantanés de l'agrégat pendant que le flux arrive
    time.sleep(8)
    print(f"--- t = {8 * (i + 1)} s | micro-lots bronze traités : {q_bronze.lastProgress and q_bronze.lastProgress['batchId']}")
    spark.sql("SELECT * FROM agg_live ORDER BY PRINCEPS_GENERIQUE").show()
""")
md("""
**Ce que fait cette cellule** : elle attend la fin du simulateur, laisse Spark traiter les derniers fichiers
(`processAllAvailable`), arrête proprement les deux requêtes, puis relit la couche bronze en mode *batch* pour
vérifier que **toutes les lignes** sont arrivées (5 917 lignes réparties dans 30 fichiers).
""")
code("""
sim.join()                                           # attendre que le simulateur ait publié tous les lots
q_bronze.processAllAvailable(); q_agg.processAllAvailable()   # traiter les fichiers encore en attente
q_bronze.stop(); q_agg.stop()                        # arrêter proprement les requêtes streaming

# Lecture classique (batch) de la couche bronze pour contrôler le résultat
bronze = spark.read.parquet(config.spark_path(config.BRONZE_TABLE))
print("Lignes en bronze :", bronze.count(), "| fichiers sources :", bronze.select("source_file").distinct().count())
spark.sql("SELECT * FROM agg_live").show()           # état final de l'agrégat continu
bronze.select("CODE", "NOM", "PPV", "ingestion_ts").show(5, truncate=False)
""")

# =====================================================================================================
# 3. Spark SQL
# =====================================================================================================
md("""
## 3. Prétraitement en Spark SQL (couches silver et gold)

Toutes les transformations de `src/preprocessing.py` sont des requêtes `spark.sql` enchaînées sur des vues
temporaires (chaque requête lit la vue produite par la précédente) :

| Étape | Vue produite | Détail |
|---|---|---|
| Nettoyage | `nettoye` | trim, majuscules, `µ` → `MC`, `TAUX_REMBOURSEMENT` → 0/70, `is_generique` |
| Dédoublonnage | `dedup` | `ROW_NUMBER()` sur toutes les colonnes sauf `CODE` (692 doublons : même produit, plusieurs EAN) |
| Features | `features` | dosage en mg, nombre d'unités, volume, masse, conditionnement, famille de forme (182 → 10) |
| Modalités rares | `features_grp` | DCI à moins de 5 produits → `AUTRE` ; unités, conditionnements, formes à moins de 10 → regroupés |
| Silver | Parquet | uniquement les produits avec PPV > 0 |
| Gold | Parquet | une requête SQL d'agrégation par indicateur (prix par forme, économies génériques, etc.) |

**Ce que fait cette cellule** : elle affiche les requêtes SQL réellement exécutées par le pipeline, pour les
lire avant de les lancer.
""")
code("""
from src import preprocessing

# Requêtes Spark SQL du pipeline (définies dans src/preprocessing.py)
print("=== 1. Nettoyage ===", preprocessing.SQL_NETTOYAGE)
print("=== 2. Dédoublonnage (hors CODE) ===", preprocessing.SQL_DEDUP)
print("=== 3. Extraction de variables (extrait) ===", preprocessing.SQL_FEATURES[:2500], "...")
""")
md("""
**Ce que fait cette cellule** : elle exécute tout le prétraitement à partir de la couche bronze
(`preprocessing.run`), puis relit la couche silver et montre, pour quelques produits, les colonnes brutes à
côté des variables extraites (ex. `PRESENTATION` → `nb_unites`, `volume_ml`, `conditionnement`).
""")
code("""
preprocessing.run(spark, source="bronze")            # bronze -> silver -> gold (toutes les requêtes SQL)

silver = spark.read.parquet(config.spark_path(config.SILVER_TABLE))
silver.createOrReplaceTempView("medicaments")         # vue utilisée par les requêtes suivantes
# Colonnes brutes et variables extraites côte à côte
silver.select("NOM", "DCI1", "dci_principale", "DOSAGE1", "UNITE_DOSAGE1", "dosage_mg", "PRESENTATION",
              "nb_unites", "volume_ml", "conditionnement", "forme_groupe", "is_generique",
              "taux_remboursement", "PPV").show(8, truncate=25)
""")
md("""
### Exemple de requête d'agrégation : prix par famille de forme

**Ce que fait cette cellule** : une agrégation Spark SQL (`GROUP BY`) calcule, pour chaque famille de forme, le
nombre de produits, le prix médian (`percentile_approx`), le prix moyen et la part de génériques. Le résultat,
petit, est converti en pandas pour tracer deux graphiques : prix médian par famille et distribution des produits
par tranche de prix (table gold `distribution_prix`).
""")
code("""
gold = lambda n: pd.read_parquet(config.GOLD / n)    # raccourci : lire une table gold (petite) avec pandas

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
md("""
### Princeps vs génériques : économies sur des présentations strictement comparables

**Ce que fait cette cellule** : elle affiche la synthèse (nombre de paires comparables, part des cas où le
générique est moins cher, économie médiane), puis les 20 DCI où le passage au générique fait économiser le plus
par boîte.
""")
code("""
display(gold("economie_generique_synthese"))   # indicateurs globaux
display(gold("economie_generique").head(20))   # top 20 des DCI (table déjà triée par écart en DH)
""")
md("""
**Lecture** : on ne compare que des présentations de même DCI, même dosage, même famille de forme et même
nombre d'unités. Le générique est moins cher dans la grande majorité de ces paires, et l'écart en DH est le
plus élevé sur les traitements coûteux (oncologie, VIH). C'est là que la substitution rapporte le plus à la CNOPS.

**Ce que fait la cellule suivante** : part des produits remboursés par famille de forme, et répartition des
208 produits hospitaliers (PPV = 0).
""")
code("""
display(gold("remboursement_par_forme"))   # % remboursés et prix médians remboursés / non remboursés
display(gold("hospitaliers_par_forme"))    # produits réservés à l'hôpital, par famille
""")

# =====================================================================================================
# 4. MLlib
# =====================================================================================================
md("""
## 4. Machine learning avec Spark MLlib

- **Cible** : `log1p(PPV)`. Le PPV va de 5 à 38 480 DH : le log stabilise la variance, et l'erreur devient
  relative (se tromper de 10 DH n'a pas le même sens sur 20 DH et sur 5 000 DH). On revient en DH avec `expm1`.
- **Variables** : 5 variables catégorielles (famille de forme, forme détaillée, conditionnement, unité, DCI),
  encodées par `StringIndexer` (`handleInvalid="keep"` : une modalité inconnue ne fait pas planter l'API) puis
  `OneHotEncoder` ; logs du dosage, du nombre d'unités, du volume, de la masse et des quantités totales par
  boîte ; indicateurs de valeurs manquantes ; `nb_dci`, `is_generique`, `taux_remboursement`.
- **Pipeline** : le feature engineering est un `SQLTransformer` placé **dans** le `PipelineModel` : l'API n'a qu'à
  fournir les colonnes brutes, et les transformations sont identiques à l'entraînement et en production.
- **Exclus** : `PH`, `PRIX_BR` (fuite de données), `CODE`, `NOM` (identifiants).
- **Protocole** : split 80/20 (seed 42), comparaison LR / RandomForest / GBT, puis `CrossValidator` à 3 folds
  sur le meilleur modèle. Les anomalies utilisent des prédictions **hors échantillon** (chaque produit est prédit
  par un modèle qui ne l'a pas vu).

**Ce que fait cette cellule** : elle affiche les étapes du pipeline GBT, puis lance l'entraînement complet
(`train_model.run`). Comptez environ 12 minutes : la validation croisée entraîne 12 modèles GBT.
""")
code("""
from src import train_model

# Étapes du pipeline : SQLTransformer -> StringIndexer x5 -> OneHotEncoder -> VectorAssembler -> GBTRegressor
print("Étapes du pipeline GBT :", [type(s).__name__ for s in train_model.build_pipelines()["GBT"][0].getStages()])

# Entraînement, évaluation, validation croisée, sauvegarde du modèle et des tables de résultats
resultats = train_model.run(spark)
""")
md("""
**Ce que fait cette cellule** : elle affiche les métriques sur le jeu de test.
- `rmse_log`, `mae_log`, `r2_log` : erreurs et qualité d'ajustement sur l'échelle log (la cible du modèle) ;
- `mae_dh` : erreur absolue moyenne en dirhams ;
- `mape_mediane_pct` : erreur relative médiane (la moitié des produits ont une erreur inférieure) ;
- `part_erreur_moins_20pct` : part des produits prédits à ±20 % près ;
- `retenu` : modèle sauvegardé dans `models/best_model` (celui choisi par la validation croisée).
""")
code("""
m = gold("model_metrics")[["modele", "rmse_log", "mae_log", "r2_log", "mae_dh", "mape_mediane_pct",
                           "part_erreur_moins_20pct", "duree_s", "retenu"]]
display(m)
""")
md("""
**Ce que fait cette cellule** : à gauche, chaque point est un produit du jeu de test (axes en log) : plus les
points sont proches de la diagonale, meilleure est la prédiction. À droite, l'importance des variables du GBT,
modalités regroupées par variable d'origine. Viennent ensuite les erreurs par tranche de prix et par famille de
forme, pour savoir **où** le modèle est fiable.
""")
code("""
p = gold("predictions_test")                          # prédictions du modèle retenu sur le jeu de test
fig, ax = plt.subplots(1, 2, figsize=(14, 5))
ax[0].scatter(p.PPV, p.ppv_predit, s=8, alpha=0.5)
lim = [p.PPV.min(), p.PPV.max()]; ax[0].plot(lim, lim, "k--", lw=1)   # diagonale = prédiction parfaite
ax[0].set_xscale("log"); ax[0].set_yscale("log"); ax[0].set_xlabel("PPV réel (DH)"); ax[0].set_ylabel("PPV prédit (DH)")
ax[0].set_title("Réel vs prédit (test)")

fi = gold("feature_importance_variable")              # importances cumulées par variable d'origine
fi.sort_values("importance").plot.barh(x="variable", y="importance", ax=ax[1], legend=False,
                                       title="Importance des variables")
plt.tight_layout(); plt.show()

display(gold("erreurs_par_tranche")); display(gold("erreurs_par_forme"))   # erreurs par segment
""")

# =====================================================================================================
# 5. Restitution
# =====================================================================================================
md("""
## 5. Restitution décisionnelle : anomalies de prix

**Ce que fait cette cellule** : elle liste les produits dont le prix réel est **au moins 3 fois** le prix attendu
par le modèle, avec au moins 100 DH de surcoût. Le prix attendu vient d'une prédiction hors échantillon. La
colonne `type_signal` distingue deux cas :
- *écart aux produits comparables* : la molécule est connue du modèle, l'écart est donc **actionnable** (à vérifier) ;
- *molécule rare* : peu de produits comparables, le signal reflète surtout la limite du modèle.
""")
code("""
an = gold("anomalies_prix")
print(len(an), "produits ont un PPV au moins 3 fois supérieur au prix attendu (et un surcoût d'au moins 100 DH)")
display(an[["NOM", "DCI1", "FORME", "PRESENTATION", "PRINCEPS_GENERIQUE", "PPV", "ppv_predit",
            "ratio_reel_predit", "type_signal"]].head(15))   # les 15 écarts les plus marqués
display(an.type_signal.value_counts())                        # répartition entre les deux types de signal
""")
md("""
## 6. Interprétation et limites
- La **DCI**, la **forme détaillée** et le **conditionnement** (taille de boîte, volume) expliquent l'essentiel du
  prix : le modèle reproduit la logique d'une fixation administrée des prix.
- L'erreur relative est plus forte aux extrêmes (produits très chers, souvent uniques sur leur DCI). Le modèle
  sert à donner un **ordre de grandeur** et à repérer des écarts, pas à fixer un prix au dirham près.
- Limites : données de 2014, prix réglementés par l'État (pas un marché libre), absence de volumes de vente et
  de coûts, forte cardinalité de la DCI (251 modalités + AUTRE), flux simulé. Voir `rapport/rapport.pdf`.
""")
code("""
spark.stop()   # libère la JVM et la mémoire utilisées par Spark
""")

# Métadonnées : le notebook s'exécute avec le noyau du venv du projet
nb["cells"] = cells
nb["metadata"]["kernelspec"] = {"name": "prix-medicaments", "display_name": "Python (prix-medicaments)",
                                "language": "python"}
out = ROOT / "notebooks" / "projet_prix_medicaments.ipynb"
nbf.write(nb, out)
print("Notebook écrit :", out.relative_to(ROOT))

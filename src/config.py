"""Configuration centrale du projet : tous les chemins passent par pathlib.

Aucun chemin n'est écrit en dur avec des backslashs. Pour Spark, on utilise
`spark_path(p)` qui renvoie un chemin au format POSIX (C:/...).
"""
from pathlib import Path

# Racine du projet = dossier parent de src/
ROOT = Path(__file__).resolve().parent.parent

# --- Source des données ---------------------------------------------------
DATASET_PAGE = "https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments"
CKAN_API = "https://data.gov.ma/data/api/3/action/package_show?id=referentiel-des-medicaments"
# Fichier local de secours (téléchargé manuellement depuis la fiche)
LOCAL_FALLBACK_XLSX = Path.home() / "Downloads" / "ref-des-medicaments-cnops-2014(1).xlsx"

# --- Dossiers de données (architecture médaillon) -----------------------------
DATA = ROOT / "data"
RAW = DATA / "raw"
RAW_XLSX = RAW / "medicaments_cnops_2014.xlsx"
RAW_CSV = RAW / "medicaments.csv"
STREAM_INPUT = DATA / "stream_input"
BRONZE = DATA / "bronze"
BRONZE_TABLE = BRONZE / "medicaments"
SILVER = DATA / "silver"
SILVER_TABLE = SILVER / "medicaments"
SILVER_ALL = SILVER / "medicaments_all"  # toutes les lignes (y compris PPV = 0)
GOLD = DATA / "gold"
CHECKPOINTS = DATA / "checkpoints"
STREAM_STATUS = DATA / "stream_status.json"

# --- Modèles ------------------------------------------------------------------
MODELS = ROOT / "models"
BEST_MODEL = MODELS / "best_model"

# Séparateur du CSV produit par le script de collecte
CSV_SEP = ";"

# Paramètres du simulateur de flux
STREAM_BATCH_SIZE = 200
STREAM_INTERVAL_S = 3
SEED = 42

# Paramètres Windows / Hadoop
HADOOP_HOME_DEFAULT = Path("C:/hadoop")


def spark_path(p: Path) -> str:
    """Convertit un Path en chaîne utilisable par Spark (slashs POSIX)."""
    return Path(p).resolve().as_posix()


def ensure_dirs() -> None:
    """Crée les dossiers de travail s'ils n'existent pas."""
    for d in (RAW, STREAM_INPUT, BRONZE, SILVER, GOLD, CHECKPOINTS, MODELS):
        d.mkdir(parents=True, exist_ok=True)

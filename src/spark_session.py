"""Création d'une SparkSession locale configurée pour Windows."""
import os
import sys
from pathlib import Path

# Permet l'import "from src.config import ..." depuis n'importe quel script
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src import config  # noqa: E402


def _setup_windows_env() -> None:
    """Prépare les variables d'environnement nécessaires sous Windows.

    - PYSPARK_PYTHON / PYSPARK_DRIVER_PYTHON : les workers utilisent le Python du venv.
    - HADOOP_HOME : Spark a besoin de winutils.exe + hadoop.dll pour écrire
      des fichiers (Parquet, checkpoints). Si la variable n'est pas définie mais
      que C:/hadoop existe, on la fixe pour le processus courant.
    """
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    if os.name == "nt":
        hadoop_home = Path(os.environ.get("HADOOP_HOME") or config.HADOOP_HOME_DEFAULT)
        winutils = hadoop_home / "bin" / "winutils.exe"
        if not winutils.exists():
            raise RuntimeError(
                f"winutils.exe introuvable dans {winutils.parent}. "
                "Placez winutils.exe et hadoop.dll (Hadoop 3.3.x) dans C:/hadoop/bin "
                "puis définissez HADOOP_HOME=C:/hadoop (voir README)."
            )
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        bin_dir = str(hadoop_home / "bin")
        if bin_dir not in os.environ.get("PATH", ""):
            os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")


def get_spark(app_name: str = "PrixMedicaments"):
    """Renvoie (ou crée) la SparkSession partagée."""
    _setup_windows_env()
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        # Évite un avertissement fréquent avec Arrow et pandas
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        # Pile plus grande : évite les StackOverflowError du GBT (lignage long)
        .config("spark.driver.extraJavaOptions", "-Xss16m")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    # Répertoire de checkpoint : le GBT y coupe son lignage toutes les 10 itérations
    (config.CHECKPOINTS / "ml").mkdir(parents=True, exist_ok=True)
    spark.sparkContext.setCheckpointDir(config.spark_path(config.CHECKPOINTS / "ml"))
    return spark

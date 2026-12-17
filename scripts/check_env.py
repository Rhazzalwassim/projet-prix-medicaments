"""Vérifie les prérequis Windows avant de lancer le pipeline : Python 3.10+, Java 17 et winutils.

Appelé en tout premier par run_all.bat. S'il manque quelque chose, le script affiche un message clair
(ce qui manque et comment le corriger) et se termine avec le code 1, ce qui arrête run_all.bat.

Usage : python scripts/check_env.py
"""
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

# Valeur par défaut de HADOOP_HOME, la même que dans src/config.py
HADOOP_HOME_DEFAUT = Path("C:/hadoop")


def verifier_python():
    """Renvoie un message d'erreur si la version de Python ne convient pas, sinon None."""
    v = sys.version_info
    if (v.major, v.minor) < (3, 10):
        return (f"Python {v.major}.{v.minor} détecté : il faut Python 3.10 ou plus récent (3.11 recommandé). "
                "Installez-le depuis python.org, puis recréez le venv.")
    return None


def verifier_java():
    """Spark 3.5 a besoin de Java 17 (ou 11/8). On lit la version renvoyée par `java -version`."""
    if not shutil.which("java"):
        return ("Java introuvable dans le PATH. Installez un JDK 17 (par exemple Eclipse Temurin 17), "
                "puis ouvrez un nouveau terminal.")
    # `java -version` écrit sa sortie sur stderr
    sortie = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr
    m = re.search(r'version "(\d+)(?:\.(\d+))?', sortie)
    if not m:
        return f"Impossible de lire la version de Java : {sortie.strip()[:200]}"
    majeure = int(m.group(1))
    if majeure == 1:  # anciennes versions notées « 1.8 »
        majeure = int(m.group(2))
    if majeure not in (8, 11, 17):
        return (f"Java {majeure} détecté : PySpark 3.5 est validé avec Java 17 (ou 11/8). "
                "Installez un JDK 17 et placez-le en premier dans le PATH (ou définissez JAVA_HOME).")
    if majeure != 17:
        print(f"[env] Avertissement : Java {majeure} détecté, Java 17 est recommandé.")
    return None


def verifier_winutils():
    """Sous Windows, Hadoop a besoin de winutils.exe et hadoop.dll pour écrire des fichiers (Parquet)."""
    if os.name != "nt":
        return None
    hadoop_home = Path(os.environ.get("HADOOP_HOME", HADOOP_HOME_DEFAUT))
    if not (hadoop_home / "bin" / "winutils.exe").exists():
        return (f"winutils.exe introuvable dans {hadoop_home / 'bin'}. Placez winutils.exe et hadoop.dll "
                "(Hadoop 3.3.x) dans C:\\hadoop\\bin, puis lancez : setx HADOOP_HOME \"C:\\hadoop\" (voir README).")
    return None


def main() -> int:
    # On lance les trois vérifications et on garde uniquement les messages d'erreur
    erreurs = [e for e in (verifier_python(), verifier_java(), verifier_winutils()) if e]
    if erreurs:
        print("[env] Prérequis manquants, le pipeline ne peut pas démarrer :")
        for e in erreurs:
            print("  -", e)
        return 1
    print(f"[env] OK : Python {sys.version.split()[0]}, Java et winutils présents.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

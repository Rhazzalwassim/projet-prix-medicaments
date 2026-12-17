"""Étape 0 - Collecte du « Référentiel des médicaments » (CNOPS 2014).

Source officielle (fiche du jeu de données) :
    https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments

1. Interroge l'API CKAN de data.gov.ma pour trouver la ressource xlsx.
2. En cas d'échec (réseau, API indisponible), copie le fichier local de secours.
3. Convertit le xlsx en CSV UTF-8 (séparateur « ; ») lisible par Spark.
4. Affiche un profil rapide pour vérifier le schéma attendu.

Pandas n'est utilisé ici que pour la conversion xlsx -> csv (Spark ne lit pas
le format xlsx nativement).
"""
import shutil
import sys
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import config  # noqa: E402

EXPECTED_COLUMNS = [
    "CODE", "NOM", "DCI1", "DOSAGE1", "UNITE_DOSAGE1", "FORME", "PRESENTATION",
    "PPV", "PH", "PRIX_BR", "PRINCEPS_GENERIQUE", "TAUX_REMBOURSEMENT",
]


def download_from_ckan() -> bool:
    """Télécharge le fichier via l'API CKAN. Renvoie True si succès."""
    try:
        print(f"[collecte] Appel de l'API CKAN : {config.CKAN_API}")
        r = requests.get(config.CKAN_API, timeout=20, headers={"User-Agent": "projet-etudiant-bigdata"})
        r.raise_for_status()
        resources = r.json()["result"]["resources"]
        # On cherche la ressource Excel
        xlsx = [res for res in resources
                if str(res.get("format", "")).lower() in ("xlsx", "xls")
                or str(res.get("url", "")).lower().endswith((".xlsx", ".xls"))]
        if not xlsx:
            print("[collecte] Aucune ressource xlsx trouvée dans la fiche.")
            return False
        url = xlsx[0]["url"]
        print(f"[collecte] Téléchargement de {url}")
        f = requests.get(url, timeout=60, headers={"User-Agent": "projet-etudiant-bigdata"})
        f.raise_for_status()
        if not f.content[:2] == b"PK":  # un xlsx est une archive zip
            print("[collecte] Le contenu reçu n'est pas un fichier xlsx valide.")
            return False
        config.RAW_XLSX.write_bytes(f.content)
        print(f"[collecte] OK : {config.RAW_XLSX.relative_to(config.ROOT)} ({len(f.content)/1024:.0f} Ko)")
        return True
    except Exception as exc:  # réseau, JSON, HTTP...
        print(f"[collecte] Échec du téléchargement CKAN : {exc}")
        return False


def use_local_fallback() -> None:
    """Copie le fichier local de secours dans data/raw (nom sans parenthèses)."""
    src = config.LOCAL_FALLBACK_XLSX
    if not src.exists():
        sys.exit(f"[collecte] ERREUR : ni l'API ni le fichier local ({src}) ne sont disponibles.\n"
                 f"Téléchargez le fichier depuis {config.DATASET_PAGE}")
    shutil.copyfile(src, config.RAW_XLSX)
    print(f"[collecte] Fichier local copié : {src.name} -> {config.RAW_XLSX.relative_to(config.ROOT)}")


def convert_to_csv() -> pd.DataFrame:
    """Convertit le xlsx en CSV UTF-8 séparé par « ; »."""
    df = pd.read_excel(config.RAW_XLSX, sheet_name=0, engine="openpyxl", dtype={"CODE": "Int64"})
    df.columns = [c.strip() for c in df.columns]
    df.to_csv(config.RAW_CSV, sep=config.CSV_SEP, index=False, encoding="utf-8")
    print(f"[collecte] CSV écrit : {config.RAW_CSV.relative_to(config.ROOT)}")
    return df


def profile(df: pd.DataFrame) -> None:
    """Profil rapide pour confirmer le schéma."""
    print("\n===== PROFIL DU JEU DE DONNÉES =====")
    print(f"Lignes : {len(df)}  |  Colonnes : {df.shape[1]}")
    missing = set(EXPECTED_COLUMNS) - set(df.columns)
    print("Schéma conforme." if not missing else f"COLONNES MANQUANTES : {missing}")
    summary = pd.DataFrame({
        "type": df.dtypes.astype(str),
        "distinct": df.nunique(),
        "manquants": df.isna().sum(),
    })
    print(summary.to_string())
    print(f"\nPPV : médiane={df['PPV'].median():.2f} DH, max={df['PPV'].max():.2f} DH, "
          f"nb PPV=0 : {(df['PPV'] == 0).sum()}")
    print(f"PPV=0 et PH>0 (produits hospitaliers) : {((df['PPV'] == 0) & (df['PH'] > 0)).sum()}")
    print(f"PRIX_BR == PPV : {(df['PRIX_BR'] == df['PPV']).mean():.1%}")
    print(f"Doublons hors CODE : {df.drop(columns='CODE').duplicated().sum()}")
    print("PRINCEPS_GENERIQUE :", df["PRINCEPS_GENERIQUE"].value_counts().to_dict())
    print("TAUX_REMBOURSEMENT :", df["TAUX_REMBOURSEMENT"].value_counts().to_dict())


def main() -> None:
    config.ensure_dirs()
    print(f"Fiche source : {config.DATASET_PAGE}")
    if not download_from_ckan():
        use_local_fallback()
    df = convert_to_csv()
    profile(df)


if __name__ == "__main__":
    main()

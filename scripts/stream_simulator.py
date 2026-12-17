"""Simulateur de flux : publie le référentiel par micro-lots dans data/stream_input/.

Chaque lot (200 lignes par défaut) est écrit toutes les 3 secondes, dans un ordre
aléatoire reproductible (seed). Spark Structured Streaming surveille le dossier.

Écriture atomique : le fichier est d'abord écrit sous un nom commençant par « . »
(ignoré par Spark), puis renommé. Spark ne lit donc jamais un fichier incomplet.

Usage :
    python scripts/stream_simulator.py                 # 200 lignes / 3 s
    python scripts/stream_simulator.py --interval 0    # tout d'un coup (mode rapide)
"""
import argparse
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import config  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulateur de flux de médicaments")
    parser.add_argument("--batch-size", type=int, default=config.STREAM_BATCH_SIZE)
    parser.add_argument("--interval", type=float, default=config.STREAM_INTERVAL_S)
    parser.add_argument("--seed", type=int, default=config.SEED)
    args = parser.parse_args()

    if not config.RAW_CSV.exists():
        sys.exit("CSV introuvable : lancez d'abord scripts/download_data.py")

    config.STREAM_INPUT.mkdir(parents=True, exist_ok=True)
    # Lecture en texte brut : on republie les lignes telles quelles
    df = pd.read_csv(config.RAW_CSV, sep=config.CSV_SEP, dtype=str, keep_default_na=False)
    df = df.sample(frac=1.0, random_state=args.seed).reset_index(drop=True)

    n_batches = (len(df) + args.batch_size - 1) // args.batch_size
    print(f"[simulateur] {len(df)} lignes -> {n_batches} lots de {args.batch_size} "
          f"toutes les {args.interval}s dans {config.STREAM_INPUT}")
    for i in range(n_batches):
        chunk = df.iloc[i * args.batch_size:(i + 1) * args.batch_size]
        final = config.STREAM_INPUT / f"lot_{i + 1:04d}.csv"
        tmp = config.STREAM_INPUT / f".lot_{i + 1:04d}.csv.tmp"
        chunk.to_csv(tmp, sep=config.CSV_SEP, index=False, encoding="utf-8")
        tmp.replace(final)  # renommage atomique
        print(f"[simulateur] lot {i + 1}/{n_batches} publié ({len(chunk)} lignes)")
        if args.interval > 0 and i < n_batches - 1:
            time.sleep(args.interval)
    print("[simulateur] Terminé.")


if __name__ == "__main__":
    main()

"""Remet à zéro la démo streaming : vide stream_input, bronze et les checkpoints."""
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import config  # noqa: E402

TARGETS = [config.STREAM_INPUT, config.BRONZE, config.CHECKPOINTS]
FILES = [config.STREAM_STATUS]
GOLD_STREAM = [config.GOLD / "stream_agg_forme", config.GOLD / "stream_agg_pg"]


def main() -> None:
    for d in TARGETS + GOLD_STREAM:
        if d.exists():
            shutil.rmtree(d)
            print(f"[reset] supprimé : {d.relative_to(config.ROOT)}")
    for d in TARGETS:
        d.mkdir(parents=True, exist_ok=True)
    for f in FILES:
        if f.exists():
            f.unlink()
            print(f"[reset] supprimé : {f.relative_to(config.ROOT)}")
    print("[reset] Prêt pour rejouer la démo streaming.")


if __name__ == "__main__":
    main()

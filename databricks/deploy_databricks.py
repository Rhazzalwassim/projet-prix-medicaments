"""Déploie et exécute le notebook Databricks avec la CLI Databricks (profil DEFAULT déjà authentifié).

1. crée le schéma et le Volume Unity Catalog, envoie data/raw/medicaments.csv ;
2. convertit databricks/prix_medicaments_databricks.py (format source) en .ipynb en fixant
   l'environnement serverless (version 4 : Spark 4, MLlib via Spark Connect), puis l'importe ;
3. soumet un run serverless (tâche notebook sans cluster), le suit et enregistre le résumé
   dans databricks/resultats_databricks.json.

Aucun jeton n'est lu ni écrit ici : la CLI utilise ~/.databrickscfg.
Usage : python databricks/deploy_databricks.py [--env 4] [--no-run]
"""
import argparse
import base64
import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "databricks" / "prix_medicaments_databricks.py"
CSV = ROOT / "data" / "raw" / "medicaments.csv"
OUT = ROOT / "databricks" / "resultats_databricks.json"
CATALOG, SCHEMA, VOLUME = "workspace", "prix_medicaments", "donnees"
CLI = shutil.which("databricks") or str(Path.home() / "AppData/Local/Microsoft/WinGet/Packages/"
                                        "Databricks.DatabricksCLI_Microsoft.Winget.Source_8wekyb3d8bbwe/databricks.exe")


def cli(*args, check=True):
    r = subprocess.run([CLI, *args], capture_output=True, text=True, encoding="utf-8")
    if check and r.returncode != 0:
        sys.exit(f"databricks {' '.join(args[:3])} : {r.stderr.strip()[:500]}")
    return r


def source_to_ipynb(env_version: str) -> dict:
    """Format source Databricks (# COMMAND ---------- / # MAGIC) -> notebook Jupyter."""
    text = SRC.read_text(encoding="utf-8").replace("# Databricks notebook source\n", "", 1)
    cells = []
    for block in text.split("# COMMAND ----------"):
        lines = block.strip("\n").splitlines()
        if not lines:
            continue
        if all(l.startswith("# MAGIC") for l in lines):
            body = "\n".join(l[len("# MAGIC "):] if l.startswith("# MAGIC ") else l[len("# MAGIC"):] for l in lines)
            if body.startswith("%md"):
                cells.append({"cell_type": "markdown", "metadata": {}, "source": body[3:].lstrip(" \n")})
                continue
            src = body  # %sql : cellule de code avec la commande magique
        else:
            src = "\n".join(lines)
        cells.append({"cell_type": "code", "execution_count": None, "metadata": {}, "outputs": [], "source": src})
    return {"nbformat": 4, "nbformat_minor": 0, "cells": cells,
            "metadata": {"language_info": {"name": "python"},
                         "application/vnd.databricks.v1+notebook": {
                             "language": "python", "notebookName": "prix_medicaments_databricks",
                             "environmentMetadata": {"base_environment": "", "client": env_version,
                                                     "environment_version": env_version}}}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default="4", help="version de l'environnement serverless")
    ap.add_argument("--no-run", action="store_true")
    ap.add_argument("--run-id", type=int, help="reprendre le suivi d'un run déjà soumis")
    a = ap.parse_args()
    if a.run_id:
        return follow(a.run_id, a.env, time.time())

    me = json.loads(cli("current-user", "me", "-o", "json").stdout)["userName"]
    nb_path = f"/Users/{me}/prix_medicaments_databricks"
    cli("schemas", "create", SCHEMA, CATALOG, check=False)                 # déjà existant : ignoré
    cli("volumes", "create", CATALOG, SCHEMA, VOLUME, "MANAGED", check=False)
    cli("fs", "cp", str(CSV), f"dbfs:/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/medicaments.csv", "--overwrite")
    print("[dbx] CSV envoyé dans le Volume")

    with tempfile.TemporaryDirectory() as tmp:
        ipynb = Path(tmp) / "prix_medicaments_databricks.ipynb"
        ipynb.write_text(json.dumps(source_to_ipynb(a.env), ensure_ascii=False), encoding="utf-8")
        cli("workspace", "import", nb_path, "--file", str(ipynb), "--format", "JUPYTER", "--overwrite")
    print(f"[dbx] notebook importé (environnement serverless {a.env})")
    if a.no_run:
        return

    job = {"run_name": "prix_medicaments_serverless",
           "tasks": [{"task_key": "pipeline", "timeout_seconds": 5400,
                      "notebook_task": {"notebook_path": nb_path, "source": "WORKSPACE"}}]}
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as f:
        json.dump(job, f)
    run_id = json.loads(cli("jobs", "submit", "--json", f"@{f.name}", "--no-wait", "-o", "json").stdout)["run_id"]
    print(f"[dbx] run soumis : {run_id}")
    follow(run_id, a.env, time.time())


def follow(run_id, env, t0):
    """Suit le run jusqu'à la fin (erreurs réseau passagères ignorées) et enregistre le résumé."""
    while True:
        time.sleep(30)
        r = cli("jobs", "get-run", str(run_id), "-o", "json", check=False)
        if r.returncode != 0:
            print("[dbx] erreur réseau passagère, nouvel essai :", r.stderr.strip()[:120], flush=True)
            continue
        run = json.loads(r.stdout)
        st = run["state"]
        print(f"[dbx] {int(time.time() - t0)} s : {st['life_cycle_state']} {st.get('result_state', '')}", flush=True)
        if st["life_cycle_state"] in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
            break
    task_id = run["tasks"][-1]["run_id"]
    out = json.loads(cli("jobs", "get-run-output", str(task_id), "-o", "json").stdout)
    if st.get("result_state") != "SUCCESS":
        print("[dbx] ERREUR :", out.get("error"))
        print((out.get("error_trace") or "")[:3000])
        sys.exit(1)
    resume = json.loads(out["notebook_output"]["result"])
    resume.update(run_id=run_id, duree_suivi_s=int(time.time() - t0), environnement_serverless=env,
                  run_page_url=run.get("run_page_url"))
    OUT.write_text(json.dumps(resume, ensure_ascii=False, indent=1), encoding="utf-8")
    print("[dbx] résumé :", OUT.relative_to(ROOT))
    print(json.dumps(resume, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()

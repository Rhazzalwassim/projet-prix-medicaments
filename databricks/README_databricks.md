# Exécution sur Databricks Free Edition (bonus)

Le notebook `prix_medicaments_databricks.py` est au format *source* Databricks (cellules séparées par
`# COMMAND ----------`). Il reprend le pipeline local avec les outils natifs de la plateforme :

| Local (Windows) | Databricks |
|---|---|
| dossier `data/stream_input` + `readStream.csv` | Volume Unity Catalog + **Auto Loader** (`cloudFiles`) |
| Parquet (bronze / silver / gold) | **Tables Delta** (`bronze_medicaments`, `silver_medicaments`, `gold_*`) |
| `df.show()` | `display()` (graphiques intégrés) |
| `models/best_model` | `/Volumes/<catalog>/<schema>/<volume>/models/best_model` |

## Méthode utilisée : CLI Databricks (exécutée le 17/12/2026)

```powershell
winget install Databricks.DatabricksCLI
```
```powershell
databricks auth login --host https://<votre-workspace>.cloud.databricks.com
```
```powershell
python databricks\deploy_databricks.py
```
```powershell
python databricks\fill_rapport_databricks.py
```

`deploy_databricks.py` crée le schéma et le Volume, envoie le CSV, importe le notebook avec l'**environnement
serverless 4** et lance un run serverless (`jobs submit`). Il suit le run puis écrit le résumé dans
`databricks/resultats_databricks.json`. Si la connexion réseau coupe pendant le suivi, reprenez avec
`python databricks\deploy_databricks.py --run-id <id>`. Le second script recopie ces résultats dans la section 7
du rapport.

## Méthode manuelle (interface web)

1. Créez un compte sur **Databricks Free Edition** : <https://www.databricks.com/learn/free-edition>.
2. Dans *Catalog*, sélectionnez le catalogue `workspace`, puis créez le schéma `prix_medicaments` et le
   volume `donnees`. Le notebook les crée aussi automatiquement s'ils n'existent pas.
3. Ouvrez le volume, cliquez sur **Upload to this volume** et importez `data/raw/medicaments.csv`
   (généré en local par `python scripts/download_data.py`).
   *Variante* : si le compute a accès à Internet, la cellule « 0. Collecte » télécharge le fichier
   directement depuis data.gov.ma.
4. *Workspace* → **Import** → *File* → choisissez `databricks/prix_medicaments_databricks.py`.
5. Attachez le notebook au compute **Serverless**. Dans le panneau *Environment* (à droite), choisissez
   **Environment version 4**, sinon MLlib est refusé (`... is not whitelisted`). Cliquez ensuite sur **Run all**.
6. Pour la démo :
   - la cellule *Bronze* montre l'ingestion en flux (Auto Loader, un fichier par micro-lot) ;
   - les cellules `%sql` montrent les tables gold ;
   - la cellule « Réel vs prédit » se visualise avec `display()` → *+ Visualization* → *Scatter*.

## Remarques

- Free Edition n'offre que du compute *serverless*. Les déclencheurs streaming en continu n'y sont
  pas disponibles : on utilise donc `trigger(availableNow=True)`, qui traite tous les fichiers en
  attente, un par micro-lot, puis s'arrête. Pour rejouer la démo, réexécutez la cellule
  « 1. Flux simulé », qui vide le dossier d'arrivée et les checkpoints.
- MLlib en serverless : l'environnement par défaut refuse `pyspark.ml` (classes Py4J non autorisées). Il faut
  l'environnement 4 (Spark Connect). La validation croisée demande en plus `SPARKML_TEMP_DFS_PATH`, qui doit
  pointer vers un Volume ; le notebook la définit lui-même.
- Les tables Delta créées sont consultables dans *Catalog* → `workspace.prix_medicaments`.

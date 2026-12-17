# Prédiction du prix public de vente (PPV) des médicaments au Maroc

Mini-projet du module **Processus décisionnel Big Data** (5e année IA & Data, 2026-2027).

**Réalisé par :** Omar Bourezgui et Wassim Rhazzal · **Encadré par :** Pr. Ghizlane Bouahouat · Soutenance : 18/12/2026

- **Données** : « Référentiel des médicaments » (CNOPS 2014), sur data.gov.ma :
  <https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments>
- **Pile technique** : Spark Structured Streaming → Spark SQL (bronze / silver / gold) → Spark MLlib →
  API FastAPI (backend Spark) → interface Streamlit. Version bonus sur Databricks (Delta + Auto Loader).

```
projet-prix-medicaments/
├── data/{raw,stream_input,bronze,silver,gold,checkpoints}/
├── scripts/   download_data.py · stream_simulator.py · reset_stream.py · build_notebook.py
├── src/       config.py · spark_session.py · schema.py · streaming_ingest.py · preprocessing.py · train_model.py
├── api/main.py                 backend FastAPI (seul processus qui utilise Spark)
├── app/streamlit_app.py        interface en 6 pages (appelle l'API)
├── models/best_model           PipelineModel MLlib sauvegardé
├── notebooks/projet_prix_medicaments.ipynb
├── databricks/                 notebook Databricks + README d'import
├── rapport/rapport.md
└── requirements.txt · run_all.bat
```

## 1. Prérequis (Windows 10/11)

| Outil | Version | Vérification |
|---|---|---|
| Java | 17 (Temurin conseillé), `JAVA_HOME` défini | `java -version` |
| Python | 3.10 ou plus (testé avec 3.11) | `python --version` |
| PySpark | 3.5.x (installé par pip) | — |
| winutils | `C:\hadoop\bin\winutils.exe` + `hadoop.dll` (Hadoop 3.3.x) | `C:\hadoop\bin\winutils.exe ls C:\` |

### winutils / HADOOP_HOME

Sous Windows, Spark a besoin de `winutils.exe` et `hadoop.dll` pour **écrire** des fichiers (Parquet,
checkpoints du streaming). Sans eux, on obtient `HADOOP_HOME and hadoop.home.dir are unset` ou
`UnsatisfiedLinkError: NativeIO$Windows.access0`.

1. Téléchargez `winutils.exe` et `hadoop.dll` (dépôt GitHub `cdarlint/winutils`, dossier `hadoop-3.3.5/bin`)
   dans `C:\hadoop\bin`.
2. Définissez les variables d'environnement, puis ouvrez un **nouveau** terminal :
   ```powershell
   setx HADOOP_HOME "C:\hadoop"
   setx PATH "$env:PATH;C:\hadoop\bin"
   ```
3. Si `UnsatisfiedLinkError` persiste, copiez `hadoop.dll` dans `C:\Windows\System32` (en administrateur).

`src/spark_session.py` fixe de toute façon `HADOOP_HOME=C:\hadoop` pour le processus si la variable est absente,
et s'arrête avec un message clair si `winutils.exe` est introuvable.

> **Chemins longs** : placez le projet dans un dossier court (par ex. `C:\projets\projet-prix-medicaments`).
> Sous un chemin très long, Windows dépasse la limite de 260 caractères et `pyarrow` échoue avec
> « Nom de fichier ou extension trop long ».

## 2. Installation

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

## 3. Lancement en une commande

```powershell
.\run_all.bat
```

Le script enchaîne : collecte → publication des lots + ingestion streaming (`availableNow`) →
prétraitement Spark SQL → entraînement MLlib. Le tout prend environ 16 min, dont 13 pour le ML, sur une machine
à 16 cœurs. Il ouvre ensuite deux fenêtres : **API** sur <http://localhost:8000/docs> (prête environ 30 s après son
démarrage) et **Streamlit** sur <http://localhost:8501>.

`.\run_all.bat --pipeline-only` exécute le pipeline sans lancer l'application.

## Résultats obtenus (test sur 972 produits)

| Modèle | R² (log) | RMSE (log) | MAE (DH) | Erreur relative médiane |
|---|---|---|---|---|
| Régression linéaire | 0,615 | 0,771 | 159,9 | 43,0 % |
| RandomForest | 0,609 | 0,777 | 160,5 | 43,0 % |
| GBT (paramètres par défaut) | 0,675 | 0,709 | 153,1 | 36,2 % |
| **GBT (CV 3 folds) – retenu** | 0,656 | 0,729 | 157,0 | 39,9 % |

Détails et interprétation : [rapport/rapport.md](rapport/rapport.md).

## 4. Lancement étape par étape (commandes de la démo)

Dans chaque terminal : `cd` vers le dossier du projet, puis `.venv\Scripts\activate`.

```powershell
# Étape 0 - collecte (API CKAN de data.gov.ma, fichier local en secours) + profil
python scripts\download_data.py

# Étape 1 - streaming : remise à zéro puis DEUX terminaux
python scripts\reset_stream.py
#   Terminal A (ingestion Spark, Ctrl+C pour arrêter) :
python src\streaming_ingest.py
#   Terminal B (simulateur : 200 lignes toutes les 3 s) :
python scripts\stream_simulator.py

# Étape 2 - Spark SQL : silver + gold (lit bronze s'il est complet, sinon le CSV)
python src\preprocessing.py

# Étape 3 - MLlib : 3 modèles + validation croisée + anomalies
python src\train_model.py

# Étape 4 - application : API puis interface (deux terminaux)
uvicorn api.main:app --port 8000
streamlit run app\streamlit_app.py
```

Pour rejouer la démo streaming : `python scripts\reset_stream.py`, puis relancez les terminaux A et B.
La page « 2. Flux streaming » de Streamlit (avec rafraîchissement automatique) suit l'ingestion en direct.

### Notebook

Le notebook doit tourner avec le Python du venv (qui contient pyspark et pyarrow). Enregistrez une fois
le noyau du projet :
```powershell
python -m ipykernel install --sys-prefix --name prix-medicaments --display-name "Python (prix-medicaments)"
```
Ensuite, ouvrez-le dans Jupyter (`jupyter lab`), choisissez le noyau « Python (prix-medicaments) » et exécutez
toutes les cellules (environ 15 min, car il réentraîne les modèles). En ligne de commande :
```powershell
python -m nbconvert --to notebook --execute --inplace --ExecutePreprocessor.kernel_name=prix-medicaments --ExecutePreprocessor.timeout=2400 notebooks\projet_prix_medicaments.ipynb
```
`scripts\build_notebook.py` régénère le notebook vierge à partir de sa source.

### Databricks (bonus)

Voir [databricks/README_databricks.md](databricks/README_databricks.md).

## 5. Endpoints de l'API

| Méthode | Route | Rôle |
|---|---|---|
| POST | `/predict` | PPV prédit + version princeps / générique |
| GET | `/stats/{nom}` | table gold (`kpis`, `prix_par_forme`, `economie_generique`, `top20_chers`, `distribution_prix`, `remboursement_par_forme`, `produits_hospitaliers`, `anomalies_prix`…) |
| GET | `/metrics` | métriques, erreurs par segment, importance des features |
| GET | `/stream/status` | état du flux (dernier micro-lot, lignes bronze, agrégats) |
| GET | `/options` | modalités valides pour le simulateur |

Exemple :
```powershell
Invoke-RestMethod -Method Post http://localhost:8000/predict -ContentType "application/json" -Body '{"forme_groupe":"COMPRIME","dci_principale":"AMOXICILLINE","dosage":1,"unite_dosage":"G","nb_unites":12,"is_generique":true,"taux_remboursement":70}'
```

## 6. Dépannage

| Symptôme | Correction |
|---|---|
| `HADOOP_HOME and hadoop.home.dir are unset` | voir la section winutils ci-dessus |
| `UnsatisfiedLinkError … NativeIO$Windows.access0` | `hadoop.dll` absent ou d'une autre version : utilisez les deux fichiers de Hadoop 3.3.x, et copiez `hadoop.dll` dans `System32` si besoin |
| `Python worker failed to connect back` | lancer depuis le venv activé ; `spark_session.py` fixe `PYSPARK_PYTHON` |
| `pyarrow … Nom de fichier ou extension trop long` | déplacer le projet vers un chemin court |
| Port 4040 occupé | message sans gravité : Spark prend le port 4041 |
| Streaming qui ne relit pas les fichiers | les checkpoints mémorisent les fichiers déjà lus : `python scripts\reset_stream.py` |

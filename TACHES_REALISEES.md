# Tâches réalisées : liste de vérification

Projet : prédiction du PPV des médicaments au Maroc (CNOPS 2014, data.gov.ma).
Groupe : Omar Bourezgui et Wassim Rhazzal · Encadrante : Pr. Ghizlane Bouahouat · Soutenance : 18/12/2026.

Légende : ✅ exécuté et vérifié · ⚠️ écrit mais non exécuté · [ ] à faire

---

## 0. Environnement Windows
| # | Tâche | Vérification | Résultat |
|---|---|---|---|
| 0.1 | Java 17 et Python 3.11 | `java -version` ; `python --version` | ✅ Temurin 17.0.20.1, Python 3.11.9 |
| 0.2 | winutils.exe + hadoop.dll (Hadoop 3.3.5) dans `C:\hadoop\bin` | `C:\hadoop\bin\winutils.exe ls C:\` | ✅ |
| 0.3 | `spark_session.py` : PYSPARK_PYTHON, HADOOP_HOME automatique, `local[*]`, 4g, 8 partitions, UTC, logs WARN, `-Xss16m`, checkpoint dir | lire `src/spark_session.py` | ✅ |
| 0.4 | Chemins en `pathlib` (`src/config.py`), passés à Spark avec `.as_posix()` | lire `src/config.py` | ✅ |
| 0.5 | `requirements.txt` (`pyspark==3.5.*`) + `requirements-livrables.txt` (rapport, slides) | `pip install -r ...` | ✅ PySpark 3.5.10 |

## 1. Collecte (data.gov.ma)
| # | Tâche | Vérification | Résultat |
|---|---|---|---|
| 1.1 | `scripts/download_data.py` : API CKAN, puis fichier local en secours | `python scripts\download_data.py` | ✅ téléchargé via CKAN (518 Ko) |
| 1.2 | xlsx → `data/raw/medicaments.csv` (UTF-8, « ; ») | fichiers présents | ✅ |
| 1.3 | Profil du schéma | sortie du script | ✅ 5 917 × 12, 208 PPV = 0, 692 doublons, PRIX_BR = PPV dans 88,4 % des cas |
| 1.4 | Lien de la fiche cité (README, rapport, script, interface) | rechercher `referentiel-des-medicaments` | ✅ |

## 2. Streaming simulé (bronze)
| # | Tâche | Vérification | Résultat |
|---|---|---|---|
| 2.1 | `scripts/stream_simulator.py` : 200 lignes toutes les 3 s, seed 42, écriture atomique | `python scripts\stream_simulator.py` | ✅ 30 lots |
| 2.2 | `src/streaming_ingest.py` : schéma explicite, `maxFilesPerTrigger=1`, `ingestion_ts`, Parquet + checkpoint | 2 terminaux | ✅ 5 917 lignes en bronze |
| 2.3 | Agrégat streaming (mode complete) par PRINCEPS_GENERIQUE et par FORME | sortie console | ✅ |
| 2.4 | Un checkpoint par requête + `scripts/reset_stream.py` | dossiers / script | ✅ |
| 2.5 | Mode `--available-now` (pour `run_all.bat`) | `python src\streaming_ingest.py --available-now` | ✅ |

## 3. Prétraitement Spark SQL (silver / gold)
| # | Tâche | Vérification | Résultat |
|---|---|---|---|
| 3.1 | Tout en SQL (vues temporaires + `spark.sql`) | `src/preprocessing.py` | ✅ |
| 3.2 | Nettoyage, µ → MC, taux 0/70, `is_generique`, `nb_dci`, `dci_principale` (< 5 → AUTRE) | silver | ✅ 251 DCI, 25 % en AUTRE |
| 3.3 | Dosage en mg, `nb_unites`, `volume_ml`, `masse_g`, `conditionnement` (regexp_extract), `forme_groupe` (182 → 10) | silver | ✅ |
| 3.4 | PPV > 0 et dédoublonnage hors CODE | `python src\preprocessing.py` | ✅ 5 917 → 5 225 → 5 057 |
| 3.5 | 19 tables gold (prix par forme, économies génériques, top 20, distribution, remboursement, hospitaliers…) | `data/gold/*` | ✅ |

## 4. Machine learning (Spark MLlib)
| # | Tâche | Vérification | Résultat |
|---|---|---|---|
| 4.1 | Cible `log1p(PPV)` ; PH, PRIX_BR, CODE et NOM exclus (fuite de données) | `src/train_model.py` | ✅ |
| 4.2 | LR (+ StandardScaler), RF, GBT ; split 80/20, seed 42 | `python src\train_model.py` | ✅ train 4 085 / test 972 |
| 4.3 | CrossValidator 3 folds sur le GBT | sortie `[ml] CV` | ✅ maxDepth 4, stepSize 0,1, maxIter 150 |
| 4.4 | RMSE / MAE / R² en log, MAE et MAPE médiane en DH, erreurs par segment, importance | `data/gold/model_metrics`, etc. | ✅ |
| 4.5 | PipelineModel dans `models/best_model` | dossier présent | ✅ |
| 4.6 | Anomalies hors échantillon (≥ 3 × prédit, ≥ 100 DH) | `data/gold/anomalies_prix` | ✅ 304 (121 écarts à des comparables, 183 molécules rares) |

| Modèle | R² log | RMSE log | MAE DH | MAPE médiane |
|---|---|---|---|---|
| LinearRegression | 0,615 | 0,771 | 159,9 | 43,0 % |
| RandomForest | 0,609 | 0,777 | 160,5 | 43,0 % |
| GBT (défaut) | 0,675 | 0,709 | 153,1 | 36,2 % |
| **GBT (CV 3 folds) – retenu** | **0,656** | **0,729** | **157,0** | **39,9 %** |

## 5. Application
| # | Tâche | Vérification | Résultat |
|---|---|---|---|
| 5.1 | FastAPI : SparkSession unique, `/predict`, `/stats/{nom}`, `/metrics`, `/stream/status`, `/options`, `/health` | `uvicorn api.main:app --port 8000` | ✅ prête en 30 s environ, environ 1,4 s par prédiction |
| 5.2 | Streamlit sans Spark (API, ou Parquet gold en repli), 6 pages, messages décisionnels | `streamlit run app\streamlit_app.py` | ✅ |

## 6. Livrables
| # | Tâche | Résultat |
|---|---|---|
| 6.1 | Notebook `notebooks/projet_prix_medicaments.ipynb` (noyau `prix-medicaments`) | ✅ exécuté, 0 erreur |
| 6.2 | `databricks/prix_medicaments_databricks.py` + `README_databricks.md` + `deploy_databricks.py` | ✅ exécuté sur Databricks Free Edition (serverless), voir la tâche 4 |
| 6.3 | README, `run_all.bat` (+ `--pipeline-only`), `.gitignore` | ✅ |
| 6.4 | Rapport `rapport/rapport.md` + 8 figures | ✅ |

## 7. Finalisation avant la soutenance (16/12/2026)
- [x] **Tâche 1 : venv et relancement depuis `C:\projets\projet-prix-medicaments`**
  - [x] Java 17.0.20.1, Python 3.11.9 et `C:\hadoop\bin\winutils.exe` vérifiés.
  - [x] `.venv` créé dans le projet, puis `pip install -r requirements.txt` (PySpark 3.5.10, pyarrow 26).
  - [x] Noyau `prix-medicaments` (« Python (prix-medicaments) ») enregistré ; kernelspec du notebook et `scripts/build_notebook.py` mis à jour.
  - [x] `.\run_all.bat --pipeline-only` : succès. `models/metrics.json` est **identique** à celui de la première exécution, hors durées (GBT CV : R² log 0,6559, MAE 157,0 DH, MAPE médiane 39,9 %, 304 anomalies).
  - [x] API : `/health` OK (prête en 32 s). `/predict` avec l'exemple du README (amoxicilline 1 G, 12 comprimés, générique) → 55,94 DH en 1,4 s. Carboplatine 450 mg → 2 097 DH (princeps) / 927 DH (générique). API et Streamlit arrêtés ensuite.
  - [x] Chemins absolus : il ne reste que `config.LOCAL_FALLBACK_XLSX` (`~/Downloads`, secours si data.gov.ma est indisponible) et `C:/hadoop` (valeur par défaut de HADOOP_HOME). Les messages des scripts affichent désormais des chemins relatifs.
- [x] **Tâche 2 : rapport PDF**
  - [x] Page de garde (module, groupe, encadrante, 2026-2027, soutenance du 18/12/2026, lien data.gov.ma), table des matières, noms du groupe en tête du README.
  - [x] Section 7 « Exécution sur Databricks (bonus) ».
  - [x] `scripts/build_report_pdf.py` : Markdown → HTML (`markdown` : tables, toc, fenced_code) + CSS A4 → Edge headless → `rapport/rapport.pdf`.
  - [x] Contrôle : 19 pages, 8 figures visibles, pagination « n / N », accents corrects, tableaux non coupés (pages rendues en PNG).
- [x] **Tâche 3 : présentation**
  - [x] `presentation/soutenance_prix_medicaments.pptx` : 15 slides 16:9 (`scripts/build_presentation.py`), notes de l'orateur et présentateur sur chaque slide (Omar : 1-8, Wassim : 9-15).
  - [x] 6 captures Streamlit prises avec Playwright + Edge (`scripts/capture_streamlit.py`) → `presentation/captures/`.
  - [x] PDF exporté via PowerPoint (COM) → `presentation/soutenance_prix_medicaments.pdf` ; les 15 slides ont été rendues et contrôlées, sans débordement.
  - [x] `presentation/scenario_demo.md` : ordre, durées, rôles, exemple du carboplatine, plan B.
- [x] **Tâche 4 : Databricks (exécution réelle, 17/12/2026)**
  - [x] CLI Databricks v1.30.0 installée (winget) ; authentification OAuth faite par l'utilisateur (databricks auth login, profil DEFAULT, aucun jeton dans le projet).
  - [x] Schéma workspace.prix_medicaments, Volume donnees, medicaments.csv envoyé (databricks fs cp).
  - [x] Notebook aligné sur le pipeline local (forme_detail, mêmes features, hyperparamètres, grille CV et seuils d'anomalie) ; bug corrigé (colonne FORME absente de gold_predictions_test).
  - [x] Import + run serverless scriptés (databricks/deploy_databricks.py) → run **SUCCESS** (environnement serverless 4).
  - [x] Échecs rencontrés et corrigés : (1) SQLTransformer ... is not whitelisted dans l'environnement par défaut → environnement 4 (MLlib via Spark Connect) ; (2) CV : SPARKML_TEMP_DFS_PATH doit pointer vers un Volume ; (3) Decimal non sérialisable en JSON.
  - [x] Résultats (databricks/resultats_databricks.json) : bronze 5 917, silver 5 057, 208 hospitaliers (identiques au local), 10 tables Delta. GBT CV : R² log 0,675 (local 0,656), MAPE médiane 35,7 % (local 39,9 %) ; jeu de test différent (1 017 produits contre 972, andomSplit dépendant du partitionnement).
  - [x] Section 7 du rapport remplie (databricks/fill_rapport_databricks.py), rapport PDF (20 pages) et slide 15 régénérés.
- [x] Notebook local réexécuté avec le noyau prix-medicaments : 14 cellules, 0 erreur, aucun chemin absolu dans les sorties.
- [x] Commit + push sur `origin main`.

## 8. Corrections après relecture de l'énoncé (17/12/2026)
- [x] Notebook : une cellule « Ce que fait cette cellule » avant chaque bloc de code, des commentaires ligne par ligne et l'affichage des requêtes Spark SQL du pipeline. Réexécuté : 15 cellules de code, 0 erreur, métriques identiques (GBT CV, R² log 0,6559).
- [x] scripts/check_env.py, appelé en premier par un_all.bat : vérifie Python 3.10+, Java 17 et winutils, et s'arrête avec un message clair s'il manque quelque chose (cas OK et cas d'échec testés).
- [x] equirements.txt : toutes les versions sont fixées (celles du venv validé).
- [x] Nombre de DCI harmonisé : 1 134 dans le fichier brut (slide 3), 1 094 parmi les produits à prix public (rapport).
- [x] Rapport PDF, présentation et PDF de la présentation régénérés ; état du flux (stream_status.json) régénéré pour la page 2.

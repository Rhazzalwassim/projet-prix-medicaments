# Scénario de la démo en direct (soutenance du 18/12/2026)

Durée totale de la démo : **environ 8 minutes**, après les 15 slides (environ 15 minutes).
Omar pilote le streaming, Wassim l'application et le ML.

## Avant la soutenance (J-1 ou 30 min avant)
| Quand | Qui | Action |
|---|---|---|
| J-1 | Omar | Exécuter le pipeline complet une fois : `.\run_all.bat --pipeline-only` (environ 20 min). Silver, gold et le modèle sont alors prêts. |
| 30 min avant | Wassim | Ouvrir **4 terminaux PowerShell** dans `C:\projets\projet-prix-medicaments`, puis lancer `.venv\Scripts\activate` dans chacun. |
| 30 min avant | Wassim | Terminal 1 (API) : `uvicorn api.main:app --port 8000`. Attendre la ligne `Application startup complete`, soit 30 à 60 s. |
| 30 min avant | Wassim | Terminal 2 (interface) : `streamlit run app\streamlit_app.py`. L'interface s'ouvre sur http://localhost:8501. |
| 30 min avant | Omar | Terminal 3 : `python scripts\reset_stream.py`. Préparer le terminal 4 sans rien lancer. |
| 30 min avant | Les deux | Tester une prédiction dans « 4. Simulateur de prix ». Ouvrir `presentation/captures/` (plan B) et le PDF des slides. |

> Le reset efface le bronze et les checkpoints, mais **ni la couche silver ni la couche gold** : toutes les pages de
> l'interface restent remplies pendant que le flux se reconstruit.

## Déroulé de la démo
| # | Durée | Qui | Action | Ce qu'on dit |
|---|---|---|---|---|
| 1 | 0:30 | Omar | Montrer la page Streamlit **« 2. Flux streaming »** : elle est vide, car le reset vient d'être fait. Cocher le rafraîchissement automatique. | « Le flux est vide : on va publier le référentiel par lots. » |
| 2 | 0:20 | Omar | Terminal 3 : `python src\streaming_ingest.py`. Attendre `Requêtes démarrées`. | « Spark Structured Streaming surveille le dossier d'entrée, avec un schéma explicite et un fichier par micro-lot. » |
| 3 | 2:00 | Omar | Terminal 4 : `python scripts\stream_simulator.py`. Montrer les micro-lots qui défilent dans le terminal 3, puis les compteurs et les graphiques qui montent dans Streamlit. | « 200 lignes toutes les 3 secondes. Chaque micro-lot est écrit en bronze avec son horodatage, et l'agrégat en mode complete est mis à jour. » |
| 4 | 0:20 | Omar | Ctrl+C dans le terminal 4 (simulateur), puis dans le terminal 3. | « Grâce au checkpoint, une relance reprendrait sans doublon. » |
| 5 | 0:40 | Wassim | Page **« 1. Tableau de bord »** : KPIs et économies génériques. | « 455 présentations comparables ; le générique est moins cher dans 88 % des cas. » |
| 6 | 2:00 | Wassim | Page **« 4. Simulateur de prix »**, exemple du **carboplatine** (voir ci-dessous). | « Prix de référence pour un nouveau générique. » |
| 7 | 1:30 | Wassim | Page **« 6. Anomalies de prix »** : filtrer sur « écart aux produits comparables », trier par ratio et montrer EPREX. | « 121 écarts actionnables, à distinguer des 183 molécules rares. » |
| 8 | 0:30 | Wassim | Optionnel : http://localhost:8000/docs pour montrer l'API Spark (`/predict`, `/metrics`). | « Streamlit ne contient pas Spark : il appelle cette API. » |

### Exemple du simulateur : carboplatine
- Famille de forme : **INJECTABLE**, forme détaillée : **SOLUTION INJECTABLE** (valeur par défaut du groupe)
- DCI : **CARBOPLATINE**, dosage **450 MG**, 1 unité, volume **45 ml**, conditionnement FLACON
- Statut : **Princeps**, remboursé à 70 %

Résultat vérifié le 16/12 : **2 097 DH en princeps** et **927 DH en générique**, soit 55,8 % d'économie.
⚠️ Garder « SOLUTION INJECTABLE » : avec d'autres formes détaillées, rares pour cette DCI (par exemple « SOLUTION A DILUER
POUR PERFUSION »), le modèle extrapole mal. C'est une limite connue, liée au peu d'exemples comparables.
Les prix médians réels dans le référentiel sont de 1 871 DH (princeps) et 1 032 DH (générique).
Message à faire passer : le modèle situe le bon ordre de grandeur et chiffre l'économie de la substitution.

Variante rapide si le temps manque : **oméprazole 20 mg, gélule, 14 unités** → environ 93 DH en princeps et 59 DH en générique.

## Plan B (si quelque chose ne marche pas)
| Problème | Réaction (en moins de 15 s) |
|---|---|
| L'API ne démarre pas ou est lente | Streamlit lit directement les Parquet gold : les pages 1, 2, 3, 5 et 6 fonctionnent sans l'API. Pour le simulateur, montrer `presentation/captures/04_simulateur.png`. |
| Le streaming plante (winutils, port, verrou) | Montrer `presentation/captures/02_flux_streaming.png` et la sortie du notebook (section 2). Expliquer le principe (micro-lots, checkpoint). |
| Streamlit ne s'affiche pas | Ouvrir les 6 captures de `presentation/captures/` dans l'ordre (01 à 06). |
| Panne totale du PC | Utiliser le PDF de la présentation (slide 14 = captures) et le notebook exécuté sur GitHub. |
| Question sur Databricks | Montrer le notebook Databricks (et ses résultats s'il a été exécuté) ; voir la section 7 du rapport. |

## Après la démo
- Ctrl+C dans les terminaux 1 et 2.
- Pour un état propre, relancer `python scripts\reset_stream.py` puis `python src\streaming_ingest.py --available-now`
  après une publication complète (`python scripts\stream_simulator.py --interval 0`).

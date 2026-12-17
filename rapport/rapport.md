<div class="page-garde" markdown="1">

<p class="garde-module">Module : Processus décisionnel Big Data</p>

# Prédiction du prix public de vente des médicaments au Maroc

<p class="garde-sous-titre">Streaming, Spark SQL et Spark MLlib au service de la décision publique</p>

<p class="garde-bloc"><strong>Réalisé par :</strong> Omar Bourezgui et Wassim Rhazzal<br>
<strong>Encadré par :</strong> Pr. Ghizlane Bouahouat</p>

<p class="garde-bloc">5e année IA &amp; Data · Année universitaire 2026-2027<br>
Date de soutenance : 18/12/2026</p>

<p class="garde-source">Données : « Référentiel des médicaments » (CNOPS 2014), portail national des données ouvertes<br>
<a href="https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments">https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments</a></p>

</div>

## Table des matières

1. Problématique et intérêt décisionnel
2. Données
3. Architecture
4. Choix techniques
5. Résultats
6. Interprétation pour la décision
7. Exécution sur Databricks (bonus)
8. Limites
9. Perspectives
10. Annexe : reproduire les résultats

## 1. Problématique et intérêt décisionnel

Au Maroc, le prix public de vente (PPV) des médicaments est fixé par l'administration. La CNOPS rembourse
70 % d'une base de remboursement qui, dans 88 % des cas, est égale au PPV. Disposer d'un modèle qui
**explique et prédit le PPV à partir des caractéristiques du produit** sert trois décisions :

| Décideur | Question | Réponse apportée par le projet |
|---|---|---|
| Ministère / commission des prix | Quel prix de référence fixer pour un **nouveau générique** ? | Simulateur : prix attendu en version princeps et générique |
| CNOPS | Où la **substitution générique** rapporte-t-elle le plus ? | Écart princeps / génériques sur des présentations strictement comparables |
| CNOPS / contrôle | Quels produits ont un prix **anormalement élevé** au regard de produits comparables ? | Détection d'anomalies (PPV ≥ 3 × prix attendu) |

Question de recherche : *dans quelle mesure la forme galénique, la DCI, le dosage, le conditionnement et le statut
princeps/générique déterminent-ils le PPV, et quels produits s'écartent de cette logique ?*

## 2. Données

| Élément | Valeur |
|---|---|
| Fichier | `ref-des-medicaments-cnops-2014.xlsx`, une feuille, **5 917 lignes × 12 colonnes** |
| Collecte | API CKAN `package_show?id=referentiel-des-medicaments` → téléchargement de la ressource xlsx (`scripts/download_data.py`), copie locale en secours, conversion en CSV UTF-8 « ; » |
| Cible | `PPV` : médiane 65,4 DH, maximum 38 480 DH, très asymétrique |
| Qualité | 208 lignes avec PPV = 0 et PH > 0 (produits hospitaliers) ; 692 doublons si l'on ignore `CODE` (un même produit sous plusieurs codes EAN) ; `DOSAGE1` non numérique dans 942 cas (associations « 875 / 125 », virgules) |

## 3. Architecture

```
data.gov.ma (CKAN) ──► download_data.py ──► data/raw/medicaments.csv
                                               │
                         stream_simulator.py   ▼  (lots de 200 lignes toutes les 3 s)
                                          data/stream_input/
                                               │  Spark Structured Streaming
                                               │  readStream csv · schéma explicite · maxFilesPerTrigger=1
                                               ▼
     BRONZE  data/bronze/medicaments (Parquet + ingestion_ts + checkpoint)
             + agrégat streaming (mode complete) : nb produits, PPV moyen par type et par forme
                                               │  Spark SQL (vues temporaires + spark.sql)
                                               ▼
     SILVER  nettoyage · dédoublonnage · features (dosage mg, nb unités, volume, familles de formes…)
                                               │  Spark SQL (agrégations)
                                               ▼
     GOLD    kpis · prix_par_forme · economie_generique · top20 · distribution · remboursement
             · produits_hospitaliers · métriques · prédictions · anomalies
                                               │  Spark MLlib (PipelineModel)
                                               ▼
     models/best_model ──► API FastAPI (SparkSession unique) ──► Streamlit (6 pages)
```

Version Databricks (bonus) : mêmes couches en **tables Delta**, ingestion par **Auto Loader** (`cloudFiles`)
depuis un Volume Unity Catalog, `display()` pour les graphiques (`databricks/`).

## 4. Choix techniques

### 4.1 Ingestion temps réel
Le référentiel est un fichier statique. On **simule donc un flux** : le simulateur publie des lots de 200 lignes
dans un ordre aléatoire (seed 42), avec une écriture atomique (fichier temporaire puis renommage), pour que Spark
ne lise jamais un fichier incomplet. Spark lit un fichier par micro-lot avec un **schéma explicite** de 12 colonnes.
Deux requêtes tournent en parallèle, chacune avec son propre checkpoint :
- la couche bronze, en append Parquet ;
- un agrégat en mode *complete*, dont le résultat est affiché en console et suivi dans l'interface.

Le checkpoint garantit la reprise sans doublon, et `scripts/reset_stream.py` permet de rejouer la démo.

### 4.2 Prétraitement en Spark SQL
Toutes les transformations sont des requêtes `spark.sql` sur des vues temporaires (`src/preprocessing.py`) :
- **Nettoyage** : trim, majuscules, `µ` → `MC`. Le passage en majuscules de Java transforme `µ` en lettre
  grecque Μ : on remplace donc avant. `TAUX_REMBOURSEMENT` devient un entier (0/70), `is_generique` vaut 0 ou 1.
- **Dédoublonnage** : `ROW_NUMBER()` partitionné sur les 11 colonnes hors `CODE`. 692 lignes sont retirées, ce qui
  évite qu'un même produit se retrouve à la fois dans le train et dans le test.
- **Dosage** : premier nombre de `DOSAGE1` (virgule → point), première unité de `UNITE_DOSAGE1`, conversion
  en mg (G × 1000, µG / 1000) ; dosage manquant ou non convertible dans 18 % des cas, avec un indicateur.
- **Présentation** (`regexp_extract`) : nombre d'unités (renseigné à 99 %), volume en ml (L × 1000), masse en g,
  conditionnement (BOITE, FLACON, TUBE…).
- **Formes** : 182 formes regroupées en 10 familles (`CASE WHEN … RLIKE`), plus une `forme_detail` qui garde
  les formes fréquentes (≥ 10 produits).
- **DCI** : première DCI d'une association ; celles qui ont moins de 5 occurrences passent dans `AUTRE`
  (251 modalités ; `AUTRE` = 25 % des produits).

### 4.3 Fuite de données : variables exclues
- `PRIX_BR` est égal au PPV dans 88 % des cas : c'est un prix **dérivé** de la cible.
- `PH`, le prix hospitalier, est fixé à partir du même barème. Il n'est pas disponible pour un produit nouveau
  et il est quasiment colinéaire au PPV.
- `CODE` (EAN) et `NOM` sont des identifiants : les garder reviendrait à apprendre les produits par cœur.

Garder ces variables donnerait un R² proche de 1, mais un modèle **inutilisable** pour la décision : on ne peut pas
prédire un prix à partir d'un autre prix du même produit.

### 4.4 Modélisation (Spark MLlib)
- **Cible** : `log1p(PPV)`. Le PPV s'étend de 5 à 38 480 DH, et le log rend l'erreur relative et stabilise la
  variance. Les résultats sont ramenés en DH avec `expm1`.
- **Pipeline** : `SQLTransformer` (logs, imputation par 0 + indicateurs de valeurs manquantes, quantité totale de
  principe actif) → `StringIndexer(handleInvalid="keep")` × 5 → `OneHotEncoder` → `VectorAssembler` → modèle.
  Le feature engineering fait partie du `PipelineModel` sauvegardé : l'API n'envoie que des colonnes brutes.
- **Modèles** : régression linéaire (baseline, avec `StandardScaler`), RandomForest, GBT.
- **Protocole** : split 80/20 (seed 42 ; 4 085 / 972 produits), puis `CrossValidator` à 3 folds sur le meilleur
  modèle, avec une grille `maxDepth` ∈ {4, 6} × `stepSize` ∈ {0,05 ; 0,1}. Le modèle retenu est **celui choisi par la
  validation croisée** : le jeu de test ne sert qu'à l'évaluation finale.

## 5. Résultats

### 5.1 Indicateurs descriptifs (couche gold)

| Indicateur | Valeur |
|---|---|
| Produits avec prix public (après dédoublonnage) | **5 057** (2 739 noms commerciaux, 1 094 DCI) |
| Part de génériques | **48,7 %** |
| Part remboursée (70 %) | **67,5 %** |
| PPV médian / moyen | **66,4 DH** / 304,6 DH |
| Produits hospitaliers (PPV = 0) | **208** codes, dont 152 injectables (PH médian : 910 DH) |

![PPV médian par forme](figures/01_prix_par_forme.png)

- Les **injectables** sont la famille la plus chère : 153 DH de médiane, avec une moyenne de 712 DH tirée par
  l'oncologie. Viennent ensuite les inhalateurs (123 DH). Suppositoires et formes buvables sont les moins chers.
- 52 % des produits coûtent moins de 100 DH, et seulement 0,9 % plus de 5 000 DH.

![Distribution](figures/02_distribution_prix.png)

**Princeps vs génériques.** Sur **455 présentations strictement comparables** (même DCI, même dosage, même famille
de forme, même nombre d'unités ; 205 DCI), le générique est moins cher dans **87,5 %** des cas. L'économie médiane
atteint **21,6 %** du prix du princeps.

| DCI | Princeps (DH) | Générique (DH) | Économie / boîte |
|---|---|---|---|
| IMATINIB | 20 399 | 3 800 | 16 599 DH (81 %) |
| LAMIVUDINE / ZIDOVUDINE | 2 478 | 391 | 2 087 DH (84 %) |
| CARBOPLATINE | 2 764 | 972 | 1 793 DH (62 %) |
| MITOXANTRONE | 3 207 | 1 649 | 1 558 DH (48 %) |
| PACLITAXEL | 2 728 | 1 304 | 1 425 DH (33 %) |

![Économies génériques](figures/03_economie_generique.png)

**Remboursement.** Les injectables (79 %), les inhalateurs (78 %) et les formes orales sèches (73 à 77 %) sont
majoritairement remboursés. Les crèmes et pommades (18 %) et les formes buvables (37 %) le sont peu.

### 5.2 Performance des modèles (jeu de test, 972 produits)

| Modèle | RMSE (log) | MAE (log) | R² (log) | MAE (DH) | Erreur relative médiane | Part à ±20 % |
|---|---|---|---|---|---|---|
| Régression linéaire | 0,771 | 0,565 | 0,615 | 159,9 | 43,0 % | 25,7 % |
| RandomForest | 0,777 | 0,583 | 0,609 | 160,5 | 43,0 % | 24,2 % |
| GBT (paramètres par défaut) | **0,709** | **0,500** | **0,675** | 153,1 | **36,2 %** | 29,8 % |
| **GBT (CV 3 folds) – retenu** | 0,729 | 0,546 | 0,656 | 157,0 | 39,9 % | 22,6 % |

![Comparaison](figures/04_comparaison_modeles.png)

- Le **GBT** domine : il capte les interactions entre DCI, forme et conditionnement, ce que la régression linéaire
  ne peut pas faire. Le RandomForest souffre de la grande dimension creuse du one-hot (≈ 300 colonnes) : à chaque
  nœud, il tire un sous-ensemble de variables dont la plupart sont des indicateurs rares.
- La validation croisée choisit des arbres moins profonds (`maxDepth=4`, RMSE moyen CV de 0,832 contre 0,865 pour
  la profondeur 6). Sur le jeu de test, la profondeur 6 fait un peu mieux (0,709 contre 0,729). Cet écart est de
  l'ordre de la variance d'échantillonnage pour 972 produits. On conserve le choix de la CV pour ne pas sélectionner
  le modèle sur le test.
- Une MAE de 0,55 en échelle log signifie qu'un prix est typiquement prédit à un **facteur 1,7 près**.

![Réel vs prédit](figures/05_reel_vs_predit.png)

**Erreur par segment.**

| Tranche | Erreur relative médiane | | Famille | Erreur relative médiane |
|---|---|---|---|---|
| < 20 DH | 68,5 % | | Collyre | 23,3 % |
| 20-50 DH | 39,9 % | | Suppositoire / ovule | 26,9 % |
| 50-100 DH | **29,3 %** | | Buvable | 27,0 % |
| 100-200 DH | 36,0 % | | Gélule | 36,4 % |
| 200-500 DH | 52,9 % | | Comprimé | 40,9 % |
| 500-5 000 DH | 56 à 60 % | | **Injectable** | **61,4 %** |

![Erreur par tranche](figures/07_erreur_par_tranche.png)

Le modèle est fiable sur le cœur du marché (20 à 200 DH, formes orales et locales). Il l'est beaucoup moins sur les
**injectables et les produits chers**, souvent des molécules uniques sans équivalent dans le référentiel.

**Importance des variables (GBT, modalités cumulées).** DCI 35 %, forme détaillée 18 %, nombre d'unités 9 %,
famille de forme 7 %, puis l'unité, le dosage (total et unitaire), le statut générique et le conditionnement
(4 à 5 % chacun). Le taux de remboursement ne pèse que 1 %.

![Importance](figures/06_importance_variables.png)

### 5.3 Anomalies de prix

Chaque produit est prédit par un modèle **qui ne l'a pas vu** (prédictions hors échantillon sur 3 folds). On signale
un produit dont le PPV est au moins 3 fois supérieur au prix attendu, avec un surcoût d'au moins 100 DH :
**304 produits** (6 %), dont 237 princeps.

- **183 sont des « molécules rares »**, dont la DCI est classée `AUTRE` : SUTENT, NEXAVAR, NOVOSEVEN… Ce sont des
  innovations sans comparable dans le référentiel ; le signal traduit surtout la limite du modèle.
- **121 sont des « écarts à des produits comparables »** : ce sont les plus actionnables. Exemples : EPREX
  (époétine alfa, 13 140 DH contre 797 attendus), NAVELBINE (7 483 contre 433), PARAPLATINE (5 587 contre 679),
  ou un générique, METHOTREXATE MYLAN 100 mg/ml (11 067 contre 1 002).

![Anomalies](figures/08_anomalies.png)

## 6. Interprétation pour la décision

1. **Substitution générique** : économie médiane de 22 % par boîte, et jusqu'à 16 600 DH par boîte sur l'imatinib.
   Pour la CNOPS, la priorité doit aller aux DCI coûteuses (oncologie, VIH, antiémétiques) : peu de boîtes y
   représentent beaucoup de dépense.
2. **Prix de référence d'un nouveau générique** : le simulateur donne un ordre de grandeur, environ 40 % d'erreur
   médiane et moins de 30 % entre 50 et 100 DH. Il faut le confronter à la liste des produits comparables, que
   l'interface affiche à côté de la prédiction.
3. **Contrôle des prix** : les 121 écarts à des comparables sont une liste de vérification (erreur de saisie,
   conditionnement particulier, dosage en UI non converti, prix historique non révisé). Le modèle ne connaît ni
   les coûts ni l'innovation thérapeutique : **un signal n'est pas une preuve**.
4. **Politique de remboursement** : les formes topiques (crèmes, pommades) et buvables sont peu remboursées et peu
   chères. Les produits hospitaliers (PPV = 0), surtout des injectables et gélules d'oncologie très coûteux,
   échappent au circuit officinal et devraient faire l'objet d'un suivi à part.

## 7. Exécution sur Databricks (bonus)

<!-- DATABRICKS:DEBUT -->
Le notebook `databricks/prix_medicaments_databricks.py` a été **exécuté de bout en bout sur Databricks Free Edition**
(calcul serverless, aucun cluster), le 17/12/2026. Le déploiement est entièrement scripté avec la CLI Databricks
(`databricks/deploy_databricks.py`).

### Étapes
1. Authentification de la CLI (`databricks auth login`, OAuth dans le navigateur ; aucun jeton dans le projet).
2. Création du schéma `workspace.prix_medicaments` et du Volume Unity Catalog `donnees`, puis envoi de
   `medicaments.csv` (`databricks fs cp`).
3. Import du notebook (`databricks workspace import`) avec l'**environnement serverless 4** (Spark 4, MLlib via Spark Connect).
4. Exécution en tâche notebook serverless (`databricks jobs submit`), puis récupération du résumé renvoyé par
   `dbutils.notebook.exit` (`databricks jobs get-run-output`).

### Tables Delta créées
`bronze_medicaments`, `gold_economie_generique`, `gold_model_metrics`, `gold_predictions_test`, `gold_prix_par_forme`, `gold_produits_hospitaliers`, `gold_remboursement_par_forme`, `silver_medicaments`, `silver_medicaments_all`, `stream_agg_pg_forme`

| Contrôle | Databricks | Local |
|---|---|---|
| Lignes bronze (Auto Loader, 30 lots, `availableNow`) | 5917 | 5917 |
| Produits silver (PPV > 0) | 5057 | 5057 |
| Produits hospitaliers (PPV = 0) | 208 | 208 |

Le prétraitement Spark SQL donne **exactement les mêmes volumes** qu'en local.

### Résultats MLlib : Databricks comparé au local

| Modèle | R² log Dbx | R² log local | RMSE log Dbx | RMSE log local | MAE Dbx (DH) | MAE local (DH) | MAPE méd. Dbx | MAPE méd. local |
|---|---|---|---|---|---|---|---|---|
| LinearRegression | 0,571 | 0,615 | 0,859 | 0,771 | 263 | 160 | 44,3 % | 43,0 % |
| RandomForest | 0,599 | 0,609 | 0,830 | 0,777 | 256 | 161 | 45,5 % | 43,0 % |
| GBT | 0,675 | 0,675 | 0,747 | 0,709 | 239 | 153 | 35,7 % | 36,2 % |
| GBT (CV 3 folds) | 0,675 | 0,656 | 0,747 | 0,729 | 239 | 157 | 35,7 % | 39,9 % |

Paramètres retenus par la validation croisée sur Databricks : {'maxDepth': 6, 'stepSize': 0.1, 'maxIter': 150}, soit la configuration par
défaut, d'où des métriques identiques à celles du GBT par défaut. Sur ce jeu de test, 43 produits
dépassent les seuils d'anomalie (≥ 3 × le prix attendu et ≥ 100 DH de surcoût).

**Écarts.** Le classement des modèles est le même (GBT devant LR et RF) et les R² en échelle log sont proches. Les écarts
viennent du découpage aléatoire : `randomSplit(seed=42)` dépend du partitionnement des données, qui diffère entre Spark
local et le serverless. Le jeu de test Databricks n'est donc pas le même : il contient des produits plus chers, ce qui
explique une MAE en dirhams plus élevée pour une erreur relative médiane comparable. Pour la même raison, la validation
croisée retient ici une profondeur de 6, contre 4 en local.

### Limites rencontrées (serverless)
- **MLlib refusé dans l'environnement serverless par défaut** : `SQLTransformer ... is not whitelisted` (Py4J).
  La correction n'a pas consisté à abandonner Spark ML, mais à passer à l'**environnement serverless 4** (déclaré dans les
  métadonnées du notebook), où `pyspark.ml` fonctionne via Spark Connect.
- **Validation croisée** : en serverless, MLlib met des DataFrames en cache et exige la variable
  `SPARKML_TEMP_DFS_PATH`, qui doit pointer vers un Volume (`/Volumes/.../sparkml_tmp`).
- **Streaming** : seul `trigger(availableNow=True)` est utilisé, et les checkpoints sont stockés dans le Volume.
- **Types** : les agrégats SQL renvoient des `Decimal`, qu'il faut convertir en `float` avant la sérialisation JSON.
<!-- DATABRICKS:FIN -->

## 8. Limites

- **Données de 2014** : les prix ont été révisés depuis et de nouveaux génériques sont arrivés. Les résultats
  illustrent la méthode ; ce n'est pas un état actuel du marché.
- **Prix réglementés** : le PPV résulte d'une procédure administrative (prix de référence, marges fixées), pas
  d'un marché libre. Le modèle approxime cette logique sans en connaître les entrées.
- **Pas de volumes ni de coûts** : sans données de ventes, on ne peut pas chiffrer l'économie réelle pour la CNOPS,
  seulement l'économie par boîte.
- **Forte cardinalité de la DCI** : 1 094 DCI parmi les produits à prix public (1 134 dans le fichier brut), dont 25 % des produits classés dans `AUTRE`. Les molécules rares
  sont mal prédites, et ce sont aussi les plus chères.
- **Dosage hétérogène** : unités en UI, %, MUI… non convertibles en mg, et associations réduites à leur premier
  composant.
- **Flux simulé** : la partie streaming démontre la chaîne technique (micro-lots, checkpoint, agrégats continus),
  pas une source réellement temps réel.
- **Proximité train / test** : le dédoublonnage retire les copies exactes, mais un même nom commercial peut
  apparaître dans le train et dans le test sous deux conditionnements différents. C'est réaliste (nouvelle
  présentation d'un produit existant), mais un peu optimiste pour un produit entièrement nouveau.

## 9. Perspectives

- Utiliser un **encodage cible de la DCI**, calculé à l'intérieur de chaque fold, et regrouper les DCI par classe
  ATC pour mieux traiter les molécules rares.
- Faire une **validation croisée groupée par nom commercial**, pour évaluer le cas « produit nouveau ».
- **Croiser avec les données de consommation** (CNOPS / AMO) pour passer de l'économie par boîte à l'économie
  budgétaire.
- Ajouter **les référentiels plus récents**, publiés par le ministère de la Santé, pour suivre l'évolution des
  prix (le streaming devient alors réel : publication de mises à jour).
- Déployer sur **Databricks**, avec des jobs planifiés, des tables Delta versionnées (*time travel*) et MLflow
  pour suivre les modèles.

## 10. Annexe : reproduire les résultats

```powershell
.\run_all.bat
```
Les figures de ce rapport se régénèrent avec `python scripts\make_figures.py`.

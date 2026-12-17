"""Backend FastAPI adossé à Apache Spark.

Une seule SparkSession est créée au démarrage de l'API et partagée par tous les
endpoints ; elle charge le PipelineModel MLlib sauvegardé dans models/best_model.
Streamlit n'utilise jamais Spark directement : il appelle cette API.

Lancement :
    uvicorn api.main:app --port 8000
Documentation interactive : http://localhost:8000/docs
"""
import json
import math
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import config  # noqa: E402
from src.spark_session import get_spark  # noqa: E402

# Tables gold exposées par /stats/{nom} (liste blanche)
GOLD_TABLES = [
    "kpis", "catalogue", "prix_par_forme", "economie_generique", "economie_generique_synthese", "top20_chers",
    "distribution_prix", "remboursement_par_forme", "princeps_vs_generiques",
    "produits_hospitaliers", "hospitaliers_par_forme", "model_metrics", "predictions_test",
    "erreurs_par_tranche", "erreurs_par_forme", "feature_importance", "feature_importance_variable",
    "anomalies_prix", "predictions_oof", "stream_agg_pg", "stream_agg_forme",
]

STATE: dict = {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Démarrage : SparkSession partagée + chargement du modèle."""
    from pyspark.ml import PipelineModel
    spark = get_spark("API-PrixMedicaments")
    STATE["spark"] = spark
    if config.BEST_MODEL.exists():
        STATE["model"] = PipelineModel.load(config.spark_path(config.BEST_MODEL))
        print("[api] Modèle chargé :", config.BEST_MODEL.relative_to(config.ROOT))
    else:
        STATE["model"] = None
        print("[api] ATTENTION : aucun modèle, lancez src/train_model.py")
    opt_file = config.MODELS / "options.json"
    STATE["options"] = json.loads(opt_file.read_text(encoding="utf-8")) if opt_file.exists() else {}
    if STATE["model"] is not None:  # préchauffage : la 1re prédiction Spark est lente (JIT, plans)
        _predict(PredictRequest())
        print("[api] Modèle préchauffé, prêt.")
    yield
    spark.stop()


app = FastAPI(title="API Prix des médicaments (Maroc, CNOPS 2014)", version="1.0",
              description="Backend Spark : prédiction du PPV, tables gold, métriques, état du flux.",
              lifespan=lifespan)


def _clean(records):
    """Remplace NaN / inf par None pour un JSON valide."""
    out = []
    for r in records:
        out.append({k: (None if isinstance(v, float) and (math.isnan(v) or math.isinf(v)) else v)
                    for k, v in r.items()})
    return out


def read_gold(name: str, limit: Optional[int] = None):
    path = config.GOLD / name
    if not path.exists():
        raise HTTPException(404, f"Table gold '{name}' absente : lancez le pipeline.")
    df = STATE["spark"].read.parquet(config.spark_path(path))
    if limit:
        df = df.limit(limit)
    return _clean([r.asDict() for r in df.collect()])


# ---------------------------------------------------------------------------
class PredictRequest(BaseModel):
    forme_groupe: str = Field("COMPRIME", description="famille de forme (voir /options)")
    forme_detail: Optional[str] = Field(None, description="forme détaillée (défaut : la famille)")
    dci_principale: str = Field("AMOXICILLINE", description="première DCI ; inconnue -> AUTRE")
    dosage: Optional[float] = Field(500, description="valeur du dosage principal")
    unite_dosage: str = Field("MG", description="MG, G, MCG, %, UI...")
    nb_unites: Optional[int] = Field(30, description="nombre d'unités dans la boîte")
    volume_ml: Optional[float] = Field(None, description="volume en ml (flacons, ampoules)")
    masse_g: Optional[float] = Field(None, description="masse en g (tubes)")
    conditionnement: str = Field("BOITE")
    nb_dci: int = Field(1, ge=1, description="nombre de principes actifs")
    is_generique: bool = True
    taux_remboursement: int = Field(70, description="0 ou 70")


def _to_row(req: PredictRequest, is_generique: Optional[bool] = None) -> dict:
    opts = STATE["options"]
    unite = req.unite_dosage.upper().replace("µ", "MC").replace("μ", "MC")
    factor = {"MG": 1.0, "G": 1000.0, "MCG": 0.001}.get(unite)
    # même règle que le prétraitement : on garde la première DCI d'une association
    dci = req.dci_principale.upper().split("/")[0].strip()
    if opts.get("dci_principale") and dci not in opts["dci_principale"]:
        dci = "AUTRE"
    unites_connues = opts.get("unite_principale", [])
    fl = lambda x: None if x is None else float(x)  # Spark DoubleType exige des float
    return {
        "forme_groupe": req.forme_groupe.upper(),
        # forme détaillée par défaut : la plus fréquente de la famille
        "forme_detail": (req.forme_detail or opts.get("formes_par_groupe", {}).get(
            req.forme_groupe.upper(), [req.forme_groupe])[0]).upper(),
        "conditionnement": req.conditionnement.upper(),
        "unite_principale": unite if (not unites_connues or unite in unites_connues) else "AUTRE",
        "dci_principale": dci,
        "dosage_mg": fl(req.dosage * factor) if (req.dosage is not None and factor) else None,
        "dosage_principal": fl(req.dosage),
        "nb_unites": None if req.nb_unites is None else int(req.nb_unites),
        "volume_ml": fl(req.volume_ml),
        "masse_g": fl(req.masse_g),
        "nb_dci": req.nb_dci,
        "is_generique": int(req.is_generique if is_generique is None else is_generique),
        "taux_remboursement": req.taux_remboursement,
    }


@app.post("/predict")
def predict(req: PredictRequest):
    """Prédit le PPV (DH) + le prix attendu en version princeps et générique."""
    if STATE.get("model") is None:
        raise HTTPException(503, "Modèle non disponible.")
    return _predict(req)


# Types des colonnes d'entrée du PipelineModel
INPUT_TYPES = [("scenario", "string"), ("forme_groupe", "string"), ("forme_detail", "string"),
               ("conditionnement", "string"), ("unite_principale", "string"), ("dci_principale", "string"),
               ("dosage_mg", "double"), ("dosage_principal", "double"), ("nb_unites", "int"),
               ("volume_ml", "double"), ("masse_g", "double"), ("nb_dci", "int"),
               ("is_generique", "int"), ("taux_remboursement", "int")]


def _predict(req: PredictRequest) -> dict:
    """Construit les 3 scénarios côté JVM puis applique le PipelineModel.

    On évite spark.createDataFrame(liste Python) : sous Windows, cela crée un RDD Python
    et lance un worker Python par partition (~25 s par requête). Avec spark.range(1) +
    lit().cast(), tout reste dans la JVM (< 1 s).
    """
    from functools import reduce
    from pyspark.sql import functions as F
    model, spark = STATE["model"], STATE["spark"]
    dfs = []
    for scen, gen in (("demande", None), ("princeps", False), ("generique", True)):
        r = dict(_to_row(req, gen), scenario=scen)
        dfs.append(spark.range(1).select([F.lit(r[c]).cast(t).alias(c) for c, t in INPUT_TYPES]))
    df = reduce(lambda a, b: a.unionByName(b), dfs)
    preds = {r["scenario"]: math.expm1(r["prediction"])
             for r in model.transform(df).select("scenario", "prediction").collect()}
    p, g = preds["princeps"], preds["generique"]
    return {
        "ppv_predit": round(preds["demande"], 2),
        "ppv_si_princeps": round(p, 2),
        "ppv_si_generique": round(g, 2),
        "economie_generique_pct": round(100 * (p - g) / p, 1) if p > 0 else None,
        "entree_modele": _to_row(req),
        "modele": STATE["options"].get("modele"),
    }


@app.get("/stats/{nom}")
def stats(nom: str, limit: Optional[int] = None):
    """Renvoie une table gold (liste blanche : voir /stats)."""
    if nom not in GOLD_TABLES:
        raise HTTPException(404, f"Table inconnue. Disponibles : {GOLD_TABLES}")
    return read_gold(nom, limit)


@app.get("/stats")
def list_stats():
    return {"tables": [t for t in GOLD_TABLES if (config.GOLD / t).exists()]}


@app.get("/metrics")
def metrics():
    """Métriques des modèles + erreurs par segment + importance des features."""
    out = {}
    for t in ("model_metrics", "erreurs_par_tranche", "erreurs_par_forme",
              "feature_importance", "feature_importance_variable"):
        out[t] = read_gold(t) if (config.GOLD / t).exists() else []
    return out


@app.get("/stream/status")
def stream_status():
    """État du flux : JSON écrit par streaming_ingest + comptages sur disque."""
    status = {}
    if config.STREAM_STATUS.exists():
        status = json.loads(config.STREAM_STATUS.read_text(encoding="utf-8"))
    status["fichiers_en_attente_ou_recus"] = len(list(config.STREAM_INPUT.glob("lot_*.csv")))
    bronze_ok = (config.BRONZE_TABLE / "_spark_metadata").exists()
    status["lignes_bronze"] = (STATE["spark"].read.parquet(config.spark_path(config.BRONZE_TABLE)).count()
                               if bronze_ok else 0)
    status["agg_pg"] = read_gold("stream_agg_pg") if (config.GOLD / "stream_agg_pg").exists() else []
    status["agg_forme"] = read_gold("stream_agg_forme", 15) if (config.GOLD / "stream_agg_forme").exists() else []
    return status


@app.get("/options")
def options():
    """Valeurs possibles pour le formulaire du simulateur."""
    return STATE["options"]


@app.get("/health")
def health():
    return {"spark": STATE["spark"].version, "modele_charge": STATE.get("model") is not None,
            "source": config.DATASET_PAGE}

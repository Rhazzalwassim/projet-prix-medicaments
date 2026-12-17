"""Interface Streamlit : consultation des résultats et aide à la décision.

Streamlit ne crée PAS de SparkSession : il appelle l'API FastAPI (backend Spark).
Si l'API est indisponible, les tables gold (Parquet) sont lues directement avec pandas
pour l'affichage ; seule la prédiction exige l'API.

Lancement :  streamlit run app/streamlit_app.py
"""
import os
import sys
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import config  # noqa: E402

API_URL = os.environ.get("API_URL", "http://localhost:8000")

st.set_page_config(page_title="Prix des médicaments - Maroc", page_icon="💊", layout="wide")


# ---------------------------------------------------------------------------
# Accès aux données
# ---------------------------------------------------------------------------
def api_get(path: str, timeout: float = 30):
    try:
        r = requests.get(f"{API_URL}{path}", timeout=timeout)
        r.raise_for_status()
        return r.json()
    except Exception:
        return None


@st.cache_data(ttl=60, show_spinner=False)
def gold(name: str) -> pd.DataFrame:
    """Table gold via l'API, sinon lecture directe du Parquet avec pandas."""
    data = api_get(f"/stats/{name}")
    if data is not None:
        return pd.DataFrame(data)
    path = config.GOLD / name
    return pd.read_parquet(path) if path.exists() else pd.DataFrame()


def gold_nocache(name: str) -> pd.DataFrame:
    path = config.GOLD / name
    return pd.read_parquet(path) if path.exists() else pd.DataFrame()


def fmt_dh(x) -> str:
    return f"{x:,.2f} DH".replace(",", " ")


api_ok = api_get("/health", timeout=3) is not None

# ---------------------------------------------------------------------------
# Navigation
# ---------------------------------------------------------------------------
st.sidebar.title("💊 Prix des médicaments")
st.sidebar.caption("Référentiel CNOPS 2014 - [data.gov.ma](%s)" % config.DATASET_PAGE)
PAGES = ["1. Tableau de bord", "2. Flux streaming", "3. Exploration", "4. Simulateur de prix",
         "5. Performance des modèles", "6. Anomalies de prix"]
page = st.sidebar.radio("Navigation", PAGES)
st.sidebar.markdown("---")
st.sidebar.write("API Spark :", "🟢 connectée" if api_ok else "🔴 hors ligne (lecture Parquet)")
if st.sidebar.button("Rafraîchir les données"):
    st.cache_data.clear()


# ===========================================================================
# 1. TABLEAU DE BORD
# ===========================================================================
if page == PAGES[0]:
    st.title("Tableau de bord - prix publics des médicaments au Maroc")
    kpis = gold("kpis")
    if kpis.empty:
        st.error("Tables gold absentes : lancez le pipeline (run_all.bat).")
        st.stop()
    k = kpis.iloc[0]
    c = st.columns(5)
    c[0].metric("Produits (PPV > 0)", f"{int(k.nb_produits):,}".replace(",", " "))
    c[1].metric("Génériques", f"{k.pct_generiques:.1f} %")
    c[2].metric("Remboursés (70 %)", f"{k.pct_rembourses:.1f} %")
    c[3].metric("Prix médian", fmt_dh(k.prix_median))
    c[4].metric("Produits hospitaliers (PPV = 0)", int(k.nb_hospitaliers))

    col1, col2 = st.columns(2)
    pf = gold("prix_par_forme")
    col1.subheader("Prix médian par famille de forme")
    col1.plotly_chart(px.bar(pf.sort_values("prix_median"), x="prix_median", y="forme_groupe", orientation="h",
                             hover_data=["nb_produits", "prix_moyen"], labels={"prix_median": "PPV médian (DH)",
                                                                                 "forme_groupe": ""}),
                      use_container_width=True)
    dist = gold("distribution_prix")
    col2.subheader("Distribution par tranche de prix")
    col2.plotly_chart(px.bar(dist, x="tranche_prix", y="nb_produits", text="pct",
                             labels={"tranche_prix": "", "nb_produits": "Produits"}), use_container_width=True)

    st.subheader("Économies possibles en passant au générique")
    syn = gold("economie_generique_synthese")
    if not syn.empty:
        s = syn.iloc[0]
        st.info(f"Sur **{int(s.nb_paires)} présentations strictement comparables** (même DCI, dosage, forme et "
                f"taille de boîte), le générique est moins cher dans **{s.pct_paires_generique_moins_cher:.0f} %** "
                f"des cas, avec une économie médiane de **{s.economie_mediane_pct:.1f} %** du prix du princeps.")
    eco = gold("economie_generique")
    tri = st.radio("Classer par", ["écart en DH", "écart en %"], horizontal=True)
    top = eco.sort_values("ecart_moyen_dh" if tri == "écart en DH" else "economie_pct", ascending=False).head(20)
    st.plotly_chart(px.bar(top.sort_values("ecart_moyen_dh" if tri == "écart en DH" else "economie_pct"),
                           x="ecart_moyen_dh" if tri == "écart en DH" else "economie_pct", y="dci", orientation="h",
                           hover_data=["ppv_moyen_princeps", "ppv_moyen_generique", "nb_presentations_comparees"],
                           labels={"dci": "", "ecart_moyen_dh": "Économie moyenne (DH / boîte)",
                                   "economie_pct": "Économie (%)"}, height=550),
                    use_container_width=True)

    col1, col2 = st.columns(2)
    col1.subheader("Part des produits remboursés par forme")
    rb = gold("remboursement_par_forme")
    col1.plotly_chart(px.bar(rb, x="forme_groupe", y="pct_rembourses", hover_data=["nb_produits"],
                             labels={"pct_rembourses": "% remboursés", "forme_groupe": ""}),
                      use_container_width=True)
    col2.subheader("Princeps vs génériques")
    col2.dataframe(gold("princeps_vs_generiques"), hide_index=True, use_container_width=True)
    col2.markdown("**Aide à la politique de remboursement (CNOPS)** : les formes à faible taux de remboursement "
                  "et prix médian élevé sont les candidates prioritaires à une révision ; la substitution "
                  "générique réduit directement la base de remboursement.")

    st.subheader("Top 20 des produits les plus chers")
    st.dataframe(gold("top20_chers"), hide_index=True, use_container_width=True)
    with st.expander(f"Produits hospitaliers sans prix public (PPV = 0) : {int(k.nb_hospitaliers)} codes"):
        st.dataframe(gold("hospitaliers_par_forme"), hide_index=True)
        st.dataframe(gold("produits_hospitaliers"), hide_index=True, use_container_width=True)


# ===========================================================================
# 2. FLUX STREAMING
# ===========================================================================
elif page == PAGES[1]:
    st.title("Suivi de l'ingestion temps réel (Spark Structured Streaming)")
    st.caption("Lancer `scripts/stream_simulator.py` et `src/streaming_ingest.py` dans deux terminaux.")
    auto = st.toggle("Rafraîchissement automatique (3 s)", value=False)
    status = api_get("/stream/status")
    if status is None:  # repli sans API
        import json
        status = json.loads(config.STREAM_STATUS.read_text(encoding="utf-8")) if config.STREAM_STATUS.exists() else {}
        status["agg_pg"] = gold_nocache("stream_agg_pg").to_dict("records")
        status["agg_forme"] = gold_nocache("stream_agg_forme").head(15).to_dict("records")
    c = st.columns(4)
    c[0].metric("État", status.get("etat", "inactif"))
    c[1].metric("Dernier micro-lot", status.get("last_batch_id", "-"))
    c[2].metric("Produits agrégés", status.get("total_produits", 0))
    c[3].metric("Lignes en bronze", status.get("lignes_bronze", "-"))
    st.caption(f"Fichiers reçus dans stream_input : {status.get('fichiers_en_attente_ou_recus', '-')} | "
               f"mise à jour : {status.get('updated_at', '-')}")
    col1, col2 = st.columns(2)
    if status.get("agg_pg"):
        df = pd.DataFrame(status["agg_pg"])
        col1.subheader("Par princeps / générique")
        col1.plotly_chart(px.bar(df, x="PRINCEPS_GENERIQUE", y="nb_produits", text="ppv_moyen",
                                 labels={"nb_produits": "Produits", "PRINCEPS_GENERIQUE": ""}),
                          use_container_width=True)
    if status.get("agg_forme"):
        df = pd.DataFrame(status["agg_forme"])
        col2.subheader("Par forme (top 15)")
        col2.dataframe(df, hide_index=True, use_container_width=True)
    if not status.get("agg_pg"):
        st.info("Aucun micro-lot traité pour l'instant.")
    if auto:
        time.sleep(3)
        st.rerun()


# ===========================================================================
# 3. EXPLORATION
# ===========================================================================
elif page == PAGES[2]:
    st.title("Exploration du référentiel")
    cat = gold("catalogue")
    if cat.empty:
        st.stop()
    c = st.columns(4)
    formes = c[0].multiselect("Famille de forme", sorted(cat.forme_groupe.unique()))
    pg = c[1].multiselect("Princeps / générique", ["P", "G"])
    remb = c[2].multiselect("Remboursement (%)", sorted(cat.taux_remboursement.unique()))
    texte = c[3].text_input("Recherche (nom ou DCI)")
    pmin, pmax = st.slider("Plage de PPV (DH)", 0.0, float(cat.PPV.max()), (0.0, float(cat.PPV.max())))
    f = cat[(cat.PPV >= pmin) & (cat.PPV <= pmax)]
    if formes:
        f = f[f.forme_groupe.isin(formes)]
    if pg:
        f = f[f.PRINCEPS_GENERIQUE.isin(pg)]
    if remb:
        f = f[f.taux_remboursement.isin(remb)]
    if texte:
        t = texte.upper()
        f = f[f.NOM.str.contains(t, regex=False) | f.DCI1.str.contains(t, regex=False)]
    c = st.columns(3)
    c[0].metric("Produits", len(f))
    c[1].metric("PPV médian", fmt_dh(f.PPV.median()) if len(f) else "-")
    c[2].metric("Génériques", f"{(f.PRINCEPS_GENERIQUE == 'G').mean() * 100:.0f} %" if len(f) else "-")
    st.plotly_chart(px.box(f, x="forme_groupe", y="PPV", color="PRINCEPS_GENERIQUE", log_y=True,
                           labels={"PPV": "PPV (DH, échelle log)", "forme_groupe": ""}),
                    use_container_width=True)
    st.dataframe(f.sort_values("PPV", ascending=False), hide_index=True, use_container_width=True)


# ===========================================================================
# 4. SIMULATEUR DE PRIX
# ===========================================================================
elif page == PAGES[3]:
    st.title("Simulateur de prix (modèle MLlib)")
    st.caption("Estimer le prix public attendu d'un médicament à partir de ses caractéristiques : "
               "prix de référence pour un nouveau générique ou contrôle d'un prix proposé.")
    if not api_ok:
        st.error(f"L'API ({API_URL}) est nécessaire pour la prédiction : lancez `uvicorn api.main:app`.")
        st.stop()
    opts = api_get("/options")
    # Famille et forme détaillée hors du formulaire : la liste des formes suit la famille choisie
    c = st.columns(2)
    forme = c[0].selectbox("Famille de forme", opts["forme_groupe"])
    formes_dispo = opts.get("formes_par_groupe", {}).get(forme, [forme])
    forme_det = c[1].selectbox("Forme détaillée", formes_dispo)
    with st.form("simu"):
        c = st.columns(2)
        dci = c[0].selectbox("DCI principale", opts["dci_principale"],
                             index=opts["dci_principale"].index("AMOXICILLINE")
                             if "AMOXICILLINE" in opts["dci_principale"] else 0)
        cond = c[1].selectbox("Conditionnement", opts["conditionnement"])
        c = st.columns(4)
        dosage = c[0].number_input("Dosage", min_value=0.0, value=500.0)
        unite = c[1].selectbox("Unité", opts["unite_principale"])
        nb_unites = c[2].number_input("Nombre d'unités", min_value=1, value=12)
        volume = c[3].number_input("Volume (ml, 0 = sans objet)", min_value=0.0, value=0.0)
        c = st.columns(3)
        nb_dci = c[0].number_input("Nombre de principes actifs", 1, 5, 1)
        gen = c[1].radio("Type", ["Générique", "Princeps"], horizontal=True) == "Générique"
        taux = c[2].radio("Remboursement", [70, 0], horizontal=True, format_func=lambda x: f"{x} %")
        submit = st.form_submit_button("Estimer le prix")
    if submit:
        payload = {"forme_groupe": forme, "dci_principale": dci,
                   "forme_detail": forme_det, "conditionnement": cond,
                   "dosage": dosage or None, "unite_dosage": unite, "nb_unites": int(nb_unites),
                   "volume_ml": volume or None, "nb_dci": int(nb_dci), "is_generique": gen,
                   "taux_remboursement": int(taux)}
        r = requests.post(f"{API_URL}/predict", json=payload, timeout=60)
        if r.ok:
            res = r.json()
            c = st.columns(3)
            c[0].metric("PPV prédit", fmt_dh(res["ppv_predit"]))
            c[1].metric("Si princeps", fmt_dh(res["ppv_si_princeps"]))
            c[2].metric("Si générique", fmt_dh(res["ppv_si_generique"]),
                        delta=f"-{res['economie_generique_pct']} %" if res["economie_generique_pct"] else None,
                        delta_color="inverse")
            mm = gold("model_metrics")
            mape = mm.loc[mm.retenu, "mape_mediane_pct"].iloc[0] if not mm.empty else float("nan")
            st.success(f"**Prix de référence pour un nouveau générique** : environ "
                       f"{fmt_dh(res['ppv_si_generique'])} (modèle : {res['modele']}). "
                       f"L'erreur relative médiane du modèle sur le jeu de test est de {mape:.0f} % : "
                       "à utiliser comme ordre de grandeur, à confronter aux produits comparables ci-dessous.")
            cat = gold("catalogue")
            comp = cat[(cat.dci_principale == dci) & (cat.forme_groupe == forme)]
            if len(comp):
                st.subheader("Produits comparables du référentiel (même DCI et forme)")
                st.dataframe(comp.sort_values("PPV")[["NOM", "DOSAGE1", "PRESENTATION", "PRINCEPS_GENERIQUE",
                                                      "taux_remboursement", "PPV"]],
                             hide_index=True, use_container_width=True)
            with st.expander("Entrée envoyée au PipelineModel"):
                st.json(res["entree_modele"])
        else:
            st.error(r.text)


# ===========================================================================
# 5. PERFORMANCE DES MODÈLES
# ===========================================================================
elif page == PAGES[4]:
    st.title("Performance des modèles MLlib")
    m = gold("model_metrics")
    if m.empty:
        st.stop()
    cols = ["modele", "rmse_log", "mae_log", "r2_log", "mae_dh", "mape_mediane_pct",
            "part_erreur_moins_20pct", "duree_s", "retenu"]
    st.dataframe(m[cols], hide_index=True, use_container_width=True)
    st.caption("Échelle log : cible = log1p(PPV). MAPE médiane = erreur relative médiane en DH. "
               "« part_erreur_moins_20pct » = % de produits prédits à ±20 % près.")
    c1, c2 = st.columns(2)
    c1.plotly_chart(px.bar(m, x="modele", y="r2_log", title="R² (échelle log)", text_auto=".3f"),
                    use_container_width=True)
    c2.plotly_chart(px.bar(m, x="modele", y="mape_mediane_pct", title="MAPE médiane (%)", text_auto=".1f"),
                    use_container_width=True)
    p = gold("predictions_test")
    fig = px.scatter(p, x="PPV", y="ppv_predit", color="forme_groupe", log_x=True, log_y=True, opacity=0.6,
                     hover_data=["NOM", "PRESENTATION"], title="Réel vs prédit (jeu de test, échelle log)")
    lim = [p.PPV.min(), p.PPV.max()]
    fig.add_shape(type="line", x0=lim[0], y0=lim[0], x1=lim[1], y1=lim[1], line=dict(dash="dash", color="grey"))
    st.plotly_chart(fig, use_container_width=True)
    c1, c2 = st.columns(2)
    c1.subheader("Erreur par tranche de prix")
    c1.dataframe(gold("erreurs_par_tranche"), hide_index=True)
    c2.subheader("Erreur par famille de forme")
    c2.dataframe(gold("erreurs_par_forme"), hide_index=True)
    fi = gold("feature_importance_variable")
    if not fi.empty:
        c1, c2 = st.columns(2)
        c1.plotly_chart(px.bar(fi.sort_values("importance"), x="importance", y="variable", orientation="h",
                               title="Importance par variable (somme des modalités)"), use_container_width=True)
        fd = gold("feature_importance").head(20)
        c2.plotly_chart(px.bar(fd.sort_values("importance"), x="importance", y="feature", orientation="h",
                               title="Top 20 features détaillées"), use_container_width=True)


# ===========================================================================
# 6. ANOMALIES DE PRIX
# ===========================================================================
elif page == PAGES[5]:
    st.title("Détection d'anomalies de prix")
    st.caption("Chaque produit est prédit par un modèle entraîné sans lui (validation croisée 3 folds). "
               "Par défaut, anomalie = PPV réel au moins 3 fois supérieur au prix attendu et surcoût ≥ 100 DH.")
    oof = gold("predictions_oof")
    if oof.empty:
        st.stop()
    seuil = st.slider("Ratio réel / prédit minimal", 1.5, 10.0, 3.0, 0.5)
    surcout = st.number_input("Surcoût minimal (DH)", 0, 10000, 100, 10)
    an = oof[(oof.ratio_reel_predit >= seuil) & (oof.surcout_dh >= surcout)].sort_values("surcout_dh",
                                                                                           ascending=False)
    c = st.columns(4)
    c[0].metric("Produits signalés", len(an))
    c[1].metric("dont princeps", int((an.PRINCEPS_GENERIQUE == "P").sum()))
    c[2].metric("Écarts à des comparables", int((an.type_signal == "écart aux produits comparables").sum()))
    c[3].metric("Surcoût cumulé (1 boîte de chaque)", fmt_dh(an.surcout_dh.sum()))
    oof["anomalie"] = (oof.ratio_reel_predit >= seuil) & (oof.surcout_dh >= surcout)
    fig = px.scatter(oof, x="ppv_predit", y="PPV", color="anomalie", log_x=True, log_y=True, opacity=0.6,
                     hover_data=["NOM", "PRESENTATION", "ratio_reel_predit"],
                     color_discrete_map={True: "#d62728", False: "#9fb3c8"},
                     title="PPV réel vs prix attendu par le modèle")
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(an[["NOM", "DCI1", "FORME", "PRESENTATION", "PRINCEPS_GENERIQUE", "PPV", "ppv_predit",
                     "ratio_reel_predit", "surcout_dh", "type_signal"]], hide_index=True, use_container_width=True)
    st.warning("**Lecture décisionnelle** : ces produits sont des candidats à une révision de prix ou à une "
               "vérification (erreur de saisie, conditionnement particulier, innovation sans équivalent). "
               "Le modèle ne connaît ni les coûts de production ni l'innovation thérapeutique : "
               "un signal n'est pas une preuve de prix abusif.")

"""Tableau de bord « Climat européen 1950-2025 » (Streamlit).

Source : MongoDB Atlas (base climat_europe) si MONGO_URI est défini (st.secrets ou variable
d'environnement), sinon instantané CSV du dossier app/data. Aucun secret n'est stocké dans le dépôt.
Lancement : streamlit run app/streamlit_app.py
"""
import json
import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data")
DB_NAME = "climat_europe"
GROUPES = {1: "Continental", 2: "Très arrosé", 3: "Océanique", 4: "Méditerranéen", 5: "Chaud et sec"}

st.set_page_config(page_title="Climat européen 1950-2025", page_icon="🌡️", layout="wide")


def get_uri():
    try:
        if "MONGO_URI" in st.secrets:
            return st.secrets["MONGO_URI"]
    except Exception:
        pass
    return os.environ.get("MONGO_URI")


@st.cache_data(ttl=3600, show_spinner="Chargement des données…")
def load():
    """Retourne (annual, city, clusters, metrics, source, counts)."""
    uri = get_uri()
    if uri:
        try:
            from pymongo import MongoClient
            db = MongoClient(uri, serverSelectionTimeoutMS=6000)[DB_NAME]
            def get(c):
                return pd.DataFrame(list(db[c].find({}, {"_id": 0})))
            annual, city, clusters = get("processed_climate_annual"), get("processed_climate_city"), get("ml_clusters")
            metrics = db["ml_metrics"].find_one({"_id": "latest"}) or {}
            metrics.pop("_id", None)
            counts = {c: db[c].estimated_document_count() for c in
                      ["raw_climate", "processed_climate_annual", "processed_climate_city",
                       "processed_climate_report", "ml_clusters", "ml_metrics"]}
            if len(annual) and len(city):
                return annual, city, clusters, metrics, "MongoDB Atlas (direct)", counts
        except Exception as e:  # repli silencieux mais signalé dans l'interface
            st.session_state["atlas_error"] = str(e)[:160]
    def csv(n):
        p = os.path.join(DATA, n + ".csv")
        return pd.read_csv(p) if os.path.exists(p) else pd.DataFrame()
    annual, city, clusters = csv("processed_climate_annual"), csv("processed_climate_city"), csv("ml_clusters")
    mp = os.path.join(DATA, "ml_resultats.json")
    metrics = json.load(open(mp, encoding="utf-8")) if os.path.exists(mp) else {}
    return annual, city, clusters, metrics, "Instantané CSV (hors ligne)", {}


annual, city, clusters, metrics, source, counts = load()

st.title("🌡️ Climat européen 1950-2025")
st.caption("40 villes · données ERA5 via Open-Meteo · MongoDB Atlas · PySpark · scikit-learn")
(st.success if source.startswith("MongoDB") else st.warning)(f"Source des données : {source}")
if "atlas_error" in st.session_state and not source.startswith("MongoDB"):
    st.caption(f"Connexion Atlas indisponible : {st.session_state['atlas_error']}")

if annual.empty or city.empty:
    st.error("Aucune donnée : définir MONGO_URI (st.secrets) ou lancer `python app/export_snapshot.py` "
             "pour créer les CSV dans app/data.")
    st.stop()

# Régimes climatiques (groupes K-means)
if not clusters.empty:
    city = city.merge(clusters[["city", "cluster"]], on="city", how="left")
    city["regime"] = city["cluster"].map(GROUPES)
    annual = annual.merge(city[["city", "cluster", "regime"]], on="city", how="left")

# Barre latérale : filtres
st.sidebar.header("Filtres")
y_min, y_max = int(annual["year"].min()), int(annual["year"].max())
yr = st.sidebar.slider("Période", y_min, y_max, (y_min, y_max))
regimes = sorted(city["regime"].dropna().unique()) if "regime" in city else []
sel_reg = st.sidebar.multiselect("Régimes climatiques", regimes, default=regimes)
cities_all = sorted(city[city["regime"].isin(sel_reg)]["city"]) if regimes else sorted(city["city"])
a = annual[(annual["year"].between(*yr)) & (annual["city"].isin(cities_all))]

# Indicateurs clés
c1, c2, c3, c4 = st.columns(4)
c1.metric("Écart 1995-2025 vs 1950-1980", f"+{city['delta_c_1995_2025_vs_1950_1980'].mean():.2f} °C")
c2.metric("Tendance 1950-2025", f"+{city['trend_c_per_decade'].mean():.2f} °C / décennie")
c3.metric("Villes", f"{city['city'].nunique()}")
c4.metric("Années-villes retenues", f"{len(annual):,}".replace(",", " "))

t1, t2, t3, t4, t5, t6 = st.tabs(["Vue d'ensemble", "Une ville", "Carte", "Groupes (K-means)",
                                  "Prédiction (régression)", "Architecture cloud"])

with t1:
    base = annual[annual["year"].between(1950, 1980)].groupby("city")["tmean"].mean().rename("base")
    d = a.merge(base, on="city")
    d["ecart"] = d["tmean"] - d["base"]
    g = d.groupby("year")["ecart"].mean().reset_index()
    fig = px.bar(g, x="year", y="ecart", color="ecart", color_continuous_scale="RdBu_r",
                 color_continuous_midpoint=0,
                 labels={"year": "Année", "ecart": "Écart (°C)"},
                 title="Écart de température moyenne à la période 1950-1980 (moyenne des villes)")
    fig.update_layout(coloraxis_showscale=False)
    st.plotly_chart(fig, use_container_width=True)
    tt = city.sort_values("trend_c_per_decade")
    cc1, cc2 = st.columns(2)
    cc1.subheader("Réchauffement le plus rapide")
    cc1.dataframe(tt.tail(5).iloc[::-1][["city", "trend_c_per_decade"]]
                  .rename(columns={"city": "Ville", "trend_c_per_decade": "°C / décennie"}).round(2),
                  hide_index=True)
    cc2.subheader("Réchauffement le plus lent")
    cc2.dataframe(tt.head(5)[["city", "trend_c_per_decade"]]
                  .rename(columns={"city": "Ville", "trend_c_per_decade": "°C / décennie"}).round(2),
                  hide_index=True)

with t2:
    v = st.selectbox("Ville", sorted(city["city"]), index=sorted(city["city"]).index("Paris")
                     if "Paris" in set(city["city"]) else 0)
    s = annual[(annual["city"] == v) & annual["year"].between(*yr)].sort_values("year")
    row = city[city["city"] == v].iloc[0]
    m1, m2, m3 = st.columns(3)
    m1.metric("Tendance", f"+{row['trend_c_per_decade']:.2f} °C / décennie")
    m2.metric("Écart 1995-2025 vs 1950-1980", f"+{row['delta_c_1995_2025_vs_1950_1980']:.2f} °C")
    m3.metric("Groupe", str(row.get("regime", "—")))
    f = px.scatter(s, x="year", y="tmean",
                   labels={"year": "Année", "tmean": "Température moyenne (°C)"},
                   title=f"{v} : température annuelle moyenne")
    if len(s) > 2:  # droite des moindres carrés calculée sans dépendance supplémentaire
        import numpy as np
        pente, ordonnee = np.polyfit(s["year"], s["tmean"], 1)
        f.add_trace(go.Scatter(x=s["year"], y=pente * s["year"] + ordonnee, mode="lines",
                               name=f"tendance {pente * 10:+.2f} °C/déc."))
    st.plotly_chart(f, use_container_width=True)
    o1, o2 = st.columns(2)
    o1.plotly_chart(px.bar(s, x="year", y="precip_total", title="Précipitations (mm / an)"),
                    use_container_width=True)
    o2.plotly_chart(px.line(s, x="year", y=["hot_days_30", "frost_days"],
                            title="Jours chauds (≥ 30 °C) et jours de gel"), use_container_width=True)

with t3:
    cm = city[city["city"].isin(cities_all)]
    fig = px.scatter_geo(cm, lat="latitude", lon="longitude", hover_name="city",
                         color="trend_c_per_decade", color_continuous_scale="YlOrRd",
                         size="trend_c_per_decade", size_max=18, scope="europe",
                         labels={"trend_c_per_decade": "°C / décennie"},
                         title="Vitesse de réchauffement par ville")
    st.plotly_chart(fig, use_container_width=True)

with t4:
    if clusters.empty:
        st.info("Collection ml_clusters absente.")
    else:
        km = metrics.get("kmeans", {})
        k1, k2, k3 = st.columns(3)
        k1.metric("Groupes (k)", km.get("k", "—"))
        k2.metric("Silhouette", f"{km.get('silhouette', float('nan')):.3f}")
        k3.metric("Stabilité (ARI moyen)", f"{km.get('ari_moyen', float('nan')):.2f}")
        cl = clusters.merge(city[["city", "regime", "trend_c_per_decade"]], on="city", how="left")
        fig = px.scatter(cl, x="pca1", y="pca2", color="regime", text="city",
                         title="Les 40 villes projetées en 2 dimensions (ACP)")
        fig.update_traces(textposition="top center", textfont_size=9)
        st.plotly_chart(fig, use_container_width=True)
        syn = (city.groupby("regime").agg(villes=("city", "count"),
                                          tendance=("trend_c_per_decade", "mean"),
                                          temperature=("tmean_mean", "mean")).round(2).reset_index())
        st.dataframe(syn.rename(columns={"regime": "Régime", "villes": "Villes",
                                         "tendance": "°C / décennie", "temperature": "T° moyenne"}),
                     hide_index=True)

with t5:
    rg = metrics.get("regression", {})
    if not rg:
        st.info("Collection ml_metrics absente.")
    else:
        st.write(f"Entraînement : {rg['entrainement']} ({rg['n_train']} lignes) · "
                 f"test : {rg['test']} ({rg['n_test']} lignes, jamais vues à l'entraînement).")
        rows = [{"Modèle": n, "RMSE test (°C)": v["test"]["rmse"], "R² test": v["test"]["r2"],
                 "Biais test (°C)": v["test"]["biais"]} for n, v in rg["modeles"].items()]
        df = pd.DataFrame(rows).round(2)
        st.plotly_chart(px.bar(df, x="Modèle", y="RMSE test (°C)", text="RMSE test (°C)",
                               title="Erreur sur 2016-2025 (plus bas = mieux)"), use_container_width=True)
        st.dataframe(df, hide_index=True)
        imp = pd.Series(rg["importance_foret"]).sort_values()
        st.plotly_chart(px.bar(imp, orientation="h", labels={"value": "Importance", "index": ""},
                               title="Variables utilisées par la forêt aléatoire"), use_container_width=True)
        st.caption("Les modèles prédisent la température d'une ville ; la latitude explique l'essentiel. "
                   "Le biais négatif montre qu'ils sous-estiment encore le réchauffement récent.")

with t6:
    st.markdown("""
**Chaîne de traitement** : Open-Meteo (ERA5) → *extraction* (Python, reprise automatique) →
**MongoDB Atlas** → *traitement* (pandas + PySpark) → *visualisation* → *machine learning*.

| Couche | Collection(s) | Rôle |
|---|---|---|
| Bronze | `raw_climate` | Données brutes, 1 document par ville et par année |
| Silver | `processed_climate_*` | Données nettoyées et agrégées |
| Gold | `ml_clusters`, `ml_metrics` | Résultats du machine learning |
""")
    if counts:
        st.dataframe(pd.DataFrame({"Collection": list(counts), "Documents": list(counts.values())}),
                     hide_index=True)
    else:
        st.caption("Les comptages de collections s'affichent en mode connecté à Atlas.")

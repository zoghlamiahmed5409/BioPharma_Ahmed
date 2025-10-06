# dashboard.py
import streamlit as st
from elasticsearch import Elasticsearch
import pandas as pd
from config import ELASTICSEARCH_HOST, ES_INDEX_KPIS, ES_INDEX_RAW

st.set_page_config(page_title="BioPharma Live Dashboard", layout="wide")

es = Elasticsearch([ELASTICSEARCH_HOST])

st.title("BioPharma Live Analytics")

# Top KPIs : recupérer les derniers KPIs (derniers 50 docs)
def fetch_latest_kpis(limit=50):
    body = {"size": limit, "sort": [{"timestamp": {"order": "desc"}}], "query": {"match_all": {}}}
    res = es.search(index=ES_INDEX_KPIS, body=body)
    hits = [h["_source"] for h in res["hits"]["hits"]]
    return pd.DataFrame(hits)

df_kpis = fetch_latest_kpis(200)
if df_kpis.empty:
    st.warning("Aucun KPI trouvé dans Elasticsearch. Assure-toi que le consumer Spark tourne et indexe les données.")
else:
    # Afficher quelques KPIs globaux
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Lots (distinct)", int(df_kpis["lot_id"].nunique()))
    col2.metric("Produits units (sum)", int(df_kpis["produced_units"].sum()))
    col3.metric("Volume total (L)", float(df_kpis["sum_volume"].sum()))
    col4.metric("Avg contamination", round(df_kpis["avg_contamination"].mean(), 4))

    st.subheader("KPIs par Lot (derniers enregistrements)")
    st.dataframe(df_kpis[["timestamp", "lot_id", "avg_temperature", "avg_pH", "avg_rendement", "avg_contamination", "produced_units"]].sort_values("timestamp", ascending=False).head(200))

    st.subheader("Courbes temporelles (ex: avg_temperature / avg_contamination)")
    if "ts" not in df_kpis.columns:
        df_kpis["ts"] = pd.to_datetime(df_kpis["timestamp"])
    chart_df = df_kpis.set_index("ts").resample("1T").mean()[["avg_temperature", "avg_contamination", "avg_rendement"]]
    st.line_chart(chart_df)

    st.subheader("Alertes détectées")
    alerts = df_kpis.explode("alerts")[["timestamp", "lot_id", "alerts"]].dropna()
    st.dataframe(alerts.sort_values("timestamp", ascending=False).head(200))
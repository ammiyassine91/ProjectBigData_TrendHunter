"""Trend Hunter : tableau de bord Streamlit sur la table PostgreSQL `trends`."""
import os

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

st.set_page_config(page_title="Trend Hunter", layout="wide")
st.title("Trend Hunter")


@st.cache_resource
def get_engine():
    return create_engine(URL.create(
        "postgresql+psycopg2",
        username=os.getenv("PG_USER", "postgres"),
        password=os.getenv("PG_PASSWORD", "trends"),
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        database=os.getenv("PG_DB", "trends"),
    ), pool_pre_ping=True)


@st.cache_data(ttl=5)
def load(minutes):
    # Période comptée depuis la dernière fenêtre reçue (évite les décalages horaires)
    query = text("""
        SELECT window_start, source, word, "count" AS mentions
        FROM trends
        WHERE window_start >= (SELECT MAX(window_start) FROM trends)
                              - make_interval(mins => :minutes)
    """)
    return pd.read_sql(query, get_engine(), params={"minutes": minutes})


minutes = st.sidebar.selectbox("Période (minutes)", [15, 60, 360, 1440], index=1)
top_n = st.sidebar.slider("Nombre de mots", 5, 30, 10)


@st.fragment(run_every="10s")
def show():
    try:
        df = load(minutes)
    except Exception as e:
        st.error(f"Lecture de PostgreSQL impossible : {e}")
        return
    if df.empty:
        st.info("Aucune donnée pour le moment.")
        return

    sources = sorted(df["source"].unique())
    chosen = st.multiselect("Plateformes", sources, default=sources)
    df = df[df["source"].isin(chosen)]
    if df.empty:
        st.info("Choisissez au moins une plateforme.")
        return

    top = df.groupby("word")["mentions"].sum().nlargest(top_n)

    col1, col2, col3 = st.columns(3)
    col1.metric("Mot n° 1", top.index[0])
    col2.metric("Occurrences du mot n° 1", int(top.iloc[0]))
    col3.metric("Dernière fenêtre", df["window_start"].max().strftime("%H:%M"))

    st.subheader("Mots les plus fréquents")
    st.bar_chart(top, horizontal=True, sort="-mentions")

    st.subheader("Évolution des 5 premiers mots")
    evolution = (df[df["word"].isin(top.index[:5])]
                 .pivot_table(index="window_start", columns="word",
                              values="mentions", aggfunc="sum", fill_value=0))
    st.line_chart(evolution)

    st.subheader("Détail")
    st.dataframe(top.reset_index(), hide_index=True)


show()

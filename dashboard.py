"""Trend Hunter : tableau de bord Streamlit avec tendances émergentes et sentiment."""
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
        host=os.getenv("PG_HOST", "127.0.0.1"),
        port=int(os.getenv("PG_PORT", "5432")),
        database=os.getenv("PG_DB", "trends"),
    ), pool_pre_ping=True)


@st.cache_data(ttl=5)
def load(minutes):
    query = text("""
        SELECT window_start, source, word, "count" AS mentions,
               avg_sentiment, pos_count, neu_count, neg_count
        FROM trends
        WHERE window_start >= (SELECT MAX(window_start) FROM trends)
                              - make_interval(mins => :minutes)
    """)
    return pd.read_sql(query, get_engine(), params={"minutes": minutes})


def sentiment_label(score):
    if pd.isna(score):
        return "—"
    if score >= 0.05:
        return "Positif"
    if score <= -0.05:
        return "Négatif"
    return "Neutre"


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
    df = df[df["source"].isin(chosen)].copy()
    if df.empty:
        st.info("Choisissez au moins une plateforme.")
        return

    df["sent_sum"] = df["avg_sentiment"] * df["mentions"]
    top = df.groupby("word")["mentions"].sum().nlargest(top_n)
    global_sent = df["sent_sum"].sum() / df["mentions"].sum()

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Mot n° 1", top.index[0])
    col2.metric("Occurrences du mot n° 1", int(top.iloc[0]))
    col3.metric(
        "Sentiment moyen",
        sentiment_label(global_sent),
        f"score {global_sent:+.2f}",
        delta_color="off",
    )
    col4.metric("Dernière fenêtre", df["window_start"].max().strftime("%H:%M"))

    st.subheader("Mots les plus fréquents")
    st.bar_chart(top, horizontal=True, sort="-mentions")

    st.subheader("Tendances en hausse")
    windows = sorted(df["window_start"].unique())
    if len(windows) >= 2:
        mid = len(windows) // 2
        prev_df = df[df["window_start"].isin(windows[:mid])]
        curr_df = df[df["window_start"].isin(windows[mid:])]

        emerging = (
            pd.DataFrame({
                "Actuel": curr_df.groupby("word")["mentions"].sum(),
                "Précédent": prev_df.groupby("word")["mentions"].sum(),
            })
            .fillna(0)
            .astype(int)
        )
        emerging["Évolution"] = emerging["Actuel"] - emerging["Précédent"]
        prev_nonzero = emerging["Précédent"].where(emerging["Précédent"] > 0)
        emerging["Croissance (%)"] = (
            emerging["Évolution"] / prev_nonzero * 100
        ).round(1)

        curr_sent = curr_df.groupby("word").agg(
            sent_sum=("sent_sum", "sum"),
            mentions=("mentions", "sum"),
        )
        curr_sent["Score"] = (curr_sent["sent_sum"] / curr_sent["mentions"]).round(2)

        emerging = emerging.join(curr_sent[["Score"]])
        emerging["Sentiment"] = emerging["Score"].apply(sentiment_label)
        emerging = (
            emerging.sort_values(["Évolution", "Actuel"], ascending=False)
            .head(top_n)
            .reset_index()
            .rename(columns={"word": "Mot"})
        )
        st.dataframe(
            emerging[
                ["Mot", "Actuel", "Précédent", "Évolution", "Croissance (%)", "Sentiment", "Score"]
            ],
            hide_index=True,
        )
    else:
        st.info("En attente d'une deuxième fenêtre pour calculer les tendances en hausse.")

    st.subheader("Analyse sentimentale par plateforme")
    sent_platform = (
        df.groupby("source")[["pos_count", "neu_count", "neg_count"]]
        .sum()
        .rename(
            columns={
                "pos_count": "Positif",
                "neu_count": "Neutre",
                "neg_count": "Négatif",
            }
        )
        .reset_index()
    )
    st.bar_chart(
        sent_platform,
        x="source",
        y=["Positif", "Neutre", "Négatif"],
        color=["#2ecc71", "#95a5a6", "#e74c3c"],
        stack="normalize",
    )

    st.subheader("Évolution des 5 premiers mots")
    evolution = (
        df[df["word"].isin(top.index[:5])]
        .pivot_table(
            index="window_start",
            columns="word",
            values="mentions",
            aggfunc="sum",
            fill_value=0,
        )
    )
    st.line_chart(evolution)

    st.subheader("Détail avec sentiment")
    detail = (
        df.groupby("word")
        .agg(
            mentions=("mentions", "sum"),
            sent_sum=("sent_sum", "sum"),
            pos_count=("pos_count", "sum"),
            neu_count=("neu_count", "sum"),
            neg_count=("neg_count", "sum"),
        )
        .sort_values("mentions", ascending=False)
        .head(top_n)
    )
    detail["Score moyen"] = (detail["sent_sum"] / detail["mentions"]).round(2)
    detail["Sentiment"] = detail["Score moyen"].apply(sentiment_label)
    detail = (
        detail.reset_index()
        .rename(
            columns={
                "word": "Mot",
                "mentions": "Mentions",
                "pos_count": "Positif",
                "neu_count": "Neutre",
                "neg_count": "Négatif",
            }
        )
    )
    st.dataframe(
        detail[["Mot", "Mentions", "Sentiment", "Score moyen", "Positif", "Neutre", "Négatif"]],
        hide_index=True,
    )


show()
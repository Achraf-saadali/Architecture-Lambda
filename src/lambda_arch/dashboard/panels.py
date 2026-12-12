"""Contenu de chaque page. Une page = une couche de l'architecture."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from lambda_arch.dashboard import charts, data, diagram
from lambda_arch.dashboard.theme import BATCH, SERVING, SPEED, empty_state
from lambda_arch.datasets import Dataset
from lambda_arch.serving_layer import metrics

ABOUT = (
    "Chaque événement est publié une seule fois dans Kafka, puis traité par deux chemins complémentaires. "
    "La speed layer, fondée sur Spark Structured Streaming, agrège par minute en quelques secondes ; ses résultats "
    "restent provisoires, un watermark écartant les événements trop tardifs. La batch layer archive les événements "
    "bruts au format Avro ; toutes les dix minutes, Airflow orchestre un recalcul complet avec Spark et publie des "
    "vues Parquet lisibles dans Hive. La serving layer les fusionne : le batch fait foi jusqu'au cutoff, "
    "la speed layer couvre les minutes suivantes."
)


def _top(df: pd.DataFrame, ds: Dataset, measure: str, n: int = 10) -> pd.DataFrame:
    top = df.groupby(ds.dimension, as_index=False)[measure].sum().nlargest(n, measure)
    top[ds.dimension] = top[ds.dimension].astype(str)
    return top


def _derived_charts(win: pd.DataFrame, ds: Dataset, color: str) -> None:
    """Courbes des ratios dérivés, puis tendance et variation de l'activité."""
    if win.empty:
        return
    cols = st.columns(2)
    for index, metric in enumerate(ds.derived_metrics):
        with cols[index % 2]:
            charts.show(charts.line(win.tail(60), metric.name, color, metric.label, suffix=" %" if metric.percent else ""),
                        metric.label)
    trend, change = metrics.rolling(win.tail(120), "events"), metrics.change_rate(win.tail(120))
    c1, c2 = st.columns(2)
    with c1:
        if not trend.empty:
            charts.show(charts.rolling(trend, "events", color, ds.label("events")), f"{ds.label('events')} : moyenne mobile")
    with c2:
        if not change.empty:
            charts.show(charts.line(change, "change_rate", color, "Variation", suffix=" %"), "Variation par rapport à la fenêtre précédente")


# --------------------------------------------------------------------------- #
# Page : À propos
# --------------------------------------------------------------------------- #
def about() -> None:
    diagram.render()
    with st.container(key="about-text"):
        st.markdown(ABOUT)


# --------------------------------------------------------------------------- #
# Page : speed layer
# --------------------------------------------------------------------------- #
def speed(ds: Dataset) -> None:
    spd = data.load(ds.name, str(data.settings().data_dir))["speed"]
    if spd.empty:
        empty_state("Aucune donnée temps réel pour le moment.",
                    "Démarrez la speed layer et le producteur : <code>make up</code> puis <code>make producer</code>.")
        return
    win = data.per_window(spd, ds)
    last = spd[pd.to_datetime(spd["window_start"]).isin(win.tail(5)["window_start"])]
    c1, c2 = st.columns([3, 2])
    with c1:
        charts.show(charts.area(win.tail(60), "events", SPEED, ds.label("events"), provisional_last=True),
                    f"{ds.label('events')} par minute")
    with c2:
        charts.show(charts.bars(_top(last, ds, "events"), ds.dimension, "events", SPEED, horizontal=True),
                    f"{ds.dimension_label} : classement (5 dernières fenêtres)")
    _derived_charts(win, ds, SPEED)


# --------------------------------------------------------------------------- #
# Page : batch layer
# --------------------------------------------------------------------------- #
def batch(ds: Dataset) -> None:
    d = data.load(ds.name, str(data.settings().data_dir))
    b, wm, h = d["batch"], d["watermark"], d["hourly"]
    if b.empty or wm is None:
        empty_state("Aucun recalcul batch publié pour le moment.",
                    "Le DAG Airflow <code>lambda_batch_layer</code> s'exécute toutes les 10 minutes, "
                    "dès que le master dataset contient des événements.")
        return
    win = data.per_window(b, ds)
    c1, c2 = st.columns([3, 2]) if not h.empty else (st.container(), None)
    with c1:
        charts.show(charts.area(win.tail(120), "events", BATCH, ds.label("events")), f"{ds.label('events')} par minute")
    if c2 is not None:
        with c2:
            hourly = h.groupby("hour_start", as_index=False)["revenue"].sum().sort_values("hour_start")
            hourly["hour_start"] = hourly["hour_start"].astype(str)
            charts.show(charts.bars(hourly.tail(48), "hour_start", "revenue", BATCH), f"{ds.label('revenue')} par heure")
    _derived_charts(win, ds, BATCH)


# --------------------------------------------------------------------------- #
# Page : serving layer
# --------------------------------------------------------------------------- #
def serving(ds: Dataset) -> None:
    d = data.load(ds.name, str(data.settings().data_dir))
    wm, merged_df, cmp_, hist = d["watermark"], d["merged"], d["comparison"], d["history"]
    if merged_df.empty:
        empty_state("Rien à fusionner pour le moment.", "Il faut au moins une des deux vues (speed ou batch).")
        return
    charts.show(charts.merged(merged_df, wm["cutoff"] if wm else None, "events"),
                f"{ds.label('events')} par minute : batch jusqu'au cutoff, speed ensuite")
    merged_win = data.per_window(merged_df, ds)
    _derived_charts(merged_win, ds, SERVING)
    if cmp_.empty:
        return
    per = cmp_.groupby("window_start", as_index=False)[["events_batch", "events_speed", "events_diff"]].sum()
    c1, c2 = st.columns([3, 2]) if len(hist) >= 2 else (st.container(), None)
    with c1:
        charts.show(charts.diff_bars(per.sort_values("window_start").tail(120)), "Événements comptés par le batch et absents de la speed layer")
    if c2 is not None:
        with c2:
            charts.show(charts.history(hist.tail(60)), "Part d'événements absents de la speed layer")

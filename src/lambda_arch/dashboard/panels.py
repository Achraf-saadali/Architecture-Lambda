"""Contenu de chaque onglet. Un onglet = une couche de l'architecture."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from lambda_arch.dashboard import charts, data, diagram
from lambda_arch.dashboard.kpi import kpi_row
from lambda_arch.dashboard.theme import BATCH, INK, SPEED, empty_state, note, section, status
from lambda_arch.datasets import Dataset
from lambda_arch.serving_layer import metrics


def _top(df: pd.DataFrame, ds: Dataset, measure: str, n: int = 10) -> pd.DataFrame:
    top = df.groupby(ds.dimension, as_index=False)[measure].sum().nlargest(n, measure)
    top[ds.dimension] = top[ds.dimension].astype(str)
    return top


def _derived_kpis(win: pd.DataFrame, ds: Dataset, accent: str) -> None:
    """Render registry-defined ratios without reimplementing formulas here."""
    if win.empty:
        return
    recent = win.tail(5)
    items = []
    for metric in ds.derived_metrics:
        value = recent[metric.name].replace([float("inf"), -float("inf")], pd.NA).mean()
        value = 0.0 if pd.isna(value) else float(value)
        items.append({"label": metric.label, "value": value, "accent": accent,
                      "decimals": 2, "suffix": "%" if metric.percent else ""})
    kpi_row(f"kpi_derived_{accent}_{ds.name}", items)


def _derived_charts(win: pd.DataFrame, ds: Dataset, color: str) -> None:
    """Show all declared derived ratios plus shared trend indicators."""
    if win.empty:
        return
    section("Indicateurs dérivés")
    cols = st.columns(2)
    for index, metric in enumerate(ds.derived_metrics):
        with cols[index % 2]:
            charts.show(charts.line(win.tail(60), metric.name, color, metric.label,
                                    suffix=" %" if metric.percent else ""))
    section("Tendance et variation de l'activité")
    trend, change = metrics.rolling(win.tail(120), "events"), metrics.change_rate(win.tail(120))
    c1, c2 = st.columns(2)
    with c1:
        if not trend.empty:
            charts.show(charts.rolling(trend, "events", color, ds.label("events")))
    with c2:
        if not change.empty:
            charts.show(charts.line(change, "change_rate", color,
                                    "Variation par rapport à la fenêtre précédente", suffix=" %"))


# --------------------------------------------------------------------------- #
# Onglet 1 : architecture
# --------------------------------------------------------------------------- #
def architecture() -> None:
    note("Chaque événement entre une seule fois par Kafka, puis suit deux chemins en parallèle : "
         "un chemin rapide pour voir l'activité tout de suite, un chemin lent pour obtenir des chiffres exacts. "
         "Le serving layer les réunit.")
    diagram.render()
    c1, c2, c3 = st.columns(3)
    c1.markdown(f'<span style="color:{SPEED};font-weight:600">Speed layer</span>', unsafe_allow_html=True)
    c1.markdown("Répond vite. Spark lit Kafka et recalcule les totaux de chaque minute toutes les 5 secondes. "
                "Les résultats sont provisoires : un événement qui arrive trop en retard est ignoré.")
    c2.markdown(f'<span style="color:{BATCH};font-weight:600">Batch layer</span>', unsafe_allow_html=True)
    c2.markdown("Répond juste. Tous les événements sont conservés tels quels (Avro). Airflow relance régulièrement "
                "un recalcul complet avec Spark et publie des tables Parquet dans Hive.")
    c3.markdown(f'<span style="color:{INK};font-weight:600">Serving layer</span>', unsafe_allow_html=True)
    c3.markdown("Réunit les deux. Le batch fait foi jusqu'à une date de coupure (cutoff), la speed layer couvre "
                "les minutes plus récentes. Zeppelin et ce tableau de bord lisent cette vue.")
    section("Composants")
    st.markdown(
        "| Composant | Rôle | Format |\n|---|---|---|\n"
        "| Apache Kafka | Reçoit les événements et les met à disposition des deux couches | Avro binaire |\n"
        "| Spark Structured Streaming | Agrège par minute et archive les événements bruts | Parquet, Avro |\n"
        "| Apache Hive | Catalogue SQL du master dataset et des vues | tables externes |\n"
        "| Apache Airflow | Relance le recalcul batch et contrôle ses résultats | DAG toutes les 10 minutes |\n"
        "| Apache Zeppelin | Requêtes SQL et tableaux de bord sur Hive | notebook |\n"
        "| Streamlit | Ce tableau de bord, lecture directe des fichiers Parquet | Parquet |"
    )


# --------------------------------------------------------------------------- #
# Onglet 2 : speed layer
# --------------------------------------------------------------------------- #
def speed(ds: Dataset) -> None:
    d = data.load(ds.name, str(data.settings().data_dir))
    spd = d["speed"]
    note("Vue calculée par Spark Structured Streaming à partir de Kafka. Elle se met à jour à chaque micro-lot ; "
         "la dernière fenêtre, repérée par un cercle creux, est encore en cours de remplissage.")
    if spd.empty:
        empty_state("Aucune donnée temps réel pour le moment.",
                    "Démarrez la speed layer et le producteur : <code>make up</code> puis <code>make producer</code>.")
        return

    age = (data.utc_now() - pd.to_datetime(spd["updated_at"]).max()).total_seconds()
    status(f"Dernière mise à jour il y a {data.age_text(age)}", "live" if age < 30 else "stale")

    win = data.per_window(spd, ds)
    recent = win.tail(5)
    kpi_row(f"kpi_speed_{ds.name}", [
        {"label": f"{ds.label('events')} (5 dernières fenêtres)", "value": recent["events"].sum(), "accent": SPEED},
        {"label": f"{ds.label('revenue')} ({ds.currency})", "value": recent["revenue"].sum(), "accent": SPEED, "decimals": 0},
        {"label": "Fenêtre en cours", "value": win["events"].iloc[-1], "accent": SPEED, "hint": "provisoire"},
        {"label": "Fenêtres suivies", "value": len(win), "accent": SPEED},
    ])
    _derived_kpis(win, ds, SPEED)
    section(f"{ds.label('events')} par minute")
    charts.show(charts.area(win.tail(60), "events", SPEED, ds.label("events"), provisional_last=True))
    section(f"{ds.dimension_label} les plus actives (5 dernières fenêtres)")
    last = spd[pd.to_datetime(spd["window_start"]).isin(recent["window_start"])]
    charts.show(charts.bars(_top(last, ds, "events"), ds.dimension, "events", SPEED, horizontal=True))
    _derived_charts(win, ds, SPEED)


# --------------------------------------------------------------------------- #
# Onglet 3 : batch layer
# --------------------------------------------------------------------------- #
def batch(ds: Dataset) -> None:
    d = data.load(ds.name, str(data.settings().data_dir))
    b, wm = d["batch"], d["watermark"]
    note("Vue recalculée en entier depuis le master dataset (Avro) par Spark, sous la direction d'Airflow. "
         "Elle ne contient que des minutes complètes, jusqu'au cutoff.")
    if b.empty or wm is None:
        empty_state("Aucun recalcul batch publié pour le moment.",
                    "Le DAG Airflow <code>lambda_batch_layer</code> s'exécute toutes les 10 minutes, "
                    "dès que le master dataset contient des événements.")
        return

    age = (data.utc_now() - wm["run_at"]).total_seconds()
    status(f"Dernier recalcul il y a {data.age_text(age)}", "live" if age < 1200 else "stale")
    kpi_row(f"kpi_batch_{ds.name}", [
        {"label": "Événements dans le master dataset", "value": wm["raw_events"], "accent": BATCH},
        {"label": "Fenêtres calculées", "value": wm["minute_rows"], "accent": BATCH, "hint": "minute x dimension"},
        {"label": "Cutoff (UTC)", "text": wm["cutoff"].strftime("%H:%M:%S"), "accent": BATCH, "hint": "frontière de fusion"},
        {"label": f"{ds.label('revenue')} ({ds.currency})", "value": b["revenue"].sum(), "accent": BATCH},
    ])
    win = data.per_window(b, ds)
    _derived_kpis(win, ds, BATCH)
    section(f"{ds.label('events')} par minute (batch)")
    charts.show(charts.area(win.tail(120), "events", BATCH, ds.label("events")))

    h = d["hourly"]
    if not h.empty:
        section(f"{ds.label('revenue')} par heure (vue analytique)")
        hourly = h.groupby("hour_start", as_index=False)["revenue"].sum().sort_values("hour_start")
        hourly["hour_start"] = hourly["hour_start"].astype(str)
        charts.show(charts.bars(hourly.tail(48), "hour_start", "revenue", BATCH))
    _derived_charts(win, ds, BATCH)


# --------------------------------------------------------------------------- #
# Onglet 4 : serving layer et comparaison
# --------------------------------------------------------------------------- #
def serving(ds: Dataset) -> None:
    d = data.load(ds.name, str(data.settings().data_dir))
    m, wm, merged_df, cmp_ = d["metrics"], d["watermark"], d["merged"], d["comparison"]
    note("Vue fusionnée : le batch (vert) fait foi jusqu'au cutoff, la speed layer (bleu) couvre les minutes suivantes. "
         "En dessous, on compare ce que la speed layer avait calculé avec la valeur exacte du batch.")
    if merged_df.empty:
        empty_state("Rien à fusionner pour le moment.", "Il faut au moins une des deux vues (speed ou batch).")
        return

    section(f"{ds.label('events')} par minute, vue fusionnée")
    charts.show(charts.merged(merged_df, wm["cutoff"] if wm else None, "events"))
    merged_win = data.per_window(merged_df, ds)
    _derived_kpis(merged_win, ds, INK)
    _derived_charts(merged_win, ds, INK)

    if cmp_.empty:
        empty_state("Comparaison indisponible.", "Elle apparaît dès que le batch a publié une première vue.")
        return
    section("Cohérence entre speed layer et batch")
    kpi_row(f"kpi_serving_{ds.name}", [
        {"label": "Fenêtres comparées", "value": m["windows_compared"], "accent": INK},
        {"label": "Fenêtres avec écart", "value": m["windows_with_diff"], "accent": INK},
        {"label": "Événements absents du speed", "value": m["events_missing"], "accent": INK},
        {"label": "Écart relatif", "value": m["missing_pct"], "accent": INK, "decimals": 2, "suffix": "%"},
    ])
    per = cmp_.groupby("window_start", as_index=False)[["events_batch", "events_speed", "events_diff"]].sum()
    charts.show(charts.diff_bars(per.sort_values("window_start").tail(120)))
    note("Chaque barre est le nombre d'événements que le batch a comptés et que la speed layer a manqués dans la minute. "
         "L'écart vient des événements tardifs : le watermark de la speed layer les ignore, alors que le master dataset "
         "les a conservés. Plus le watermark est large, plus l'écart diminue, mais plus la latence augmente.")

    hist = d["history"]
    if len(hist) >= 2:
        section("Évolution de l'écart à chaque recalcul batch")
        charts.show(charts.history(hist.tail(60)))

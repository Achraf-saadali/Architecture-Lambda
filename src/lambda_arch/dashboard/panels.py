"""Contenu de chaque page. Une page = une couche de l'architecture."""

from __future__ import annotations

from html import escape

import pandas as pd
import streamlit as st

from lambda_arch.dashboard import charts, data, diagram
from lambda_arch.dashboard.kpi import kpi_row
from lambda_arch.dashboard.theme import (BATCH, SERVING, SPEED, card, empty_state, note, section,
                                         status)
from lambda_arch.datasets import DATASETS, Dataset
from lambda_arch.serving_layer import metrics


def _top(df: pd.DataFrame, ds: Dataset, measure: str, n: int = 10) -> pd.DataFrame:
    top = df.groupby(ds.dimension, as_index=False)[measure].sum().nlargest(n, measure)
    top[ds.dimension] = top[ds.dimension].astype(str)
    return top


def _derived_kpis(win: pd.DataFrame, ds: Dataset, accent: str) -> None:
    """Affiche les ratios déclarés dans le registre, sans recoder leurs formules."""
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
    """Affiche les ratios dérivés et les indicateurs de tendance communs."""
    if win.empty:
        return
    section("Indicateurs dérivés", "Ratios calculés à partir des mesures additives", color)
    cols = st.columns(2)
    for index, metric in enumerate(ds.derived_metrics):
        with cols[index % 2], card(metric.label, "60 dernières fenêtres"):
            charts.show(charts.line(win.tail(60), metric.name, color, metric.label,
                                    suffix=" %" if metric.percent else ""))
    section("Tendance et variation de l'activité", "Moyenne mobile et variation d'une fenêtre à l'autre", color)
    trend, change = metrics.rolling(win.tail(120), "events"), metrics.change_rate(win.tail(120))
    c1, c2 = st.columns(2)
    with c1, card(ds.label("events"), "Valeur brute et moyenne mobile"):
        if not trend.empty:
            charts.show(charts.rolling(trend, "events", color, ds.label("events")))
    with c2, card("Variation de l'activité", "Par rapport à la fenêtre précédente"):
        if not change.empty:
            charts.show(charts.line(change, "change_rate", color,
                                    "Variation par rapport à la fenêtre précédente", suffix=" %"))


# --------------------------------------------------------------------------- #
# Page : À propos (architecture)
# --------------------------------------------------------------------------- #
_LAYERS = (
    (SPEED, "Speed layer", "Agrégats en quelques secondes",
     "Spark Structured Streaming lit le topic Kafka et agrège les événements par fenêtre d'une minute, "
     "avec un déclenchement toutes les 5 secondes. Les résultats sont provisoires : le watermark d'une minute "
     "écarte les événements trop tardifs.",
     ("Fenêtre : 1 min", "Watermark : 1 min", "Résultats provisoires")),
    (BATCH, "Batch layer", "Recalcul exact et complet",
     "Tous les événements sont archivés au format Avro (master dataset). Un DAG Airflow s'exécute toutes les "
     "10 minutes : il lance le recalcul Spark, valide les vues, puis les publie en Parquet, exposées par Hive.",
     ("Master dataset Avro", "DAG toutes les 10 min", "Résultats exacts")),
    (SERVING, "Serving layer", "Vue fusionnée et contrôle de cohérence",
     "Le batch fait foi jusqu'à la date de coupure (cutoff) ; la speed layer couvre les fenêtres suivantes. "
     "La vue fusionnée et la comparaison batch/speed sont disponibles dans Hive, Zeppelin et ce tableau de bord.",
     ("Fusion au cutoff", "Comparaison batch/speed", "Lecture Parquet")),
)

_COMPONENTS = (
    ("Apache Kafka", "Reçoit les événements et les met à disposition des deux couches.", "Avro binaire"),
    ("Spark Structured Streaming", "Agrège par minute et archive les événements bruts.", "Parquet · Avro"),
    ("Apache Hive", "Catalogue SQL du master dataset et des vues.", "Tables externes"),
    ("Apache Airflow", "Orchestre le recalcul batch, sa validation et la mesure de cohérence.", "DAG toutes les 10 min"),
    ("Apache Zeppelin", "Requêtes SQL et visualisations sur les tables et vues Hive.", "Notebook"),
    ("Streamlit", "Tableau de bord : lecture directe des fichiers Parquet, sans Spark ni Hive.", "Parquet"),
)

_DESIGN = (
    ("Une seule logique d'agrégation",
     "La fonction windowed_aggregate est appelée par la speed layer sur un flux et par la batch layer sur des données "
     "statiques ; dimensions et mesures sont déclarées une fois dans datasets.py. Un écart entre les couches provient "
     "donc des données, pas du code."),
    ("Structured Streaming",
     "L'API DStream est dépréciée. Structured Streaming offre la même API DataFrame que le traitement batch."),
    ("Événements tardifs",
     "Par défaut, 3 % des événements sont retardés de 90 à 180 s. Le watermark de la speed layer les ignore, "
     "le master dataset les conserve : l'écart est mesuré dans la page Serving layer."),
    ("Journal de mises à jour",
     "À chaque micro-lot, la speed layer ajoute les fenêtres modifiées à un journal Parquet. La version la plus récente "
     "de chaque clé est retenue à la lecture, sans verrou ni lecture incohérente."),
    ("Reprise après arrêt",
     "Le producteur enregistre sa position par jeu de données et le volume Kafka est persistant. Un redémarrage "
     "reprend au rang suivant ; les identifiants d'événement sont stables, ce qui évite les doublons."),
    ("Indicateurs dérivés",
     "Les ratios (tarif moyen, taux d'annulation, etc.) sont calculés une seule fois à partir des mesures additives, "
     "puis réutilisés par les trois couches."),
)

_SOURCES = {
    "taxi": "Courses de taxi de New York, janvier 2024.",
    "retail": "Lignes de facture d'un détaillant en ligne.",
}


def _dataset_cards() -> str:
    cards = []
    for ds in DATASETS.values():
        measures = "".join(f'<span class="c-fmt">{escape(ds.label(m))}</span>' for m in ds.measure_names)
        ratios = "".join(f'<span class="c-fmt">{escape(m.label)}</span>' for m in ds.derived_metrics)
        cards.append(
            f'<div class="comp"><div class="c-name">{escape(ds.title)}</div>'
            f'<div class="c-role">{escape(_SOURCES.get(ds.name, ""))} Topic Kafka : <code>{escape(ds.topic)}</code>. '
            f'Ventilation par {escape(ds.dimension_label.lower())}.</div>'
            f'<div class="tag-label">Mesures</div><div class="tags">{measures}</div>'
            f'<div class="tag-label">Indicateurs dérivés</div><div class="tags">{ratios}</div></div>')
    return "".join(cards)


def about() -> None:
    note("Les événements sont publiés une seule fois dans Kafka, puis traités par deux chemins en parallèle : "
         "la speed layer produit des agrégats en quelques secondes, la batch layer recalcule des résultats exacts "
         "depuis l'historique complet. La serving layer fusionne les deux vues.", SERVING)
    diagram.render()
    layers = "".join(
        f'<div class="layer" style="--accent:{c}"><div class="badge"><i></i>{name}</div><h3>{tag}</h3><p>{txt}</p>'
        f'<div class="meta">{"".join(f"<span>{m}</span>" for m in meta)}</div></div>'
        for c, name, tag, txt, meta in _LAYERS)
    st.markdown(f'<div class="layer-grid">{layers}</div>', unsafe_allow_html=True)

    section("Composants", "De la source à l'écran")
    comps = "".join(f'<div class="comp"><div class="c-name">{n}</div><div class="c-role">{r}</div>'
                    f'<span class="c-fmt">{f}</span></div>' for n, r, f in _COMPONENTS)
    st.markdown(f'<div class="comp-grid">{comps}</div>', unsafe_allow_html=True)

    section("Choix de conception")
    design = "".join(f'<div class="comp"><div class="c-name">{n}</div><div class="c-role">{t}</div></div>'
                     for n, t in _DESIGN)
    st.markdown(f'<div class="comp-grid">{design}</div>', unsafe_allow_html=True)

    section("Jeux de données", "Fichiers réels téléchargés avec make download-data")
    st.markdown(f'<div class="comp-grid two">{_dataset_cards()}</div>', unsafe_allow_html=True)


# --------------------------------------------------------------------------- #
# Page : speed layer
# --------------------------------------------------------------------------- #
def speed(ds: Dataset) -> None:
    d = data.load(ds.name, str(data.settings().data_dir))
    spd = d["speed"]
    note("Vue calculée par Spark Structured Streaming à partir de Kafka. Elle se met à jour à chaque micro-lot ; "
         "la dernière fenêtre, repérée par un cercle creux, est encore en cours de remplissage.", SPEED)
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
    section("Activité", f"Volume par minute et classement par {ds.dimension_label.lower()}", SPEED)
    last = spd[pd.to_datetime(spd["window_start"]).isin(recent["window_start"])]
    c1, c2 = st.columns([3, 2])
    with c1, card(f"{ds.label('events')} par minute", "60 dernières fenêtres"):
        charts.show(charts.area(win.tail(60), "events", SPEED, ds.label("events"), provisional_last=True))
    with c2, card(f"{ds.dimension_label} : classement", "Sur les 5 dernières fenêtres"):
        charts.show(charts.bars(_top(last, ds, "events"), ds.dimension, "events", SPEED, horizontal=True))
    _derived_charts(win, ds, SPEED)


# --------------------------------------------------------------------------- #
# Page : batch layer
# --------------------------------------------------------------------------- #
def batch(ds: Dataset) -> None:
    d = data.load(ds.name, str(data.settings().data_dir))
    b, wm = d["batch"], d["watermark"]
    note("Vue recalculée en entier depuis le master dataset (Avro) par Spark, sous la direction d'Airflow. "
         "Elle ne contient que des minutes complètes, jusqu'au cutoff.", BATCH)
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
    section("Activité recalculée", "Résultats exacts issus du master dataset", BATCH)
    h = d["hourly"]
    if not h.empty:
        c1, c2 = st.columns([3, 2])
    else:
        c1, c2 = st.container(), None
    with c1, card(f"{ds.label('events')} par minute", "120 dernières fenêtres, vue batch"):
        charts.show(charts.area(win.tail(120), "events", BATCH, ds.label("events")))
    if c2 is not None:
        with c2, card(f"{ds.label('revenue')} par heure", "Vue analytique, 48 dernières heures"):
            hourly = h.groupby("hour_start", as_index=False)["revenue"].sum().sort_values("hour_start")
            hourly["hour_start"] = hourly["hour_start"].astype(str)
            charts.show(charts.bars(hourly.tail(48), "hour_start", "revenue", BATCH))
    _derived_charts(win, ds, BATCH)


# --------------------------------------------------------------------------- #
# Page : serving layer et comparaison
# --------------------------------------------------------------------------- #
def serving(ds: Dataset) -> None:
    d = data.load(ds.name, str(data.settings().data_dir))
    m, wm, merged_df, cmp_ = d["metrics"], d["watermark"], d["merged"], d["comparison"]
    note("Vue fusionnée : le batch (vert) fait foi jusqu'au cutoff, la speed layer (bleu) couvre les minutes suivantes. "
         "En dessous, on compare ce que la speed layer avait calculé avec la valeur exacte du batch.", SERVING)
    if merged_df.empty:
        empty_state("Rien à fusionner pour le moment.", "Il faut au moins une des deux vues (speed ou batch).")
        return

    section("Vue fusionnée", "Batch jusqu'au cutoff, speed au-delà", SERVING)
    with card(f"{ds.label('events')} par minute", "Batch jusqu'au cutoff, speed ensuite", key="merged"):
        charts.show(charts.merged(merged_df, wm["cutoff"] if wm else None, "events"))
    merged_win = data.per_window(merged_df, ds)
    _derived_kpis(merged_win, ds, SERVING)
    _derived_charts(merged_win, ds, SERVING)

    if cmp_.empty:
        empty_state("Comparaison indisponible.", "Elle apparaît dès que le batch a publié une première vue.")
        return
    section("Cohérence entre speed layer et batch", "Écart entre les événements comptés par chaque couche", SERVING)
    kpi_row(f"kpi_serving_{ds.name}", [
        {"label": "Fenêtres comparées", "value": m["windows_compared"], "accent": SERVING},
        {"label": "Fenêtres avec écart", "value": m["windows_with_diff"], "accent": SERVING},
        {"label": "Événements absents du speed", "value": m["events_missing"], "accent": SERVING},
        {"label": "Écart relatif", "value": m["missing_pct"], "accent": SERVING, "decimals": 2, "suffix": "%"},
    ])
    per = cmp_.groupby("window_start", as_index=False)[["events_batch", "events_speed", "events_diff"]].sum()
    hist = d["history"]
    has_hist = len(hist) >= 2
    c1, c2 = st.columns([3, 2]) if has_hist else (st.container(), None)
    with c1, card("Écart par minute", "Événements comptés par le batch et absents de la speed layer"):
        charts.show(charts.diff_bars(per.sort_values("window_start").tail(120)))
    if c2 is not None:
        with c2, card("Évolution à chaque recalcul", "Part d'événements absents de la speed layer"):
            charts.show(charts.history(hist.tail(60)))
    note("Chaque barre indique le nombre d'événements comptés par le batch et absents de la speed layer sur la minute. "
         "L'écart provient des événements tardifs : le watermark de la speed layer les ignore, le master dataset les conserve. "
         "Un watermark plus large réduit l'écart, au prix d'une latence plus élevée.", SERVING)

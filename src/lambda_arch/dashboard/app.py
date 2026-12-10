"""Lambda Observatory : tableau de bord Streamlit de l'architecture Lambda.

    streamlit run src/lambda_arch/dashboard/app.py

Il ne dépend ni de Spark, ni de Kafka, ni de Hive : il lit directement les
fichiers Parquet produits par les couches (voir serving_layer/reader.py).
"""

from __future__ import annotations

import streamlit as st

from lambda_arch.dashboard import data, panels, theme
from lambda_arch.datasets import DATASETS

st.set_page_config(page_title="Lambda Observatory", page_icon="λ", layout="wide", initial_sidebar_state="expanded")
theme.inject()

# nom dans le menu -> (surtitre, titre (<em> = mot en couleur), sous-titre, couleur d'accent, utilise un jeu de données ?)
PAGES = {
    "À propos": ("À propos", "Architecture <em>Lambda</em>",
                 "Ingestion Kafka, traitement streaming et batch avec Spark, publication Hive et visualisation : "
                 "un flux unique, deux chemins de calcul, une vue fusionnée.", theme.SERVING, False),
    "Speed layer": ("Speed layer", "Speed layer, <em>temps réel</em>",
                    "Agrégats par minute calculés par Spark Structured Streaming à partir de Kafka. "
                    "Résultats provisoires, mis à jour à chaque micro-lot.", theme.SPEED, True),
    "Batch layer": ("Batch layer", "Batch layer, <em>résultats exacts</em>",
                    "Recalcul complet depuis le master dataset, orchestré par Airflow. "
                    "Les fenêtres publiées sont complètes, jusqu'au cutoff.", theme.BATCH, True),
    "Serving layer": ("Serving layer", "Serving layer, <em>vue fusionnée</em>",
                      "Fusion des vues batch et speed au cutoff, et mesure de l'écart entre les deux couches.",
                      theme.SERVING, True),
}

# --- Barre latérale ----------------------------------------------------------
by_title = {d.title: d for d in DATASETS.values()}
with st.sidebar:
    theme.brand()
    theme.sidebar_label("Navigation")
    page = st.radio("Page", list(PAGES), label_visibility="collapsed")
    uses_dataset = PAGES[page][4]

    theme.sidebar_label("Jeu de données")
    choice = st.selectbox("Jeu de données", list(by_title), label_visibility="collapsed", disabled=not uses_dataset)
    dataset = by_title[choice]
    theme.side_meta(f"Topic Kafka · <b>{dataset.topic}</b><br>Ventilation · <b>{dataset.dimension_label}</b>"
                    if uses_dataset else "Non utilisé sur cette page.")

    theme.sidebar_label("Actualisation")
    live = st.toggle("Mise à jour automatique", value=True)
    every = st.select_slider("Intervalle", options=[2, 5, 10, 30], value=5, format_func=lambda s: f"{s} s",
                             disabled=not live)
    if not live:
        st.button("Actualiser maintenant", use_container_width=True)

    theme.sidebar_label("Légende")
    theme.legend()
    st.divider()
    st.caption(f"Données : `{data.settings().data_dir}`")

# --- En-tête de page ---------------------------------------------------------
eyebrow, title, sub, accent, _ = PAGES[page]
chips = []
if uses_dataset:
    chips.append((dataset.title, accent))
    chips.append((f"Actualisation toutes les {every} s" if live else "Actualisation en pause",
                  theme.BATCH if live else theme.WARN))
theme.hero(eyebrow, title, sub, accent, chips)

# --- Contenu -----------------------------------------------------------------
# Chaque panneau est un "fragment" : il se réactualise seul, sans relancer la page.
run_every = f"{every}s" if live else None
if page == "À propos":
    panels.about()
elif page == "Speed layer":
    st.fragment(run_every=run_every)(panels.speed)(dataset)
elif page == "Batch layer":
    st.fragment(run_every=run_every)(panels.batch)(dataset)
else:
    st.fragment(run_every=run_every)(panels.serving)(dataset)

"""Tableau de bord Streamlit de l'architecture Lambda.

    streamlit run src/lambda_arch/dashboard/app.py

Il ne dépend ni de Spark, ni de Kafka, ni de Hive : il lit directement les
fichiers Parquet produits par les couches (voir serving_layer/reader.py).
"""

from __future__ import annotations

import streamlit as st

from lambda_arch.dashboard import data, panels, theme
from lambda_arch.datasets import DATASETS

st.set_page_config(page_title="Architecture Lambda", layout="wide", initial_sidebar_state="collapsed")
theme.inject()

st.markdown('<h1 class="page-title">Architecture Lambda</h1>'
            '<p class="page-sub">Un même flux d\'événements, deux chemins de traitement, une vue unifiée.</p>',
            unsafe_allow_html=True)

# --- Réglages ---------------------------------------------------------------
with st.sidebar:
    st.markdown("**Actualisation**")
    live = st.toggle("Automatique", value=True)
    every = st.select_slider("Intervalle", options=[2, 5, 10, 30], value=5, format_func=lambda s: f"{s} s",
                             disabled=not live)
    st.caption(f"Données : {data.settings().data_dir}")

by_title = {d.title: d for d in DATASETS.values()}
choice = st.radio("Jeu de données", list(by_title), horizontal=True, label_visibility="collapsed")
dataset = by_title[choice]

# --- Onglets ----------------------------------------------------------------
# Chaque panneau est un "fragment" : il se réactualise seul, sans relancer la page.
run_every = f"{every}s" if live else None
tab_arch, tab_speed, tab_batch, tab_serving = st.tabs(["Architecture", "Speed layer", "Batch layer", "Serving layer"])

with tab_arch:
    panels.architecture()
with tab_speed:
    st.fragment(run_every=run_every)(panels.speed)(dataset)
with tab_batch:
    st.fragment(run_every=run_every)(panels.batch)(dataset)
with tab_serving:
    st.fragment(run_every=run_every)(panels.serving)(dataset)

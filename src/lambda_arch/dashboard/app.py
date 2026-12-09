"""Tableau de bord Streamlit de l'architecture Lambda.

    streamlit run src/lambda_arch/dashboard/app.py

Il ne dépend ni de Spark, ni de Kafka, ni de Hive : il lit directement les
fichiers Parquet produits par les couches (voir serving_layer/reader.py).
"""

from __future__ import annotations

import streamlit as st

from lambda_arch.dashboard import data, panels, theme
from lambda_arch.datasets import DATASETS

st.set_page_config(page_title="Architecture Lambda", page_icon="λ", layout="wide", initial_sidebar_state="expanded")
theme.inject()

st.markdown('<h1 class="page-title">Architecture Lambda</h1>'
            '<p class="page-sub">Des données réelles, deux chemins de traitement et une vue unifiée pour décider plus vite.</p>',
            unsafe_allow_html=True)

# --- Réglages ---------------------------------------------------------------
with st.sidebar:
    st.markdown("### Navigation")
    page = st.radio("Composant", ["Architecture", "Speed layer", "Batch layer", "Serving layer", "À propos"],
                    label_visibility="collapsed")
    st.divider()
    st.markdown("**Jeu de données**")
    by_title = {d.title: d for d in DATASETS.values()}
    choice = st.radio("Données", list(by_title), label_visibility="collapsed")
    dataset = by_title[choice]
    st.divider()
    st.markdown("**Actualisation**")
    live = st.toggle("Automatique", value=True)
    every = st.select_slider("Intervalle", options=[2, 5, 10, 30], value=5, format_func=lambda s: f"{s} s",
                             disabled=not live)
    st.caption(f"Données : {data.settings().data_dir}")

# --- Contenu -----------------------------------------------------------------
# Chaque panneau est un "fragment" : il se réactualise seul, sans relancer la page.
run_every = f"{every}s" if live else None
if page == "Architecture":
    panels.architecture()
elif page == "Speed layer":
    st.fragment(run_every=run_every)(panels.speed)(dataset)
elif page == "Batch layer":
    st.fragment(run_every=run_every)(panels.batch)(dataset)
elif page == "Serving layer":
    st.fragment(run_every=run_every)(panels.serving)(dataset)
else:
    st.subheader("À propos")
    st.write("Ce tableau de bord présente une architecture Lambda construite avec Kafka, "
             "Spark Structured Streaming, Hive, Airflow, Zeppelin et Streamlit.")
    st.write("Les événements proviennent des jeux de données réels téléchargés dans le projet. "
             "La speed layer donne une vue récente ; la batch layer recalcule les résultats "
             "depuis le master dataset ; la serving layer les fusionne.")
    st.caption("Les données et les curseurs sont conservés dans le volume Docker lambda-data "
               "afin que les exécutions suivantes reprennent l'état précédent.")

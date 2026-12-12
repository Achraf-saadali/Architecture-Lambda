"""Lambda Observatory : tableau de bord Streamlit français."""
from __future__ import annotations
import streamlit as st
from lambda_arch.dashboard import data, panels, theme
from lambda_arch.datasets import RETAIL

REFRESH_SECONDS = 3
st.set_page_config(page_title="Lambda Observatory", page_icon="λ", layout="wide", initial_sidebar_state="expanded")
theme.inject()
PAGES = {"Architecture": ("Architecture <em>Lambda</em>", theme.SERVING), "Speed layer": ("Speed layer, <em>temps réel</em>", theme.SPEED), "Batch layer": ("Batch layer, <em>résultats exacts</em>", theme.BATCH), "Serving layer": ("Serving layer, <em>vue fusionnée</em>", theme.SERVING), "À propos": ("À propos de l'architecture", theme.SERVING)}
with st.sidebar:
    theme.brand(); theme.sidebar_label("Navigation")
    page = st.radio("Page", list(PAGES), label_visibility="collapsed")
    theme.sidebar_label("Jeu de données")
    theme.side_meta(f"Online Retail · topic Kafka · <b>{RETAIL.topic}</b><br>Ventilation · <b>{RETAIL.dimension_label}</b>")
    theme.sidebar_label("Légende"); theme.legend(); st.divider(); st.caption(f"Données : `{data.settings().data_dir}`")
title, accent = PAGES[page]
theme.title(title, accent)
if page in {"Architecture", "À propos"}:
    panels.about()
elif page == "Speed layer":
    st.fragment(run_every=f"{REFRESH_SECONDS}s")(panels.speed)(RETAIL)
elif page == "Batch layer":
    st.fragment(run_every=f"{REFRESH_SECONDS}s")(panels.batch)(RETAIL)
else:
    st.fragment(run_every=f"{REFRESH_SECONDS}s")(panels.serving)(RETAIL)

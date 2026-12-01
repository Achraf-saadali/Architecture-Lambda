"""Identité visuelle du tableau de bord.

Un seul principe : le bleu désigne toujours la speed layer, le vert toujours la
batch layer, le noir le serving layer. La couleur porte donc du sens, elle ne
décore pas. Le reste de l'interface reste neutre.
"""

from __future__ import annotations

import streamlit as st

INK = "#161A22"
MUTED = "#667085"
LINE = "#E3E6EB"
SURFACE = "#F5F6F8"
SPEED = "#2F5BEA"
BATCH = "#0E7C66"
WARN = "#B54708"
FONT = "'IBM Plex Sans', 'Segoe UI', system-ui, sans-serif"

_CSS = f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@400;500;600&display=swap');

html, body, [class*="css"], .stApp {{ font-family: {FONT}; color: {INK}; }}
#MainMenu, footer, header [data-testid="stToolbar"] {{ visibility: hidden; }}
.block-container {{ padding-top: 2.2rem; max-width: 1240px; }}

h1.page-title {{ font-size: 1.7rem; font-weight: 600; letter-spacing: -0.01em; margin: 0 0 .15rem 0; }}
p.page-sub {{ color: {MUTED}; margin: 0 0 1.4rem 0; font-size: .98rem; max-width: 62ch; }}

/* Onglets : simple soulignement, sans fond. */
.stTabs [data-baseweb="tab-list"] {{ gap: 1.6rem; border-bottom: 1px solid {LINE}; }}
.stTabs [data-baseweb="tab"] {{ padding: .5rem 0; height: auto; font-weight: 500; color: {MUTED}; }}
.stTabs [aria-selected="true"] {{ color: {INK}; }}

p.note {{ color: {MUTED}; font-size: .92rem; line-height: 1.55; max-width: 74ch; margin: .2rem 0 1.1rem 0; }}
.section-title {{ font-weight: 600; font-size: 1.02rem; margin: 1.4rem 0 .2rem 0; }}

/* Indicateur d'état : l'unique animation permanente de la page, avec le schéma. */
.status {{ display: inline-flex; align-items: center; gap: .55rem; color: {MUTED}; font-size: .9rem; margin: .4rem 0 .8rem 0; }}
.dot {{ width: 8px; height: 8px; border-radius: 50%; background: {MUTED}; }}
.dot.live {{ background: {BATCH}; animation: pulse 1.8s ease-out infinite; }}
.dot.stale {{ background: {WARN}; }}
@keyframes pulse {{
  0%   {{ box-shadow: 0 0 0 0 rgba(14,124,102,.45); }}
  100% {{ box-shadow: 0 0 0 9px rgba(14,124,102,0); }}
}}
.empty {{ border: 1px dashed {LINE}; border-radius: 6px; padding: 1.4rem 1.6rem; color: {MUTED}; background: {SURFACE}; }}
.empty b {{ color: {INK}; }}
@media (prefers-reduced-motion: reduce) {{ .dot.live {{ animation: none; }} }}
</style>
"""


def inject() -> None:
    st.markdown(_CSS, unsafe_allow_html=True)


def status(text: str, state: str = "live") -> None:
    st.markdown(f'<div class="status"><span class="dot {state}"></span>{text}</div>', unsafe_allow_html=True)


def note(text: str) -> None:
    st.markdown(f'<p class="note">{text}</p>', unsafe_allow_html=True)


def section(text: str) -> None:
    st.markdown(f'<div class="section-title">{text}</div>', unsafe_allow_html=True)


def empty_state(title: str, hint: str) -> None:
    st.markdown(f'<div class="empty"><b>{title}</b><br>{hint}</div>', unsafe_allow_html=True)

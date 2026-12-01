"""Intégration d'un fragment HTML autonome (schéma animé, indicateurs).

Streamlit remplace `components.html` par `st.iframe` (et annonce la suppression
de l'ancienne API) : on utilise la nouvelle si elle existe, l'ancienne sinon,
ce qui garde le projet compatible avec Streamlit >= 1.40.

Le HTML passé ici est toujours produit par ce projet, jamais saisi par un utilisateur.
"""

from __future__ import annotations

import streamlit as st


def html(content: str, height: int) -> None:
    if hasattr(st, "iframe"):
        st.iframe(content, height=height)
    else:  # Streamlit plus ancien
        import streamlit.components.v1 as components

        components.html(content, height=height)

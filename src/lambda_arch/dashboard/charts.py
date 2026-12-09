"""Graphiques Plotly : mêmes codes visuels partout, aucun ornement."""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from lambda_arch.dashboard.theme import BATCH, FONT, INK, LINE, MUTED, SPEED


def _rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    r, g, b = (int(h[i:i + 2], 16) for i in (0, 2, 4))
    return f"rgba({r},{g},{b},{alpha})"


def _style(fig: go.Figure, height: int = 290) -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=0, r=0, t=8, b=0),
        paper_bgcolor="white", plot_bgcolor="white",
        font=dict(family=FONT, size=12, color=INK), hovermode="x unified",
        legend=dict(orientation="h", y=1.12, x=0, bgcolor="rgba(0,0,0,0)"),
        # Les mises à jour du tableau de bord se fondent au lieu de sauter.
        transition=dict(duration=500, easing="cubic-in-out"),
    )
    fig.update_xaxes(showgrid=False, linecolor=LINE, tickfont=dict(color=MUTED))
    fig.update_yaxes(gridcolor="#EEF0F3", zeroline=False, tickfont=dict(color=MUTED))
    return fig


def show(fig: go.Figure) -> None:
    cfg = {"displayModeBar": False}
    try:
        st.plotly_chart(fig, width="stretch", config=cfg)
    except TypeError:  # versions de Streamlit antérieures au paramètre `width`
        st.plotly_chart(fig, use_container_width=True, config=cfg)


def area(df: pd.DataFrame, y: str, color: str, name: str, provisional_last: bool = False) -> go.Figure:
    fig = go.Figure(go.Scatter(
        x=df["window_start"], y=df[y], name=name, mode="lines",
        line=dict(color=color, width=2, shape="spline", smoothing=0.4),
        fill="tozeroy", fillcolor=_rgba(color, 0.08),
    ))
    if provisional_last and len(df):
        # La dernière fenêtre est encore en cours de remplissage : marqueur creux.
        fig.add_trace(go.Scatter(
            x=df["window_start"].iloc[-1:], y=df[y].iloc[-1:], mode="markers", name="fenêtre en cours",
            marker=dict(size=9, color="white", line=dict(color=color, width=2)),
        ))
    return _style(fig)


def bars(df: pd.DataFrame, x: str, y: str, color: str, horizontal: bool = False) -> go.Figure:
    fig = go.Figure(go.Bar(
        x=df[y] if horizontal else df[x], y=df[x] if horizontal else df[y],
        orientation="h" if horizontal else "v", marker=dict(color=color), hovertemplate="%{x}<extra></extra>"
        if not horizontal else "%{x:,.0f}<extra></extra>",
    ))
    fig.update_layout(bargap=0.35)
    if horizontal:
        fig.update_yaxes(type="category", autorange="reversed")
    return _style(fig, height=290)


def merged(merged_df: pd.DataFrame, cutoff: pd.Timestamp | None, y: str) -> go.Figure:
    """Vue fusionnée : vert tant que le batch fait foi, bleu après le cutoff."""
    per = merged_df.groupby(["window_start", "source"], as_index=False)[y].sum()
    fig = go.Figure()
    for source, color, label in (("batch", BATCH, "batch (exact)"), ("speed", SPEED, "speed (provisoire)")):
        part = per[per["source"] == source].sort_values("window_start")
        if part.empty:
            continue
        fig.add_trace(go.Scatter(x=part["window_start"], y=part[y], name=label, mode="lines",
                                 line=dict(color=color, width=2), fill="tozeroy", fillcolor=_rgba(color, 0.08)))
    if cutoff is not None:
        fig.add_shape(type="line", x0=cutoff, x1=cutoff, y0=0, y1=1, yref="paper",
                      line=dict(color=INK, width=1, dash="dot"))
        fig.add_annotation(x=cutoff, y=1, yref="paper", text="cutoff", showarrow=False, yanchor="bottom",
                           font=dict(color=MUTED, size=11))
    return _style(fig, height=300)


def diff_bars(per_window: pd.DataFrame) -> go.Figure:
    fig = go.Figure(go.Bar(x=per_window["window_start"], y=per_window["events_diff"],
                           marker=dict(color=INK), name="écart (batch - speed)"))
    fig.update_layout(bargap=0.2)
    return _style(fig, height=240)


def history(df: pd.DataFrame) -> go.Figure:
    fig = go.Figure(go.Scatter(x=df["run_at"], y=df["missing_pct"], mode="lines+markers",
                               line=dict(color=INK, width=2), marker=dict(size=6), name="événements absents du speed (%)"))
    fig.update_yaxes(ticksuffix=" %")
    return _style(fig, height=240)


def line(df: pd.DataFrame, y: str, color: str, name: str, suffix: str = "") -> go.Figure:
    fig = go.Figure(go.Scatter(
        x=df["window_start"], y=df[y], mode="lines+markers", name=name,
        line=dict(color=color, width=2), marker=dict(size=5),
        hovertemplate=f"%{{y:,.2f}}{suffix}<extra></extra>",
    ))
    if suffix:
        fig.update_yaxes(ticksuffix=suffix)
    return _style(fig, height=260)


def rolling(df: pd.DataFrame, value: str, color: str, name: str) -> go.Figure:
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df["window_start"], y=df[value], mode="lines",
                             name=name, line=dict(color=_rgba(color, 0.35), width=1)))
    fig.add_trace(go.Scatter(x=df["window_start"], y=df["rolling"], mode="lines",
                             name="moyenne mobile (5 fenêtres)", line=dict(color=color, width=2.5)))
    return _style(fig, height=260)

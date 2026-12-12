"""Graphiques Plotly : fond transparent, mêmes codes couleur dans toute l'application."""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from lambda_arch.dashboard.theme import BATCH, DISPLAY, FONT, GRID, INK, LINE, MUTED, SERVING, SPEED, rgba


def _style(fig: go.Figure, height: int = 290) -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=4, r=4, t=14, b=4),
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family=FONT, size=12, color=INK), hovermode="x unified",
        hoverlabel=dict(bgcolor="#0A1120", bordercolor="#2c3b61", font=dict(family=FONT, size=12, color=INK)),
        legend=dict(orientation="h", y=1.14, x=0, bgcolor="rgba(0,0,0,0)", font=dict(color=MUTED, size=11.5)),
        # Les mises à jour du tableau de bord se fondent au lieu de sauter.
        transition=dict(duration=500, easing="cubic-in-out"),
    )
    fig.update_xaxes(showgrid=False, linecolor=LINE, tickfont=dict(color=MUTED, size=11), zeroline=False)
    fig.update_yaxes(gridcolor=GRID, zeroline=False, tickfont=dict(color=MUTED, size=11), griddash="dot")
    return fig


def show(fig: go.Figure, title: str | None = None) -> None:
    """Affiche le graphique ; `title` est intégré au graphique, au-dessus de la légende."""
    if title:
        fig.update_layout(
            title=dict(text=title, x=0, xanchor="left", y=0.97, yanchor="top", font=dict(family=DISPLAY, size=15, color=INK)),
            margin=dict(l=4, r=4, t=70, b=4), legend=dict(y=1.03, yanchor="bottom"))
    cfg = {"displayModeBar": False}
    try:
        st.plotly_chart(fig, width="stretch", config=cfg)
    except TypeError:  # versions de Streamlit antérieures au paramètre `width`
        st.plotly_chart(fig, use_container_width=True, config=cfg)


def _fill(color: str) -> dict:
    """Dégradé vertical sous la courbe (Plotly >= 5.24), à plat sinon."""
    try:
        return dict(fill="tozeroy", fillgradient=dict(type="vertical", colorscale=[[0, rgba(color, 0.0)], [1, rgba(color, 0.34)]]),
                    fillcolor=rgba(color, 0.12))
    except Exception:  # pragma: no cover
        return dict(fill="tozeroy", fillcolor=rgba(color, 0.12))


def _glow(fig: go.Figure, x, y, color: str) -> None:
    """Trait large et translucide sous la courbe (halo)."""
    fig.add_trace(go.Scatter(x=x, y=y, mode="lines", hoverinfo="skip", showlegend=False,
                             line=dict(color=rgba(color, 0.16), width=9, shape="spline", smoothing=0.4)))


def _safe_scatter(**kw) -> go.Scatter:
    try:
        return go.Scatter(**kw)
    except ValueError:  # Plotly ancien : pas de dégradé
        kw.pop("fillgradient", None)
        return go.Scatter(**kw)


def area(df: pd.DataFrame, y: str, color: str, name: str, provisional_last: bool = False) -> go.Figure:
    fig = go.Figure()
    _glow(fig, df["window_start"], df[y], color)
    fig.add_trace(_safe_scatter(x=df["window_start"], y=df[y], name=name, mode="lines",
                                line=dict(color=color, width=2.4, shape="spline", smoothing=0.4),
                                hovertemplate="%{y:,.0f}<extra></extra>", **_fill(color)))
    if provisional_last and len(df):
        # La dernière fenêtre est encore en cours de remplissage : marqueur creux.
        fig.add_trace(go.Scatter(
            x=df["window_start"].iloc[-1:], y=df[y].iloc[-1:], mode="markers", name="fenêtre en cours",
            marker=dict(size=11, color="#060A13", line=dict(color=color, width=2.5)), hoverinfo="skip",
        ))
    return _style(fig)


def bars(df: pd.DataFrame, x: str, y: str, color: str, horizontal: bool = False) -> go.Figure:
    n = len(df)
    # Le premier de la liste est le plus intense : la lecture du classement est immédiate.
    shades = [rgba(color, max(0.38, 1 - 0.62 * i / max(n - 1, 1))) for i in range(n)] if horizontal else rgba(color, 0.9)
    bar = dict(x=df[y] if horizontal else df[x], y=df[x] if horizontal else df[y],
               orientation="h" if horizontal else "v", marker=dict(color=shades, line=dict(width=0)),
               hovertemplate="%{x:,.0f}<extra></extra>" if horizontal else "%{y:,.0f}<extra></extra>")
    if horizontal:
        bar.update(text=df[y], texttemplate="%{text:,.0f}", textposition="outside", cliponaxis=False,
                   textfont=dict(color=MUTED, size=11))
    fig = go.Figure(go.Bar(**bar))
    try:
        fig.update_traces(marker_cornerradius=6)
    except Exception:  # pragma: no cover
        pass
    fig.update_layout(bargap=0.32, hovermode="closest")
    if horizontal:
        fig.update_yaxes(type="category", autorange="reversed", showgrid=False)
        fig.update_xaxes(showgrid=False, showticklabels=False)
    return _style(fig, height=300)


def merged(merged_df: pd.DataFrame, cutoff: pd.Timestamp | None, y: str) -> go.Figure:
    """Vue fusionnée : vert tant que le batch fait foi, bleu après le cutoff."""
    per = merged_df.groupby(["window_start", "source"], as_index=False)[y].sum()
    fig = go.Figure()
    for source, color, label in (("batch", BATCH, "batch (exact)"), ("speed", SPEED, "speed (provisoire)")):
        part = per[per["source"] == source].sort_values("window_start")
        if part.empty:
            continue
        _glow(fig, part["window_start"], part[y], color)
        fig.add_trace(_safe_scatter(x=part["window_start"], y=part[y], name=label, mode="lines",
                                    line=dict(color=color, width=2.4, shape="spline", smoothing=0.3),
                                    hovertemplate="%{y:,.0f}<extra></extra>", **_fill(color)))
    if cutoff is not None:
        fig.add_vline(x=cutoff, line=dict(color=SERVING, width=1.5, dash="dot"))
        fig.add_annotation(x=cutoff, y=1, yref="paper", text="  cutoff  ", showarrow=False, yanchor="bottom",
                           font=dict(color="#0B1020", size=11, family=FONT), bgcolor=SERVING, borderpad=3)
    return _style(fig, height=320)


def diff_bars(per_window: pd.DataFrame) -> go.Figure:
    fig = go.Figure(go.Bar(x=per_window["window_start"], y=per_window["events_diff"], name="écart (batch - speed)",
                           marker=dict(color=rgba(SERVING, 0.9)), hovertemplate="%{y:,.0f}<extra></extra>"))
    try:
        fig.update_traces(marker_cornerradius=4)
    except Exception:  # pragma: no cover
        pass
    fig.update_layout(bargap=0.25)
    return _style(fig, height=250)


def history(df: pd.DataFrame) -> go.Figure:
    fig = go.Figure()
    _glow(fig, df["run_at"], df["missing_pct"], SERVING)
    fig.add_trace(go.Scatter(x=df["run_at"], y=df["missing_pct"], mode="lines+markers", name="événements absents du speed (%)",
                             line=dict(color=SERVING, width=2.4), marker=dict(size=7, color="#060A13", line=dict(color=SERVING, width=2)),
                             hovertemplate="%{y:,.2f} %<extra></extra>"))
    fig.update_yaxes(ticksuffix=" %")
    return _style(fig, height=250)


def line(df: pd.DataFrame, y: str, color: str, name: str, suffix: str = "") -> go.Figure:
    fig = go.Figure()
    _glow(fig, df["window_start"], df[y], color)
    fig.add_trace(go.Scatter(
        x=df["window_start"], y=df[y], mode="lines+markers", name=name,
        line=dict(color=color, width=2.2, shape="spline", smoothing=0.5),
        marker=dict(size=5, color=color),
        hovertemplate=f"%{{y:,.2f}}{suffix}<extra></extra>",
    ))
    if suffix:
        fig.update_yaxes(ticksuffix=suffix)
    fig.update_layout(showlegend=False)
    return _style(fig, height=250)


def rolling(df: pd.DataFrame, value: str, color: str, name: str) -> go.Figure:
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df["window_start"], y=df[value], mode="lines", name=name,
                             line=dict(color=rgba(color, 0.38), width=1.2), hovertemplate="%{y:,.0f}<extra></extra>"))
    _glow(fig, df["window_start"], df["rolling"], color)
    fig.add_trace(go.Scatter(x=df["window_start"], y=df["rolling"], mode="lines", name="moyenne mobile (5 fenêtres)",
                             line=dict(color=color, width=2.8, shape="spline", smoothing=0.5),
                             hovertemplate="%{y:,.1f}<extra></extra>"))
    return _style(fig, height=250)

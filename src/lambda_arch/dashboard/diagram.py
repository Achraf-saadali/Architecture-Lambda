"""Schéma animé de l'architecture : le fil des événements, de la source au tableau de bord.

Les pointillés se déplacent le long des flèches pour montrer le sens de
circulation des données. Bleu = speed layer, vert = batch layer.
Désactivé automatiquement si le système demande de réduire les animations.
"""

from __future__ import annotations

from lambda_arch.dashboard import embed
from lambda_arch.dashboard.theme import BATCH, FONT, INK, LINE, MUTED, SPEED, SURFACE

NEUTRAL = "#8A93A3"


def _node(x: int, cy: int, title: str, sub: str, color: str, h: int = 64, sub2: str | None = None) -> str:
    y = cy - h // 2
    lines = f'<text x="{x + 70}" y="{cy - (4 if not sub2 else 12)}" class="t">{title}</text>'
    lines += f'<text x="{x + 70}" y="{cy + (14 if not sub2 else 6)}" class="s">{sub}</text>'
    if sub2:
        lines += f'<text x="{x + 70}" y="{cy + 22}" class="s">{sub2}</text>'
    return f'<rect x="{x}" y="{y}" width="140" height="{h}" rx="6" class="n" style="stroke:{color}"/>{lines}'


def _edge(d: str, color: str, delay: float = 0.0) -> str:
    marker = {SPEED: "ab", BATCH: "ag"}.get(color, "an")
    return (f'<path d="{d}" class="e flow" style="stroke:{color}; animation-delay:{delay}s" marker-end="url(#{marker})"/>')


def _arrow(id_: str, color: str) -> str:
    return (f'<marker id="{id_}" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" '
            f'orient="auto-start-reverse"><path d="M0 0 L10 5 L0 10 z" fill="{color}"/></marker>')


def render() -> None:
    svg = f"""
    <svg viewBox="0 0 1340 312" width="100%" role="img"
         aria-label="Schéma de l'architecture Lambda : sources, Kafka, speed layer, batch layer, serving layer">
      <defs>{_arrow('ab', SPEED)}{_arrow('ag', BATCH)}{_arrow('an', NEUTRAL)}</defs>
      <text x="390" y="14" class="c" style="fill:{SPEED}">Speed layer : résultats en quelques secondes, parfois approximatifs</text>
      <text x="390" y="224" class="c" style="fill:{BATCH}">Batch layer : recalcul complet, résultats exacts</text>

      {_edge("M150 165 H200", NEUTRAL)}
      {_edge("M340 165 C365 165 365 60 390 60", SPEED, 0.2)}
      {_edge("M340 165 C365 165 365 270 390 270", BATCH, 0.2)}
      {_edge("M530 60 H580", SPEED, 0.4)}
      {_edge("M720 60 H1220 V125", SPEED, 0.6)}
      {_edge("M530 270 H580", BATCH, 0.4)}
      {_edge("M720 270 H770", BATCH, 0.6)}
      {_edge("M910 270 H960", BATCH, 0.8)}
      {_edge("M1100 270 H1220 V205", BATCH, 1.0)}

      {_node(10, 165, "Sources", "NYC TLC, UCI Retail", NEUTRAL)}
      {_node(200, 165, "Kafka", "topics, messages Avro", NEUTRAL)}
      {_node(390, 60, "Spark Streaming", "agrégats par fenêtre", SPEED)}
      {_node(580, 60, "Vues temps réel", "Parquet, mises à jour", SPEED)}
      {_node(390, 270, "Archivage Spark", "événements bruts", BATCH)}
      {_node(580, 270, "Master dataset", "Avro, table Hive", BATCH)}
      {_node(770, 270, "Spark batch", "orchestré par Airflow", BATCH)}
      {_node(960, 270, "Vues batch", "Parquet, tables Hive", BATCH)}
      {_node(1150, 165, "Serving layer", "fusion et comparaison", INK, h=80, sub2="Streamlit, Zeppelin")}
    </svg>"""
    html = f"""
    <style>
      @import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@400;500;600&display=swap');
      body {{ margin: 0; font-family: {FONT}; }}
      .n {{ fill: {SURFACE}; stroke-width: 1.3; }}
      .t {{ font-size: 15px; font-weight: 600; fill: {INK}; text-anchor: middle; }}
      .s {{ font-size: 11.5px; fill: {MUTED}; text-anchor: middle; }}
      .c {{ font-size: 13px; font-weight: 500; }}
      .e {{ fill: none; stroke-width: 1.6; }}
      .flow {{ stroke-dasharray: 5 7; animation: move 1.1s linear infinite; }}
      @keyframes move {{ to {{ stroke-dashoffset: -12; }} }}
      @media (prefers-reduced-motion: reduce) {{ .flow {{ animation: none; stroke-dasharray: none; }} }}
    </style>
    {svg}"""
    embed.html(html, height=330)

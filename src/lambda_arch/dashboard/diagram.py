"""Schéma animé de l'architecture : le fil des événements, de la source au tableau de bord.

Des particules suivent les flèches pour indiquer le sens de circulation des
données. Bleu = speed layer, vert = batch layer, violet = serving layer.
Les animations sont désactivées si le système demande de réduire les mouvements.
"""

from __future__ import annotations

from lambda_arch.dashboard import embed
from lambda_arch.dashboard.theme import BATCH, CARD, DISPLAY, FONT, FONTS_URL, INK, MUTED, NEUTRAL, SERVING, SPEED, rgba


def _node(x: int, cy: int, title: str, sub: str, color: str, h: int = 64, sub2: str | None = None) -> str:
    y = cy - h // 2
    t_y = cy - (4 if not sub2 else 12)
    s_y = cy + (15 if not sub2 else 6)
    out = (f'<rect x="{x}" y="{y}" width="140" height="{h}" rx="14" class="n" '
           f'style="stroke:{rgba(color, .75)}; filter: drop-shadow(0 0 9px {rgba(color, .28)})"/>'
           f'<text x="{x + 70}" y="{t_y}" class="t">{title}</text><text x="{x + 70}" y="{s_y}" class="s">{sub}</text>')
    if sub2:
        out += f'<text x="{x + 70}" y="{cy + 24}" class="s">{sub2}</text>'
    return out


def _lane(x: int, y: int, w: int, h: int, color: str) -> str:
    return f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="18" fill="{rgba(color, .045)}" stroke="{rgba(color, .2)}" stroke-dasharray="3 5"/>'


def _edge(i: int, d: str, color: str, delay: float = 0.0) -> str:
    """Un tracé fin + une particule qui le parcourt en boucle."""
    return (f'<path id="p{i}" d="{d}" class="e" style="stroke:{rgba(color, .55)}"/>'
            f'<circle r="3.6" class="pkt" fill="{color}" style="filter: drop-shadow(0 0 5px {color})">'
            f'<animateMotion dur="2.6s" begin="{delay}s" repeatCount="indefinite"><mpath href="#p{i}"/></animateMotion></circle>')


def render() -> None:
    edges = [
        ("M150 165 H200", NEUTRAL, 0.0),
        ("M340 165 C365 165 365 60 390 60", SPEED, 0.5),
        ("M340 165 C365 165 365 270 390 270", BATCH, 0.5),
        ("M530 60 H580", SPEED, 0.9),
        ("M720 60 H1220 V125", SPEED, 1.2),
        ("M530 270 H580", BATCH, 0.9),
        ("M720 270 H770", BATCH, 1.2),
        ("M910 270 H960", BATCH, 1.5),
        ("M1100 270 H1220 V205", BATCH, 1.8),
    ]
    edges_svg = "".join(_edge(i, d, c, dl) for i, (d, c, dl) in enumerate(edges))
    svg = f"""
    <svg viewBox="0 0 1340 322" width="100%" height="100%" role="img"
         aria-label="Schéma de l'architecture Lambda : sources, Kafka, speed layer, batch layer, serving layer">
      {_lane(372, 20, 380, 80, SPEED)}{_lane(372, 230, 748, 80, BATCH)}
      <text x="388" y="12" class="c" style="fill:{SPEED}">SPEED LAYER  ·  agrégats en quelques secondes, provisoires</text>
      <text x="388" y="222" class="c" style="fill:{BATCH}">BATCH LAYER  ·  recalcul complet, résultats exacts</text>
      {edges_svg}
      {_node(10, 165, "Sources", "NYC TLC, UCI Retail", NEUTRAL)}
      {_node(200, 165, "Kafka", "topics, messages Avro", NEUTRAL)}
      {_node(390, 60, "Spark Streaming", "agrégats par fenêtre", SPEED)}
      {_node(580, 60, "Vues temps réel", "Parquet, mises à jour", SPEED)}
      {_node(390, 270, "Archivage Spark", "événements bruts", BATCH)}
      {_node(580, 270, "Master dataset", "Avro, table Hive", BATCH)}
      {_node(770, 270, "Spark batch", "orchestré par Airflow", BATCH)}
      {_node(960, 270, "Vues batch", "Parquet, tables Hive", BATCH)}
      {_node(1150, 165, "Serving layer", "fusion et comparaison", SERVING, h=84, sub2="Streamlit, Zeppelin")}
    </svg>"""
    html = f"""
    <style>
      @import url('{FONTS_URL}');
      html, body {{ margin: 0; height: 100%; background: transparent; font-family: {FONT}; }}
      .frame {{ height: calc(100% - 4px); display: flex; align-items: center; border: 1px solid #1C2740; border-radius: 20px; padding: 14px 10px 6px 10px; box-sizing: border-box;
                background: radial-gradient(700px 240px at 50% 0%, rgba(76,154,255,.08), transparent 70%),
                            linear-gradient(180deg, rgba(255,255,255,.035), rgba(255,255,255,.01)), {CARD}; }}
      .n {{ fill: #0D1526; stroke-width: 1.4; }}
      .t {{ font: 600 15px {DISPLAY}; fill: {INK}; text-anchor: middle; }}
      .s {{ font-size: 11.5px; fill: {MUTED}; text-anchor: middle; }}
      .c {{ font-size: 11px; font-weight: 600; letter-spacing: .1em; }}
      .e {{ fill: none; stroke-width: 1.6; stroke-dasharray: 2 6; stroke-linecap: round; }}
      @media (prefers-reduced-motion: reduce) {{ .pkt {{ display: none; }} }}
    </style>
    <div class="frame">{svg}</div>"""
    embed.html(html, height=300)

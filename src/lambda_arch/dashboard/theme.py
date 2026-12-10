"""Identité visuelle « Lambda Observatory ».

Un principe : la couleur porte du sens. Bleu = speed layer, vert = batch layer,
violet = serving layer. Tout le reste est neutre (fond nuit, cartes vitrées,
texte clair), pour que les trois accents ressortent immédiatement.
"""

from __future__ import annotations

import re
from contextlib import contextmanager

import streamlit as st

# --- Palette ----------------------------------------------------------------
BG = "#060A13"
SURFACE = "#0C1322"
CARD = "#101829"
LINE = "#1C2740"
INK = "#EAEFFA"
MUTED = "#8794B2"
SPEED = "#4C9AFF"
BATCH = "#2DD4A7"
SERVING = "#B794F6"
WARN = "#F5A524"
NEUTRAL = "#8A93A3"
GRID = "rgba(148,163,200,.10)"

FONT = "'Inter', 'Segoe UI', system-ui, sans-serif"
DISPLAY = "'Space Grotesk', 'Inter', system-ui, sans-serif"
FONTS_URL = ("https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600"
             "&family=Space+Grotesk:wght@500;600;700&display=swap")

LAYER_COLORS = {"speed": SPEED, "batch": BATCH, "serving": SERVING, "neutral": NEUTRAL}


def rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    r, g, b = (int(h[i:i + 2], 16) for i in (0, 2, 4))
    return f"rgba({r},{g},{b},{alpha})"


_CSS = """
<style>
@import url('%FONTS%');
:root { --bg:%BG%; --surface:%SURFACE%; --card:%CARD%; --line:%LINE%; --ink:%INK%; --muted:%MUTED%;
        --speed:%SPEED%; --batch:%BATCH%; --serving:%SERVING%; --warn:%WARN%; --neutral:%NEUTRAL%; }

/* ---------- Base ---------- */
html, body, [class*="css"], .stApp { font-family: %FONT%; }
.stApp {
  color: var(--ink);
  background:
    radial-gradient(1100px 520px at 6% -8%, rgba(76,154,255,.17), transparent 60%),
    radial-gradient(900px 480px at 100% 0%, rgba(183,148,246,.13), transparent 58%),
    radial-gradient(900px 520px at 50% 115%, rgba(45,212,167,.08), transparent 60%),
    var(--bg);
  background-attachment: fixed;
}
header[data-testid="stHeader"] { background: transparent; }
#MainMenu, footer, [data-testid="stToolbar"], [data-testid="stDecoration"], [data-testid="stStatusWidget"] { visibility: hidden; }
.block-container { padding-top: 1.8rem; padding-bottom: 4rem; max-width: 1280px; }
h1, h2, h3 { font-family: %DISPLAY%; letter-spacing: -0.01em; }
::selection { background: rgba(76,154,255,.35); }
* { scrollbar-width: thin; scrollbar-color: #26324f transparent; }

/* L'actualisation automatique ne doit ni griser ni faire clignoter la page. */
[data-stale="true"] { opacity: 1 !important; transition: none !important; }

/* ---------- Barre latérale ---------- */
section[data-testid="stSidebar"] {
  background: linear-gradient(180deg, #0A1120 0%, #070C18 100%);
  border-right: 1px solid var(--line);
}
section[data-testid="stSidebar"] > div:first-child { padding-top: .2rem; }
.brand { display: flex; align-items: center; gap: .8rem; padding: .5rem .2rem 1.1rem .2rem; }
.brand-mark {
  width: 44px; height: 44px; border-radius: 13px; display: grid; place-items: center; flex: none;
  font: 700 26px %DISPLAY%; color: #fff; padding-bottom: 3px;
  background: linear-gradient(135deg, var(--speed) 0%, var(--serving) 100%);
  box-shadow: 0 8px 26px rgba(76,154,255,.38), inset 0 1px 0 rgba(255,255,255,.38);
}
.brand-name { white-space: nowrap; font: 700 1.04rem %DISPLAY%; letter-spacing: -0.01em; line-height: 1.1; color: var(--ink); }
.brand-tag { font-size: .74rem; color: var(--muted); margin-top: 3px; }
.side-label { font-size: .66rem; letter-spacing: .14em; text-transform: uppercase; color: var(--muted);
              font-weight: 600; margin: 1.3rem 0 .5rem .2rem; }

/* Navigation : un point de couleur par couche, la page active est teintée. */
section[data-testid="stSidebar"] [role="radiogroup"] { gap: .28rem; }
section[data-testid="stSidebar"] [role="radiogroup"] > div { --dot: var(--neutral); width: 100%; }
section[data-testid="stSidebar"] [data-testid="stRadioOption"] {
  position: relative; width: 100%; margin: 0; padding: .62rem .9rem .62rem 2.25rem; border-radius: 12px; box-sizing: border-box;
  border: 1px solid transparent; cursor: pointer; transition: background .2s, border-color .2s;
}
section[data-testid="stSidebar"] [data-testid="stRadioOption"] > div > div:first-child { display: none; }
section[data-testid="stSidebar"] [data-testid="stRadioOption"]::before {
  content: ""; position: absolute; left: .95rem; top: 50%; width: 8px; height: 8px; margin-top: -4px;
  border-radius: 50%; background: var(--dot); box-shadow: 0 0 0 3px color-mix(in srgb, var(--dot) 22%, transparent);
}
section[data-testid="stSidebar"] [data-testid="stRadioOption"]:hover { background: rgba(255,255,255,.045); }
section[data-testid="stSidebar"] [data-testid="stRadioOption"][data-selected="true"] {
  background: color-mix(in srgb, var(--dot) 15%, transparent);
  border-color: color-mix(in srgb, var(--dot) 42%, transparent);
}
section[data-testid="stSidebar"] [data-testid="stRadioOption"] p { color: #B9C3DD; font-size: .94rem; font-weight: 500; }
section[data-testid="stSidebar"] [data-testid="stRadioOption"][data-selected="true"] p { color: #fff; font-weight: 600; }
%NAV_DOTS%

.legend { display: grid; gap: .5rem; margin-top: .2rem; }
.legend div { display: flex; align-items: center; gap: .6rem; font-size: .82rem; color: #B9C3DD; }
.legend i { width: 9px; height: 9px; border-radius: 3px; display: inline-block; }
.legend span { color: var(--muted); font-size: .76rem; margin-left: auto; }
.side-meta { border: 1px solid var(--line); background: rgba(255,255,255,.025); border-radius: 12px;
             padding: .7rem .85rem; font-size: .78rem; color: var(--muted); line-height: 1.6; margin-top: .6rem; }
.side-meta b { color: var(--ink); font-weight: 600; }
section[data-testid="stSidebar"] code { font-size: .72rem; }

/* Champs : sélecteur, interrupteur, curseur. */
[data-baseweb="select"] > div { background: rgba(255,255,255,.04); border-color: var(--line); border-radius: 12px; }
[data-baseweb="select"] > div:hover { border-color: #31416b; }
hr { border-color: var(--line) !important; }
.stButton > button { border-radius: 12px; border: 1px solid var(--line); background: rgba(255,255,255,.04); color: var(--ink);
                     font-weight: 500; transition: all .2s; }
.stButton > button:hover { border-color: var(--speed); color: #fff; background: rgba(76,154,255,.12); }

/* ---------- En-tête de page ---------- */
.hero {
  --accent: var(--speed); position: relative; overflow: hidden; border-radius: 22px; padding: 1.9rem 2.1rem 1.7rem 2.1rem;
  margin-bottom: 1.4rem; border: 1px solid color-mix(in srgb, var(--accent) 30%, var(--line));
  background:
    radial-gradient(600px 220px at 100% 0%, color-mix(in srgb, var(--accent) 24%, transparent), transparent 70%),
    linear-gradient(180deg, rgba(255,255,255,.04), rgba(255,255,255,.012));
  box-shadow: 0 20px 60px rgba(0,0,0,.35), inset 0 1px 0 rgba(255,255,255,.06);
  animation: rise .55s cubic-bezier(.2,.7,.2,1) both;
}
.hero::after { content: "λ"; position: absolute; right: 1.6rem; bottom: -3.4rem; font: 700 12rem %DISPLAY%;
               color: color-mix(in srgb, var(--accent) 12%, transparent); line-height: 1; pointer-events: none; }
.eyebrow { display: inline-flex; align-items: center; gap: .55rem; font-size: .72rem; letter-spacing: .16em;
           text-transform: uppercase; font-weight: 600; color: var(--accent); }
.eyebrow .sep { color: var(--muted); font-weight: 400; }
h1.hero-title { font: 700 clamp(1.9rem, 3.2vw, 2.7rem) %DISPLAY%; letter-spacing: -0.025em; line-height: 1.08;
                margin: .7rem 0 .55rem 0; padding: 0; color: var(--ink); }
h1.hero-title em { font-style: normal; background: linear-gradient(90deg, var(--accent), color-mix(in srgb, var(--accent) 55%, #fff));
                   -webkit-background-clip: text; background-clip: text; color: transparent; }
p.hero-sub { color: #A9B4CF; margin: 0; font-size: 1.02rem; line-height: 1.55; max-width: 66ch; }
.chips { display: flex; flex-wrap: wrap; gap: .5rem; margin-top: 1.15rem; position: relative; z-index: 1; }
.chip { display: inline-flex; align-items: center; gap: .45rem; padding: .32rem .75rem; border-radius: 999px; font-size: .78rem;
        color: #C5CEE6; border: 1px solid var(--line); background: rgba(255,255,255,.04); }
.chip i { width: 7px; height: 7px; border-radius: 50%; display: inline-block; background: var(--c, var(--muted)); }
@keyframes rise { from { opacity: 0; transform: translateY(10px); } to { opacity: 1; transform: none; } }

/* ---------- Cartes et titres ---------- */
[class*="st-key-card-"] {
  border: 1px solid var(--line) !important; border-radius: 18px !important; padding: .35rem .55rem !important;
  background: linear-gradient(180deg, rgba(255,255,255,.035), rgba(255,255,255,.012)), var(--card);
  box-shadow: 0 10px 30px rgba(0,0,0,.25); transition: border-color .25s, transform .25s;
}
[class*="st-key-card-"]:hover { border-color: #2c3b61 !important; }
.heading { display: flex; align-items: center; gap: .75rem; margin: 1.9rem 0 .8rem 0; }
.heading .bar { width: 4px; height: 26px; border-radius: 4px; background: var(--accent, var(--muted));
                box-shadow: 0 0 14px color-mix(in srgb, var(--accent, #fff) 55%, transparent); }
.heading .h-title { font: 600 1.18rem %DISPLAY%; letter-spacing: -0.01em; color: var(--ink); }
.heading .h-sub { font-size: .85rem; color: var(--muted); margin-top: 1px; }
.card-title { font: 600 .98rem %DISPLAY%; color: var(--ink); margin: .1rem 0 0 0; }
.card-sub { font-size: .8rem; color: var(--muted); margin: .1rem 0 .35rem 0; }

/* Encadré explicatif */
p.note { --accent: var(--speed); color: #AEB9D4; font-size: .93rem; line-height: 1.62; max-width: 88ch; margin: .2rem 0 1.2rem 0;
         padding: .85rem 1.1rem; border-radius: 14px; border: 1px solid var(--line);
         border-left: 3px solid var(--accent); background: rgba(255,255,255,.025); }

/* Pastille d'état */
.status { display: inline-flex; align-items: center; gap: .6rem; font-size: .84rem; color: #B9C3DD; margin: 0 0 1rem 0;
          padding: .4rem .9rem; border-radius: 999px; border: 1px solid var(--line); background: rgba(255,255,255,.035); }
.dot { width: 8px; height: 8px; border-radius: 50%; background: var(--muted); display: inline-block; }
.dot.live { background: var(--batch); animation: pulse 1.8s ease-out infinite; }
.dot.stale { background: var(--warn); box-shadow: 0 0 10px rgba(245,165,36,.55); }
@keyframes pulse { 0% { box-shadow: 0 0 0 0 rgba(45,212,167,.55); } 100% { box-shadow: 0 0 0 10px rgba(45,212,167,0); } }

/* État vide */
.empty { text-align: center; border: 1px dashed #2a3858; border-radius: 20px; padding: 3rem 1.6rem; color: var(--muted);
         background: radial-gradient(500px 200px at 50% 0%, rgba(76,154,255,.08), transparent 70%), rgba(255,255,255,.02); }
.empty .glyph { width: 56px; height: 56px; margin: 0 auto 1rem auto; border-radius: 16px; display: grid; place-items: center;
                font: 600 1.7rem %DISPLAY%; color: var(--speed); background: rgba(76,154,255,.12); border: 1px solid rgba(76,154,255,.3); }
.empty b { display: block; color: var(--ink); font: 600 1.1rem %DISPLAY%; margin-bottom: .35rem; }
code { background: rgba(255,255,255,.07) !important; color: #CFE0FF !important; border-radius: 6px; padding: .12rem .45rem !important; }

/* ---------- Architecture : cartes de couches et composants ---------- */
.layer-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 1rem; margin-top: 1.1rem; }
.layer { --accent: var(--speed); position: relative; overflow: hidden; border-radius: 18px; padding: 1.3rem 1.35rem 1.2rem 1.35rem;
         border: 1px solid color-mix(in srgb, var(--accent) 28%, var(--line));
         background: linear-gradient(180deg, color-mix(in srgb, var(--accent) 11%, transparent), rgba(255,255,255,.015) 60%), var(--card);
         transition: transform .25s, border-color .25s, box-shadow .25s; }
.layer:hover { transform: translateY(-3px); border-color: color-mix(in srgb, var(--accent) 60%, transparent);
               box-shadow: 0 16px 40px color-mix(in srgb, var(--accent) 16%, transparent); }
.layer::before { content: ""; position: absolute; inset: 0 0 auto 0; height: 3px;
                 background: linear-gradient(90deg, var(--accent), transparent); }
.layer .badge { display: inline-flex; align-items: center; gap: .45rem; font-size: .68rem; letter-spacing: .13em; text-transform: uppercase;
                font-weight: 600; color: var(--accent); }
.layer .badge i { width: 7px; height: 7px; border-radius: 50%; background: var(--accent); }
.layer h3 { font: 600 1.28rem %DISPLAY%; margin: .55rem 0 .5rem 0; padding: 0; color: var(--ink); }
.layer p { color: #A9B4CF; font-size: .9rem; line-height: 1.6; margin: 0 0 .9rem 0; }
.layer .meta { display: flex; flex-wrap: wrap; gap: .4rem; }
.layer .meta span { font-size: .74rem; padding: .22rem .6rem; border-radius: 999px; color: #D5DDF2;
                    background: color-mix(in srgb, var(--accent) 14%, transparent); border: 1px solid color-mix(in srgb, var(--accent) 30%, transparent); }
.comp-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: .8rem; }
.comp { border: 1px solid var(--line); border-radius: 14px; padding: .95rem 1.05rem; background: rgba(255,255,255,.025);
        transition: border-color .2s, background .2s; }
.comp:hover { border-color: #33446f; background: rgba(255,255,255,.045); }
.comp .c-name { font: 600 .98rem %DISPLAY%; color: var(--ink); }
.comp .c-role { font-size: .84rem; color: #A9B4CF; margin: .25rem 0 .55rem 0; line-height: 1.5; }
.comp .c-fmt { display: inline-block; font-size: .7rem; letter-spacing: .04em; color: var(--muted); border: 1px solid var(--line);
               border-radius: 6px; padding: .1rem .5rem; }
.comp-grid.two { grid-template-columns: repeat(2, 1fr); }
.comp .c-role code { font-size: .78rem; }
.comp .tag-label { font-size: .66rem; letter-spacing: .12em; text-transform: uppercase; color: var(--muted); font-weight: 600; margin: .7rem 0 .35rem 0; }
.comp .tags { display: flex; flex-wrap: wrap; gap: .35rem; }
@media (max-width: 1000px) { .layer-grid, .comp-grid, .comp-grid.two { grid-template-columns: 1fr; } }
@media (prefers-reduced-motion: reduce) { .dot.live { animation: none; } .hero { animation: none; } }
</style>
"""

_NAV_ORDER = [NEUTRAL, SPEED, BATCH, SERVING, MUTED]


def _build_css() -> str:
    dots = "\n".join(
        f'section[data-testid="stSidebar"] [role="radiogroup"] > div:nth-of-type({i}) {{ --dot: {c}; }}'
        for i, c in enumerate(_NAV_ORDER, start=1)
    )
    css = _CSS.replace("%NAV_DOTS%", dots)
    for key, value in {"FONTS": FONTS_URL, "BG": BG, "SURFACE": SURFACE, "CARD": CARD, "LINE": LINE, "INK": INK,
                       "MUTED": MUTED, "SPEED": SPEED, "BATCH": BATCH, "SERVING": SERVING, "WARN": WARN,
                       "NEUTRAL": NEUTRAL, "FONT": FONT, "DISPLAY": DISPLAY}.items():
        css = css.replace(f"%{key}%", value)
    return css


def inject() -> None:
    st.markdown(_build_css(), unsafe_allow_html=True)


# --- Briques d'interface -----------------------------------------------------
# NB : le HTML est volontairement écrit sans lignes vides ni indentation, sinon
# le Markdown de Streamlit le prend pour un bloc de code.
def brand() -> None:
    st.markdown('<div class="brand"><div class="brand-mark">λ</div><div>'
                '<div class="brand-name">Lambda Observatory</div>'
                '<div class="brand-tag">Streaming · Batch · Serving</div></div></div>', unsafe_allow_html=True)


def sidebar_label(text: str) -> None:
    st.markdown(f'<div class="side-label">{text}</div>', unsafe_allow_html=True)


def legend() -> None:
    st.markdown(f'<div class="legend">'
                f'<div><i style="background:{SPEED}"></i>Speed layer<span>temps réel</span></div>'
                f'<div><i style="background:{BATCH}"></i>Batch layer<span>exact</span></div>'
                f'<div><i style="background:{SERVING}"></i>Serving layer<span>fusion</span></div></div>',
                unsafe_allow_html=True)


def side_meta(html: str) -> None:
    st.markdown(f'<div class="side-meta">{html}</div>', unsafe_allow_html=True)


def hero(eyebrow: str, title: str, sub: str, accent: str = SPEED, chips: list[tuple[str, str]] | None = None) -> None:
    """En-tête de page. `title` peut contenir <em> pour le mot mis en couleur."""
    chips_html = "".join(f'<span class="chip"><i style="--c:{c}"></i>{t}</span>' for t, c in (chips or []))
    st.markdown(f'<div class="hero" style="--accent:{accent}">'
                f'<div class="eyebrow"><span class="dot live" style="background:{accent}"></span>'
                f'Lambda Observatory <span class="sep">/</span> {eyebrow}</div>'
                f'<h1 class="hero-title">{title}</h1><p class="hero-sub">{sub}</p>'
                f'<div class="chips">{chips_html}</div></div>', unsafe_allow_html=True)


def status(text: str, state: str = "live") -> None:
    st.markdown(f'<div class="status"><span class="dot {state}"></span>{text}</div>', unsafe_allow_html=True)


def note(text: str, accent: str | None = None) -> None:
    style = f' style="--accent:{accent}"' if accent else ""
    st.markdown(f'<p class="note"{style}>{text}</p>', unsafe_allow_html=True)


def section(text: str, sub: str | None = None, accent: str | None = None) -> None:
    """Titre d'un groupe de graphiques (hors carte)."""
    style = f' style="--accent:{accent}"' if accent else ""
    sub_html = f'<div class="h-sub">{sub}</div>' if sub else ""
    st.markdown(f'<div class="heading"{style}><span class="bar"></span><div>'
                f'<div class="h-title">{text}</div>{sub_html}</div></div>', unsafe_allow_html=True)


def card_title(text: str, sub: str | None = None) -> None:
    st.markdown(f'<div class="card-title">{text}</div>' + (f'<div class="card-sub">{sub}</div>' if sub else ""),
                unsafe_allow_html=True)


@contextmanager
def card(title: str | None = None, sub: str | None = None, key: str | None = None):
    """Carte vitrée : `with card("Titre", "sous-titre"): ...`. Le titre sert aussi de clé CSS."""
    slug = re.sub(r"[^a-z0-9]+", "-", (key or title or "x").lower()).strip("-")
    try:
        box = st.container(border=True, key=f"card-{slug}")
    except TypeError:  # Streamlit sans le paramètre `key` sur les conteneurs
        box = st.container(border=True)
    with box:
        if title:
            card_title(title, sub)
        yield


def empty_state(title: str, hint: str) -> None:
    st.markdown(f'<div class="empty"><div class="glyph">◌</div><b>{title}</b>{hint}</div>', unsafe_allow_html=True)

"""Identité visuelle « Lambda Observatory ».

Un principe : la couleur porte du sens. Bleu = speed layer, vert = batch layer,
violet = serving layer. Tout le reste est neutre (fond nuit, cartes vitrées,
texte clair), pour que les trois accents ressortent immédiatement.
"""

from __future__ import annotations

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
    h = hex_color[1:] if hex_color.startswith("#") else hex_color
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

/* ---------- Titre de page ---------- */
h1.page-title { --accent: var(--speed); font: 700 clamp(1.9rem, 3vw, 2.6rem) %DISPLAY%; letter-spacing: -0.025em; line-height: 1.1;
                margin: .2rem 0 1.4rem 0; padding: 0; color: var(--ink); }
h1.page-title em { font-style: normal; background: linear-gradient(90deg, var(--accent), color-mix(in srgb, var(--accent) 55%, #fff));
                   -webkit-background-clip: text; background-clip: text; color: transparent; }

/* Paragraphe de la page « À propos » */
[class*="st-key-about-text"] p { color: #B9C3DD; font-size: 1.03rem; line-height: 1.78; max-width: 92ch; margin: 1.3rem 0 0 0; }

/* État vide */
.empty { text-align: center; border: 1px dashed #2a3858; border-radius: 20px; padding: 3rem 1.6rem; color: var(--muted);
         background: radial-gradient(500px 200px at 50% 0%, rgba(76,154,255,.08), transparent 70%), rgba(255,255,255,.02); }
.empty .glyph { width: 56px; height: 56px; margin: 0 auto 1rem auto; border-radius: 16px; display: grid; place-items: center;
                font: 600 1.7rem %DISPLAY%; color: var(--speed); background: rgba(76,154,255,.12); border: 1px solid rgba(76,154,255,.3); }
.empty b { display: block; color: var(--ink); font: 600 1.1rem %DISPLAY%; margin-bottom: .35rem; }
code { background: rgba(255,255,255,.07) !important; color: #CFE0FF !important; border-radius: 6px; padding: .12rem .45rem !important; }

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
# NB : le HTML est écrit sans lignes vides ni indentation, sinon le Markdown de Streamlit le prend pour un bloc de code.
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


def title(text: str, accent: str = SPEED) -> None:
    """Titre de page. `text` peut contenir <em> pour le mot mis en couleur."""
    st.markdown(f'<h1 class="page-title" style="--accent:{accent}">{text}</h1>', unsafe_allow_html=True)


def empty_state(title: str, hint: str) -> None:
    st.markdown(f'<div class="empty"><div class="glyph">◌</div><b>{title}</b>{hint}</div>', unsafe_allow_html=True)

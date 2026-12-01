"""Rangée d'indicateurs dont les valeurs glissent de l'ancienne à la nouvelle.

Rendu dans un composant HTML (iframe) pour pouvoir formater les nombres et
animer la transition. À chaque actualisation, l'animation part de la valeur
précédente (conservée dans st.session_state) : le regard voit ce qui a changé.
"""

from __future__ import annotations

import json

import streamlit as st

from lambda_arch.dashboard import embed
from lambda_arch.dashboard.theme import FONT, INK, LINE, MUTED

_TEMPLATE = """
<style>
  @import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@400;500;600&display=swap');
  body { margin: 0; font-family: __FONT__; color: __INK__; }
  .row { display: grid; grid-template-columns: repeat(__N__, 1fr); gap: 14px; }
  .kpi { border-left: 3px solid var(--accent); padding: 2px 0 2px 12px; min-width: 0; }
  .label { font-size: 12.5px; color: __MUTED__; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .value { font-size: 26px; font-weight: 600; letter-spacing: -0.01em; margin-top: 3px; font-variant-numeric: tabular-nums; }
  .hint { font-size: 12px; color: __MUTED__; margin-top: 1px; }
</style>
<div class="row" id="row"></div>
<script>
  const items = __ITEMS__;
  const row = document.getElementById('row');
  const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const ease = t => 1 - Math.pow(1 - t, 3);
  items.forEach(it => {
    const el = document.createElement('div');
    el.className = 'kpi'; el.style.setProperty('--accent', it.accent);
    el.innerHTML = '<div class="label"></div><div class="value"></div><div class="hint"></div>';
    el.querySelector('.label').textContent = it.label;
    el.querySelector('.hint').textContent = it.hint || '';
    row.appendChild(el);
    const v = el.querySelector('.value');
    if (it.text !== null) { v.textContent = it.text; return; }
    const fmt = n => new Intl.NumberFormat('fr-FR', {maximumFractionDigits: it.decimals, minimumFractionDigits: it.decimals}).format(n)
                     + (it.suffix ? '\\u00a0' + it.suffix : '');
    if (reduce || it.from === it.to) { v.textContent = fmt(it.to); return; }
    const t0 = performance.now(), dur = 900;
    const tick = now => {
      const p = Math.min(1, (now - t0) / dur);
      v.textContent = fmt(it.from + (it.to - it.from) * ease(p));
      if (p < 1) requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  });
</script>
"""


def kpi_row(key: str, items: list[dict]) -> None:
    """items : {label, value | text, accent, decimals=0, suffix='', hint=''}"""
    previous = st.session_state.get(key, {})
    payload, current = [], {}
    for it in items:
        text = it.get("text")
        value = None if text is not None else float(it.get("value") or 0)
        payload.append({
            "label": it["label"], "text": text, "to": value,
            "from": previous.get(it["label"], 0.0 if value is not None else None),
            "accent": it.get("accent", INK), "decimals": it.get("decimals", 0),
            "suffix": it.get("suffix", ""), "hint": it.get("hint", ""),
        })
        if value is not None:
            current[it["label"]] = value
    st.session_state[key] = current
    html = (_TEMPLATE.replace("__ITEMS__", json.dumps(payload)).replace("__N__", str(len(items)))
            .replace("__FONT__", FONT).replace("__INK__", INK).replace("__MUTED__", MUTED).replace("__LINE__", LINE))
    embed.html(html, height=88)

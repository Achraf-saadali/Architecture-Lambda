"""Rangée d'indicateurs : cartes à halo dont les valeurs glissent de l'ancienne à la nouvelle.

Rendu dans un composant HTML (iframe) pour pouvoir formater les nombres et
animer la transition. À chaque actualisation, l'animation part de la valeur
précédente (conservée dans st.session_state) et une pastille ▲ / ▼ indique
l'écart avec cette valeur.
"""

from __future__ import annotations

import json

import streamlit as st

from lambda_arch.dashboard import embed
from lambda_arch.dashboard.theme import CARD, DISPLAY, FONT, FONTS_URL, INK, MUTED, WARN

_TEMPLATE = """
<style>
  @import url('__FONTS__');
  html, body { margin: 0; background: transparent; font-family: __FONT__; color: __INK__; }
  body { padding: 2px 1px 6px 1px; }
  .row { display: grid; grid-template-columns: repeat(__N__, minmax(0, 1fr)); gap: 14px; }
  .kpi { --accent: #fff; position: relative; overflow: hidden; border-radius: 16px; padding: 15px 16px 13px 16px; min-width: 0;
         border: 1px solid color-mix(in srgb, var(--accent) 26%, #1C2740);
         background: radial-gradient(220px 90px at 0% 0%, color-mix(in srgb, var(--accent) 17%, transparent), transparent 75%),
                     linear-gradient(180deg, rgba(255,255,255,.04), rgba(255,255,255,.01)), __CARD__;
         box-shadow: 0 8px 24px rgba(0,0,0,.28); animation: rise .5s cubic-bezier(.2,.7,.2,1) both; }
  .kpi::before { content: ""; position: absolute; left: 0; right: 0; top: 0; height: 2px;
                 background: linear-gradient(90deg, var(--accent), transparent 80%); }
  .label { font-size: 11px; letter-spacing: .07em; text-transform: uppercase; font-weight: 600; color: __MUTED__;
           white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .value { font: 700 29px __DISPLAY__; letter-spacing: -0.02em; margin-top: 7px; font-variant-numeric: tabular-nums; line-height: 1.1; }
  .foot { display: flex; align-items: center; gap: 8px; margin-top: 7px; min-height: 18px; font-size: 11.5px; color: __MUTED__; }
  .delta { display: none; font-weight: 600; padding: 1px 7px; border-radius: 999px; font-variant-numeric: tabular-nums;
           color: var(--accent); background: color-mix(in srgb, var(--accent) 16%, transparent); }
  .delta.down { color: __WARN__; background: rgba(245,165,36,.14); }
  @keyframes rise { from { opacity: 0; transform: translateY(6px); } to { opacity: 1; transform: none; } }
  @media (prefers-reduced-motion: reduce) { .kpi { animation: none; } }
</style>
<div class="row" id="row"></div>
<script>
  const items = __ITEMS__;
  const row = document.getElementById('row');
  const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const ease = t => 1 - Math.pow(1 - t, 3);
  items.forEach((it, i) => {
    const el = document.createElement('div');
    el.className = 'kpi'; el.style.setProperty('--accent', it.accent); el.style.animationDelay = (i * 60) + 'ms';
    el.innerHTML = '<div class="label"></div><div class="value"></div><div class="foot"><span class="delta"></span><span class="hint"></span></div>';
    el.querySelector('.label').textContent = it.label; el.querySelector('.label').title = it.label;
    el.querySelector('.hint').textContent = it.hint || '';
    row.appendChild(el);
    const v = el.querySelector('.value');
    if (it.text !== null) { v.textContent = it.text; return; }
    const nf = (n, sign) => new Intl.NumberFormat('fr-FR', {maximumFractionDigits: it.decimals, minimumFractionDigits: it.decimals,
                                                          signDisplay: sign ? 'exceptZero' : 'auto'}).format(n);
    const fmt = n => nf(n, false) + (it.suffix ? '\\u00a0' + it.suffix : '');
    if (it.seen && it.to !== it.from) {
      const d = el.querySelector('.delta'), up = it.to > it.from;
      d.textContent = (up ? '\\u25B2 ' : '\\u25BC ') + nf(it.to - it.from, true) + (it.suffix ? '\\u00a0' + it.suffix : '');
      d.classList.toggle('down', !up); d.style.display = 'inline-block';
    }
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
        seen = it["label"] in previous
        payload.append({
            "label": it["label"], "text": text, "to": value, "seen": seen,
            "from": previous.get(it["label"], 0.0 if value is not None else None),
            "accent": it.get("accent", INK), "decimals": it.get("decimals", 0),
            "suffix": it.get("suffix", ""), "hint": it.get("hint", ""),
        })
        if value is not None:
            current[it["label"]] = value
    st.session_state[key] = current
    html = (_TEMPLATE.replace("__ITEMS__", json.dumps(payload)).replace("__N__", str(len(items)))
            .replace("__FONTS__", FONTS_URL).replace("__FONT__", FONT).replace("__DISPLAY__", DISPLAY)
            .replace("__INK__", INK).replace("__MUTED__", MUTED).replace("__CARD__", CARD).replace("__WARN__", WARN))
    embed.html(html, height=122)

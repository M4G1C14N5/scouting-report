"""Dim slate design tokens, global CSS and small HTML helpers.

Ported from the Basketball Intelligence Platform (dashboard/lib/theme.py:
kpi(), card(), chip(), tip(); lib/media.py: avatar initials) and restyled
as a dim slate page (not black, not bright) with rounded panels that carry no
outlines and one pitch-green accent: selected states (Streamlit's
primaryColor), section bars, the avatar ring. Percentile bands run amber
(weak), slate, mid green, green (top); no traffic-light red.
.streamlit/config.toml mirrors the tokens for native widgets
(tests/test_theme.py keeps the two in sync).

Every helper returns ONE line of HTML: st.markdown treats a blank or
indented line inside raw HTML as Markdown and breaks the block. No CSS
targets data-testid; bordered st.container(key="card_*") blocks are styled
through the st-key-card* class Streamlit adds from the key.
"""

from __future__ import annotations

import html
import os
from typing import Iterable, Sequence

from src.ui import flags, stats

PAGE = "#1a1f26"        # app background, dim slate
SURFACE = "#222831"     # panels, chart surface
SURFACE_2 = "#2a313b"   # hover, table header, inputs, chip fill
BORDER = "#323a45"      # hairline dividers and table rules (panels have no outline)
INK = "#eef1f4"         # primary text
INK_2 = "#bcc4cd"       # secondary text
MUTED = "#8f98a3"       # labels, captions
GRID = "rgba(238,241,244,0.07)"  # chart gridlines
# Interface accent, pitch green (the Elite band colour): primaryColor (tabs,
# focus), section bars, KPI tile edges, the avatar ring, the position chip and
# the brand word. ACCENT_2 (teal) only ever appears in gradients with it.
ACCENT = "#5ccf8c"
ACCENT_2 = "#3fb8c9"
ACCENT_RGB = "92,207,140"  # ACCENT as r,g,b for translucent tints
ACCENT_2_RGB = "63,184,201"
RULE = "#c9cfd4"        # chalk: links and neutral emphasis
PLAYER = "#5aa82c"      # selected player series in charts (dumbbell A; passes the validator on SURFACE)
COMPARE = "#7c7cf2"     # comparison player series in charts (dumbbell B)
# Percentile bands <25 Poor, 25-49 Below avg, 50-74 Above avg, 75+ Elite:
# amber (the site's weakness colour), slate, mid green, the accent green. Only
# the two ends carry colour that shouts; the middle bands stay quiet. Every bar
# also carries its band in words, so colour is never the only cue.
PCT_RAMP = ("#e3b26a", "#8a949e", "#3a8f62", "#5ccf8c")
RADIUS = "10px"
WEAK = PCT_RAMP[0]      # amber: where a team can be hurt, lost matches
PITCH = "#1d242b"       # the line-up pitch, between PAGE and SURFACE
LIGHT_CHIP = "#e9edf1"  # disc behind crests and league logos, so dark ones stay visible
LOGO_GUTTER = "192px"   # st.logo's slot (16px margin + the 168px wordmark + 8px)

FONT_BODY = '"Inter", system-ui, -apple-system, "Segoe UI", sans-serif'
FONT_DISPLAY = '"Barlow Condensed", "Arial Narrow", "Inter", sans-serif'
FONTS_URL = ("https://fonts.googleapis.com/css2?family=Barlow+Condensed:wght@600;700;800"
             "&family=Inter:wght@400;500;600;700&display=swap")

CSS = f"""
<style>
@import url('{FONTS_URL}');

/* ---- page: flat dim slate ---- */
.stApp {{ background: {PAGE}; }}

/* ---- top bar: logo left (st.logo), the page links centred on the page. On phones
   Streamlit moves the links into its side menu by itself. ---- */
.stApp header {{ background: #161b21; border-bottom: 1px solid {BORDER}; }}
@media (min-width: 641px) {{
  /* the links' strip fills the bar between equal side gutters (LOGO_GUTTER), so its
     centre is the page's centre; the menu on the right floats over the right gutter */
  .stApp header div:has(> .rc-overflow) {{ position: relative; }}
  .stApp header .rc-overflow {{ flex: 1 1 auto; justify-content: center;
                                padding-right: {LOGO_GUTTER}; box-sizing: border-box; }}
  .stApp header div:has(> .stMainMenu) {{ position: absolute; right: 16px; top: 50%;
                                          transform: translateY(-50%); }}
}}
/* Streamlit draws the page links at 14px in a 28px button, lost beside the 32px logo */
.stApp header .rc-overflow a {{ height: 38px; padding: 0 16px; border-radius: {RADIUS}; }}
.stApp .stSidebar li a {{ height: 44px; padding: 0 14px; border-radius: {RADIUS}; }}
.stApp header .rc-overflow a *, .stApp .stSidebar li a * {{ font-size: 17px; font-weight: 600; }}

/* ---- main column: 5rem clears the top bar ---- */
.stApp .block-container {{ padding-top: 5rem; }}

/* ---- cards: rounded panels with no outline ---- */
.fl-card {{ background: {SURFACE}; border: 1px solid {SURFACE}; border-radius: {RADIUS};
            padding: 1rem 1.2rem; margin-bottom: .75rem; }}
.fl-card-title {{ display: flex; align-items: center; margin: 0 0 .6rem 0; font-size: .74rem;
                  font-weight: 700; text-transform: uppercase; letter-spacing: .1em; color: {MUTED}; }}
.fl-card-title::before {{ content: ""; display: inline-block; width: 3px; height: .95em;
                          background: {ACCENT}; border-radius: 2px; margin-right: .55rem; }}
.stApp [class*="st-key-card"] {{ background: {SURFACE}; border-color: {SURFACE}; border-radius: {RADIUS}; }}
/* Profile cards side by side end level: the pair's columns already stretch to the taller
   one; let the column's block, the card's wrapper and the card fill that height. */
.stApp div:has(> div > [class*="st-key-card_profile"]) {{ height: 100%; }}
.stApp div:has(> [class*="st-key-card_profile"]) {{ flex: 1 1 auto; }}
.stApp [class*="st-key-card_profile"] {{ height: 100%; }}

/* ---- identity card + KPI tiles ---- */
.fl-identity {{ display: flex; align-items: center; gap: 1rem; }}
.fl-avatar {{ display: inline-flex; align-items: center; justify-content: center; flex: none;
              position: relative; overflow: hidden; border-radius: 50%; border: 2px solid {ACCENT};
              background: rgba({ACCENT_RGB},0.10);
              color: {INK}; font-family: {FONT_DISPLAY}; font-weight: 700; }}
.fl-name {{ font-family: {FONT_DISPLAY}; font-weight: 700; font-size: 2.1rem; line-height: 1.05;
            letter-spacing: .01em; color: {INK}; }}
.fl-chips {{ display: flex; flex-wrap: wrap; gap: .35rem; margin-top: .45rem; }}
.fl-meta {{ margin-top: .4rem; font-size: .88rem; line-height: 1.6; color: {INK_2}; }}
.fl-meta .fl-fact {{ white-space: nowrap; }}
.fl-meta .fl-dot {{ color: {MUTED}; }}
.fl-meta .fl-src {{ color: {MUTED}; font-size: .78rem; }}
.fl-tags {{ list-style: none; margin: 0; padding: 0; display: grid; gap: .6rem; }}
.fl-tags li {{ margin: 0; color: {INK}; font-weight: 600; }}
.fl-tags .fl-chip {{ margin-left: .4rem; font-size: .68rem; padding: 0 8px; vertical-align: 1px; }}
.fl-tag-evidence {{ display: block; color: {INK_2}; font-size: .82rem; font-weight: 400;
                    font-variant-numeric: tabular-nums; margin-top: .1rem; }}
.fl-card-text {{ color: {INK}; margin: 0; }}
.fl-card-text .fl-chip {{ margin-left: .5rem; font-size: .68rem; padding: 0 8px; vertical-align: 1px; }}
.fl-chip {{ display: inline-block; padding: 2px 10px; border-radius: 999px; background: {SURFACE_2};
            border: 1px solid {SURFACE_2}; color: {INK_2}; font-size: .75rem; font-weight: 600;
            letter-spacing: .02em; }}
.fl-avatar img {{ position: absolute; inset: 0; width: 100%; height: 100%; object-fit: cover;
                  object-position: center top; border: 0; background: {SURFACE_2}; color: transparent; font-size: 0; }}
/* only a photo that failed to load renders ::before: it shows the initials instead */
.fl-avatar img::before {{ content: attr(data-initials); position: absolute; inset: 0; display: flex;
                          align-items: center; justify-content: center; background: #1b2a22; color: {INK};
                          font-family: {FONT_DISPLAY}; font-weight: 700; font-size: 26px; }}
.fl-chip-nation {{ display: inline-flex; align-items: center; gap: .4rem; }}
.fl-flag {{ width: 18px; height: 13px; object-fit: cover; border-radius: 1px;
            box-shadow: 0 0 0 1px rgba(238,240,242,0.18); }}
/* the position chip (chip(..., accent=True)) */
.fl-chip-accent {{ color: {ACCENT}; border-color: rgba({ACCENT_RGB},0.35); background: rgba({ACCENT_RGB},0.10); }}
.fl-kpi-row {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(92px, 1fr)); gap: .6rem;
               margin-bottom: 1rem; }}
.fl-kpi {{ background: {SURFACE}; border-radius: {RADIUS}; padding: .7rem .8rem; }}
.fl-kpi-label {{ display: flex; align-items: center; font-size: .7rem; text-transform: uppercase;
                 letter-spacing: .09em; color: {MUTED}; font-weight: 600; }}
.fl-kpi-value {{ font-family: {FONT_DISPLAY}; font-size: 1.75rem; font-weight: 700; line-height: 1.1;
                 color: {INK}; font-variant-numeric: tabular-nums; }}
.fl-kpi-sub {{ font-size: .74rem; color: {INK_2}; }}

/* ---- explanation tip (ported bip-tip; opens on hover or tap/focus) ---- */
.fl-tip {{ position: relative; display: inline-flex; align-items: center; justify-content: center;
           width: 13px; height: 13px; margin-left: 6px; border: 1px solid {MUTED}; border-radius: 50%;
           color: {MUTED}; font-size: 9px; font-weight: 700; font-style: normal; line-height: 1;
           text-transform: none; letter-spacing: 0; cursor: help; outline: none; }}
.fl-tip:hover, .fl-tip:focus {{ color: {INK}; border-color: {INK}; }}
.fl-tip::after {{ content: attr(data-tip); position: absolute; z-index: 1000; left: -8px;
                  top: calc(100% + 8px); width: max-content; max-width: 260px; padding: .5rem .65rem;
                  background: {SURFACE_2}; color: {INK}; border: 1px solid {BORDER};
                  border-radius: {RADIUS}; box-shadow: 0 6px 24px rgba(0,0,0,.45);
                  font-family: {FONT_BODY}; font-size: .78rem; font-weight: 400; line-height: 1.4;
                  text-align: left; white-space: normal; opacity: 0; pointer-events: none;
                  transition: opacity .12s ease; }}
.fl-tip:hover::after, .fl-tip:focus::after {{ opacity: 1; }}

/* ---- Stats tab: plain tables in cards, dealt into two level columns ---- */
.fl-stat-grid {{ display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 1rem; align-items: start; }}
.fl-stat-col {{ display: flex; flex-direction: column; gap: 1rem; min-width: 0; }}
.fl-stat-card {{ background: {SURFACE}; border-radius: {RADIUS}; padding: 1rem 1.15rem .55rem; }}
.fl-stat-card .fl-card-title {{ margin-bottom: .5rem; }}
.fl-stat-note {{ font-size: .78rem; color: {MUTED}; margin: -.15rem 0 .5rem; line-height: 1.4; }}
.stApp table.fl-stat-table {{ width: 100%; margin: 0; border: none; border-collapse: collapse; table-layout: fixed;
                             font-size: .9rem; background: transparent; }}
.stApp .fl-stat-table tr {{ background: transparent; border: none; }}
.stApp .fl-stat-table th, .stApp .fl-stat-table td {{ border: none; background: transparent; }}
.stApp .fl-stat-table th {{ font-size: .66rem; font-weight: 700; text-transform: uppercase; letter-spacing: .09em;
                            color: {MUTED}; text-align: left; padding: 0 .5rem .4rem 0;
                            border-bottom: 1px solid {BORDER}; }}
.stApp .fl-stat-table td {{ padding: .42rem .5rem .42rem 0; color: {INK_2}; line-height: 1.35;
                            border-bottom: 1px solid rgba(238,240,242,0.05); overflow-wrap: anywhere; }}
.stApp .fl-stat-table th.fl-num, .stApp .fl-stat-table td.fl-num {{ text-align: right; width: 24%;
                                                                     padding-right: 0; padding-left: .5rem; }}
.stApp .fl-stat-table tbody tr:last-child td {{ border-bottom: none; }}
.stApp .fl-stat-table tbody tr:hover td {{ background: rgba({ACCENT_RGB},0.05); }}
.stApp .fl-stat-table td.fl-num {{ color: {INK}; font-weight: 600; font-variant-numeric: tabular-nums; }}
.stApp .fl-stat-table td.fl-na {{ color: {MUTED}; font-weight: 400; }}
.stApp .fl-stat-table th .fl-tip {{ vertical-align: -1px; }}

/* ---- percentile band key (Profile tab): one row per band, caption-sized ---- */
.fl-band-key {{ margin: .4rem 0 .8rem; font-size: .78rem; line-height: 1.45; color: {MUTED}; }}
.fl-band-row {{ display: flex; align-items: center; gap: .45rem; }}
.fl-band-swatch {{ display: inline-block; flex: none; width: 10px; height: 10px; border-radius: 3px; }}
.fl-band-label {{ min-width: 5.2rem; color: {INK_2}; font-weight: 600; }}
.fl-band-range {{ color: {MUTED}; }}
.fl-band-note {{ margin-top: .3rem; color: {MUTED}; }}

/* ---- onboarding steps + empty states ---- */
.fl-steps {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: .75rem;
             margin: .5rem 0 1rem; }}
.fl-steps .fl-card {{ margin-bottom: 0; }}
.fl-step-num {{ font-family: {FONT_DISPLAY}; font-weight: 800; font-size: 2rem; line-height: 1; color: {ACCENT}; }}
.fl-step-title {{ font-weight: 700; color: {INK}; margin: .35rem 0 .2rem; }}
.fl-step-body {{ font-size: .85rem; color: {INK_2}; }}
.fl-empty {{ background: {SURFACE}; border: 1px dashed {BORDER}; border-radius: {RADIUS};
             padding: 1.4rem 1.6rem; margin: .5rem 0 1rem; }}
.fl-empty-title {{ font-family: {FONT_DISPLAY}; font-weight: 700; font-size: 1.35rem; color: {INK};
                   letter-spacing: .01em; }}
.fl-empty-body {{ font-size: .88rem; color: {INK_2}; margin-top: .25rem; }}

.fl-label {{ font-size: .68rem; font-weight: 700; text-transform: uppercase; letter-spacing: .12em;
             color: {MUTED}; margin: .9rem 0 .15rem; }}

/* ---- Teams: crest and league tiles (links), team header ---- */
.fl-tiles {{ display: grid; grid-template-columns: repeat(auto-fill, minmax(170px, 1fr)); gap: .6rem;
             margin: .3rem 0 1rem; }}
.stApp a.fl-tile {{ display: flex; align-items: center; gap: .7rem; padding: .7rem .8rem;
                   background: {SURFACE}; border-radius: {RADIUS}; text-decoration: none; color: {INK};
                   transition: background .12s ease; }}
.stApp a.fl-tile:hover {{ background: {SURFACE_2}; }}
.fl-tile img {{ width: 30px; height: 30px; object-fit: contain; flex: none; }}
.fl-tiles-league .fl-tile img {{ background: {LIGHT_CHIP}; border-radius: 7px; padding: 3px; box-sizing: border-box; }}
.fl-tile-title {{ display: block; font-weight: 600; font-size: .9rem; line-height: 1.2; }}
.fl-tile-sub {{ display: block; color: {MUTED}; font-size: .76rem; }}
.fl-crest {{ width: 56px; height: 56px; object-fit: contain; flex: none; }}

/* ---- a team's page (src/ui/team_visuals.py): headline numbers, pitch, season, weaknesses ---- */
.fl-tv-card {{ background: {SURFACE}; border-radius: {RADIUS}; padding: 1.1rem 1.2rem; min-width: 0; margin-bottom: 1rem; }}
.stApp .fl-tv-card h3 {{ display: flex; align-items: center; margin: 0; padding: 0; font: 650 1.05rem/1.3 {FONT_BODY};
                        letter-spacing: 0; color: {INK}; }}
.stApp .fl-tv-card p {{ margin: 0; font-size: .86rem; color: {INK_2}; }}
.stApp .fl-tv-card p.fl-tv-sub {{ color: {MUTED}; font-size: .82rem; margin: .15rem 0 .9rem; }}
.fl-tv-card .fl-tags {{ margin-top: .7rem; }}
.stApp .fl-tv-card .fl-tags li {{ font-size: .9rem; margin: 0; padding: 0; }}
.fl-tv-heads {{ display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); margin-top: 1rem; }}
.fl-tv-heads > div {{ padding: 0 1rem; border-left: 1px solid {BORDER}; }}
.fl-tv-heads > div:first-child {{ border-left: 0; padding-left: 0; }}
.fl-tv-heads span {{ display: block; color: {MUTED}; font-size: .78rem; }}
.fl-tv-heads b {{ font-size: 1.45rem; font-weight: 650; margin-right: .45rem; color: {INK}; }}
.fl-tv-heads small {{ color: {INK_2}; font-size: .78rem; }}
.fl-tv-grid {{ display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); gap: 1rem; margin-bottom: 1rem; }}
.fl-tv-grid .fl-tv-card {{ margin-bottom: 0; }}
.fl-tv-stack {{ display: grid; gap: 1rem; grid-template-rows: auto 1fr; min-width: 0; }}
.fl-tv-grid.solo {{ grid-template-columns: minmax(0, 1fr); }}
.fl-tv-pitch {{ position: relative; aspect-ratio: 100 / 112; max-width: 480px; margin: 0 auto;
               border: 1px solid rgba(238,241,244,.16); border-radius: {RADIUS}; background: {PITCH}; }}
.fl-tv-pitch.deep {{ aspect-ratio: 100 / 122; }}
.fl-tv-pitch > i {{ position: absolute; border: 1px solid rgba(238,241,244,.13); }}
.fl-tv-pitch > i.half {{ left: 0; right: 0; top: 52%; height: 0; border-width: 1px 0 0; }}
.fl-tv-pitch > i.ring {{ left: 38%; width: 24%; aspect-ratio: 1; top: 52%; transform: translateY(-50%); border-radius: 50%; }}
.fl-tv-pitch > i.box {{ left: 26%; right: 26%; bottom: 0; height: 16%; border-bottom: 0; }}
.fl-tv-lanes {{ position: absolute; left: 0; right: 0; top: 0; height: 19%; display: grid;
               grid-template-columns: repeat(3, 1fr); gap: 2px; overflow: hidden; border-radius: {RADIUS} {RADIUS} 0 0; }}
.fl-tv-lane {{ display: flex; flex-direction: column; align-items: center; justify-content: center; line-height: 1.2;
              background: rgba(143,152,163,.13); color: {INK_2}; }}
.fl-tv-lane.on {{ background: rgba({ACCENT_RGB},.26); }}
.fl-tv-lane b {{ font-size: 1.15rem; color: {INK}; }}
.fl-tv-lane span {{ font-size: .76rem; }}
.fl-tv-lane small {{ font-size: .68rem; color: {INK_2}; text-align: center; }}
.fl-tv-player {{ position: absolute; width: 76px; transform: translate(-50%, -50%); text-align: center; outline: none; }}
.fl-tv-player .fl-avatar {{ border-color: {BORDER}; background: {SURFACE_2}; }}
.fl-tv-player:focus-visible .fl-avatar {{ border-color: {ACCENT}; }}
.fl-tv-player > span:last-child {{ display: block; margin-top: -2px; font-size: .74rem; font-weight: 600; line-height: 1.2;
                                  color: {INK}; text-shadow: 0 1px 3px {PAGE}, 0 0 3px {PAGE}; }}
.fl-tv-tip::after {{ content: attr(data-tip); position: absolute; z-index: 1000; left: 50%; transform: translateX(-50%);
                    bottom: calc(100% + 6px); width: max-content; max-width: 220px; padding: .4rem .6rem;
                    background: {SURFACE_2}; color: {INK}; border: 1px solid {BORDER}; border-radius: 8px;
                    font: 400 .76rem/1.35 {FONT_BODY}; text-shadow: none; text-align: left; white-space: normal;
                    box-shadow: 0 6px 20px rgba(0,0,0,.45); opacity: 0; visibility: hidden; pointer-events: none; }}
.fl-tv-tip.l::after {{ left: 0; transform: none; }}
.fl-tv-tip.r::after {{ left: auto; right: 0; transform: none; }}
.fl-tv-tip:hover::after, .fl-tv-tip:focus::after {{ opacity: 1; visibility: visible; }}
.fl-tv-season {{ position: relative; display: grid; gap: 2px; }}
.fl-tv-season > i.base {{ position: absolute; left: 0; right: 0; height: 1px; background: {BORDER}; }}
.fl-tv-match {{ position: relative; outline: none; }}
.fl-tv-match > i {{ position: absolute; left: 8%; right: 8%; max-width: 14px; margin: 0 auto; border-radius: 3px; }}
.fl-tv-match:hover > i, .fl-tv-match:focus > i {{ filter: brightness(1.25); }}
.fl-tv-match > i.w, .fl-tv-key > i.w {{ background: {ACCENT}; }}
.fl-tv-match > i.d, .fl-tv-key > i.d {{ background: {PCT_RAMP[1]}; }}
.fl-tv-match > i.l, .fl-tv-key > i.l {{ background: {WEAK}; }}
.fl-tv-key > i {{ display: inline-block; width: 9px; height: 9px; border-radius: 3px; margin: 0 .35rem 0 .6rem; }}
.fl-tv-key > i:first-child {{ margin-left: 0; }}
.fl-tv-ends {{ display: flex; justify-content: space-between; gap: .6rem; font-size: .76rem; color: {MUTED}; margin: .25rem 0 .5rem; }}
.stApp .fl-tv-card p.fl-tv-key {{ color: {MUTED}; font-size: .78rem; }}
.stApp .fl-tv-card p.fl-tv-like {{ display: flex; flex-wrap: wrap; align-items: center; gap: .4rem .8rem; margin-top: .9rem;
                                  padding-top: .8rem; border-top: 1px solid {BORDER}; }}
.fl-tv-like > span:first-child {{ color: {MUTED}; }}
.fl-tv-team {{ display: inline-flex; align-items: center; gap: .4rem; }}
.fl-tv-crest {{ width: 30px; height: 30px; padding: 4px; box-sizing: border-box; border-radius: 50%; background: {LIGHT_CHIP};
               object-fit: contain; flex: none; }}
.fl-tv-team .fl-tv-crest {{ width: 22px; height: 22px; padding: 3px; }}
.fl-tv-weak {{ display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 2fr); gap: 1.6rem; }}
.fl-tv-weak + .fl-tv-weak {{ border-top: 1px solid {BORDER}; margin-top: 1.2rem; padding-top: 1.2rem; }}
.stApp .fl-tv-weak h4 {{ margin: 0 0 .2rem; padding: 0; font: 650 .98rem/1.3 {FONT_BODY}; color: {WEAK}; }}
.stApp .fl-tv-weak h5 {{ margin: 0 0 .5rem; padding: 0; font: 600 .78rem/1.3 {FONT_BODY}; color: {MUTED}; }}
.fl-tv-meter {{ height: 8px; border-radius: 5px; background: {SURFACE_2}; margin-top: .7rem; }}
.fl-tv-meter i {{ display: block; height: 100%; border-radius: 5px; background: {WEAK}; }}
.fl-tv-who {{ display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 1rem; }}
.fl-tv-opp {{ display: flex; align-items: center; gap: .55rem; margin-bottom: .55rem; font-size: .88rem; font-weight: 600; color: {INK}; }}
.fl-tv-opp small {{ display: block; font-size: .76rem; font-weight: 400; color: {MUTED}; }}
.stApp .fl-tv-card p.fl-tv-extra {{ color: {MUTED}; font-size: .78rem; }}
.fl-tv-more {{ margin-top: .7rem; font-size: .82rem; color: {INK_2}; }}
.fl-tv-more summary {{ cursor: pointer; color: {ACCENT}; width: max-content; }}
.fl-tv-scroll {{ overflow-x: auto; margin-top: .5rem; }}
.stApp .fl-tv-more table {{ width: 100%; min-width: 520px; margin: 0; border-collapse: collapse; font-size: .8rem; }}
.stApp .fl-tv-more th, .stApp .fl-tv-more td {{ text-align: left; vertical-align: top; padding: .4rem .6rem .4rem 0; border: 0;
                                              border-bottom: 1px solid {BORDER}; color: {INK_2}; }}
.stApp .fl-tv-more th {{ color: {MUTED}; font-weight: 600; }}
.stApp .fl-tv-card p.fl-tv-leads {{ border-top: 1px solid {BORDER}; margin-top: 1.2rem; padding-top: .9rem; }}
.fl-tv-leads b {{ color: {INK}; font-weight: 600; }}
@media (max-width: 800px) {{
  .fl-tv-grid, .fl-tv-weak {{ grid-template-columns: minmax(0, 1fr); gap: 1rem; }}
}}
@media (max-width: 640px) {{
  .fl-tv-card {{ padding: .95rem .9rem; }}
  .fl-tv-heads {{ grid-template-columns: repeat(2, minmax(0, 1fr)); row-gap: .9rem; }}
  .fl-tv-heads > div:nth-child(3) {{ border-left: 0; padding-left: 0; }}
  .fl-tv-who {{ grid-template-columns: minmax(0, 1fr); }}
  .fl-tv-player {{ width: 64px; }}
  .fl-tv-player .fl-avatar {{ width: 36px !important; height: 36px !important; }}
  .fl-tv-player > span:last-child {{ font-size: .68rem; }}
  .fl-tv-season {{ gap: 1px; }}
  .fl-tv-match > i {{ left: 0; right: 0; }}
}}

/* ---- footer ---- */
.fl-footer {{ margin-top: 2.5rem; padding-top: .9rem; border-top: 1px solid {BORDER}; font-size: .76rem;
              color: {MUTED}; line-height: 1.7; }}
.fl-footer strong {{ color: {INK_2}; font-weight: 600; }}

/* ---- phones (<= 640px, Streamlit's column-stacking breakpoint) ---- */
@media (max-width: 640px) {{
  .fl-name {{ font-size: 1.6rem; }}
  .fl-kpi-row {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}
  .fl-kpi-value {{ font-size: 1.5rem; }}
  .fl-stat-grid {{ grid-template-columns: minmax(0, 1fr); }}
  .fl-tiles {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}
  .fl-crest {{ width: 44px; height: 44px; }}
}}
</style>
"""


def inject(st) -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def esc(text: object) -> str:
    return html.escape(str(text), quote=True)


def tip(text: str) -> str:
    """A small "i" that shows `text` on hover, or on tap/keyboard focus via tabindex."""
    safe = esc(text)
    return (f'<span class="fl-tip" tabindex="0" role="note" aria-label="{safe}" '
            f'data-tip="{safe}">i</span>')


def card_title_html(title: str, help: str = "") -> str:
    return f'<div class="fl-card-title">{esc(title)}{tip(help) if help else ""}</div>'


def card_html(title: str, body_html: str, help: str = "") -> str:
    return f'<div class="fl-card">{card_title_html(title, help)}{body_html}</div>'


def card(st, title: str, body_html: str, help: str = "") -> None:
    st.markdown(card_html(title, body_html, help), unsafe_allow_html=True)


def kpi(label: str, value: str, sub: str = "", help: str = "") -> str:
    tip_html = tip(help) if help else ""
    sub_html = f'<div class="fl-kpi-sub">{esc(sub)}</div>' if sub else ""
    return (f'<div class="fl-kpi"><div class="fl-kpi-label">{esc(label)}{tip_html}</div>'
            f'<div class="fl-kpi-value">{esc(value)}</div>{sub_html}</div>')


def kpi_row_html(tiles: Iterable[str]) -> str:
    """One CSS-grid row: equal-height tiles without any Streamlit column hacks."""
    return f'<div class="fl-kpi-row">{"".join(tiles)}</div>'


def chip(text: str, accent: bool = False) -> str:
    cls = "fl-chip fl-chip-accent" if accent else "fl-chip"
    return f'<span class="{cls}">{esc(text)}</span>'


def avatar_html(name: str, size: int = 72, photo_url: str | None = None) -> str:
    """Initials disc, with the player's photo on top when there is one. A photo
    that fails to load draws the initials in its placeholder (.fl-avatar
    img::before), so a dead link never shows a broken-image icon."""
    initials = esc(stats.initials(name))
    photo = ""
    if photo_url and str(photo_url).startswith("https://"):
        photo = (f'<img src="{esc(photo_url)}" alt="" data-initials="{initials}" loading="lazy" '
                 'referrerpolicy="no-referrer">')
    return (f'<span class="fl-avatar" style="width:{size}px;height:{size}px;'
            f'font-size:{size * 0.36:.0f}px">{initials}{photo}</span>')


def flag_chip(nation: str) -> str:
    """The Nation chip: the code, with its flag in front when there is one."""
    url = flags.flag_url(nation)
    flag = (f'<img class="fl-flag" src="{esc(url)}" alt="" loading="lazy" referrerpolicy="no-referrer">'
            if url else "")
    return f'<span class="fl-chip fl-chip-nation">{flag}{esc(nation)}</span>'


def flag_text(nation: str) -> str:
    """The nation for the identity meta line: flag and code, no chip."""
    url = flags.flag_url(nation)
    flag = (f'<img class="fl-flag" src="{esc(url)}" alt="" loading="lazy" referrerpolicy="no-referrer">'
            if url else "")
    return f'<span class="fl-chip-nation">{flag}{esc(nation)}</span>'


def meta_html_line(parts: Sequence[str]) -> str:
    """Facts separated by dots. Each fact stays on one line; a wrap falls after a dot,
    never before one. `parts` are HTML strings, already escaped."""
    facts = '<span class="fl-dot"> · </span>'.join(f'<span class="fl-fact">{p}</span>' for p in parts)
    return f'<div class="fl-meta">{facts}</div>'


def identity_html(name: str, chips: Sequence[str], photo_url: str | None = None,
                  meta: Sequence[str] = ()) -> str:
    """Avatar, name, chips and a quiet meta line. `chips` and `meta` are HTML strings
    (already escaped): chips for what he is (position, role), meta for the facts
    (club, league, season, age, nation, source) separated by dots."""
    meta_html = meta_html_line(meta) if meta else ""
    return (f'<div class="fl-card"><div class="fl-identity">{avatar_html(name, photo_url=photo_url)}'
            f'<div><div class="fl-name">{esc(name)}</div>'
            f'<div class="fl-chips">{"".join(chips)}</div>{meta_html}</div></div></div>')


def section_label_html(text: str) -> str:
    return f'<div class="fl-label">{esc(text)}</div>'


def steps_html(steps: Sequence[tuple[str, str]]) -> str:
    cards = "".join(
        f'<div class="fl-card"><div class="fl-step-num">{i:02d}</div>'
        f'<div class="fl-step-title">{esc(title)}</div><div class="fl-step-body">{esc(body)}</div></div>'
        for i, (title, body) in enumerate(steps, start=1)
    )
    return f'<div class="fl-steps">{cards}</div>'


def empty_state_html(title: str, body: str) -> str:
    return (f'<div class="fl-empty"><div class="fl-empty-title">{esc(title)}</div>'
            f'<div class="fl-empty-body">{esc(body)}</div></div>')


def band_ranges() -> tuple[str, ...]:
    """Percentile range text per band, low to high, from stats.BAND_EDGES:
    ("under 25th", "25th-49th", "50th-74th", "75th+")."""
    edges = [int(e) for e in stats.BAND_EDGES]
    middle = tuple(f"{stats.ordinal(lo)}-{stats.ordinal(hi - 1)}" for lo, hi in zip(edges, edges[1:]))
    return (f"under {stats.ordinal(edges[0])}", *middle, f"{stats.ordinal(edges[-1])}+")


def band_key_html(note: str = "") -> str:
    """Stacked band key, best band first: a PCT_RAMP swatch, the band label and
    its range on each row, then an optional muted note."""
    rows = "".join(
        f'<div class="fl-band-row"><span class="fl-band-swatch" style="background:{PCT_RAMP[i]}"></span>'
        f'<span class="fl-band-label">{esc(stats.BAND_LABELS[i])}</span>'
        f'<span class="fl-band-range">{esc(rng)}</span></div>'
        for i, rng in reversed(list(enumerate(band_ranges())))
    )
    note_html = f'<div class="fl-band-note">{esc(note)}</div>' if note else ""
    return f'<div class="fl-band-key">{rows}{note_html}</div>'


def stat_card_html(title: str, rows: Sequence[tuple[str, str, str]], note: str = "",
                   total_help: str = "", per90_help: str = "") -> str:
    """One Stats-tab card: a Stat / Total / Per 90 table. `rows` are display
    texts; "n/a" and blank cells are drawn muted."""
    def cell(text: str) -> str:
        cls = "fl-num" if text and text != "n/a" else "fl-num fl-na"
        return f'<td class="{cls}">{esc(text)}</td>'
    body = "".join(f"<tr><td>{esc(stat)}</td>{cell(total)}{cell(per90)}</tr>" for stat, total, per90 in rows)
    head = (f'<tr><th>Stat</th><th class="fl-num">Total{tip(total_help) if total_help else ""}</th>'
            f'<th class="fl-num">Per 90{tip(per90_help) if per90_help else ""}</th></tr>')
    note_html = f'<div class="fl-stat-note">{esc(note)}</div>' if note else ""
    return (f'<section class="fl-stat-card" data-title="{esc(title)}">{card_title_html(title)}{note_html}'
            f'<table class="fl-stat-table"><thead>{head}</thead><tbody>{body}</tbody></table></section>')


def stat_grid_html(columns: Sequence[Sequence[str]]) -> str:
    """Stat cards (stat_card_html strings) already dealt into columns."""
    cols = "".join(f'<div class="fl-stat-col">{"".join(cards)}</div>' for cards in columns)
    return f'<div class="fl-stat-grid">{cols}</div>'


def footer_html(parts: Sequence[tuple[str, str]]) -> str:
    rows = "".join(f'<div><strong>{esc(label)}</strong> {esc(text)}</div>' for label, text in parts)
    return f'<div class="fl-footer">{rows}</div>'


def error_box(st, message: str, exc: BaseException) -> None:
    """Short readable error. The exception text (BigQuery errors can carry
    query text and service-account names) is shown only when PROFILER_DEBUG=1."""
    st.error(message)
    if os.environ.get("PROFILER_DEBUG") == "1":
        with st.expander("Error details"):
            st.code(f"{type(exc).__name__}: {exc}", language=None)

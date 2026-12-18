"""
app.py
======
Scouting Hub - Streamlit entry point.

Thin shell: page config, theme, the logo (left of the top bar), the two pages (Players and
Teams, centred in the top bar on desktop and in the side menu on phones, each with its own
URL) and the footer. No sidebar: each page
draws its own picker row (src/ui/pages.py). Metric config lives in src/ui/metrics.py,
cached BigQuery queries in src/ui/data.py.

Run locally:
    .venv/Scripts/python -m streamlit run app.py
"""

from __future__ import annotations

import streamlit as st

from src.ui import theme

st.set_page_config(page_title="Scouting Hub", page_icon="⚽", layout="wide")
theme.inject(st)

LOGO = "src/ui/assets/logo.svg"
FOOTER_PARTS = (
    ("Coverage", "19 leagues · FBref 2017/18 to 2023/24 · 2024 to 2026 from API-Football, "
                 "Understat and ASA"),
    ("Data", "FBref (Big 5, 2017/18 to 2023/24), API-Football, Understat (xG, Big 5), "
             "American Soccer Analysis (US leagues)"),
    ("Pipeline", "FBref → GCS → BigQuery; API-Football, Understat and ASA → soccer-data → BigQuery"),
    ("Built by", "Thomas Tsangou and Ajaiah Darlington"),
)

PAGES = [
    st.Page("src/app_pages/players.py", title="Players", url_path="players", default=True),
    st.Page("src/app_pages/teams.py", title="Teams", url_path="teams"),
]

st.logo(LOGO, size="large")
page = st.navigation(PAGES, position="top")
page.run()
st.markdown(theme.footer_html(FOOTER_PARTS), unsafe_allow_html=True)

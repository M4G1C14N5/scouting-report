"""Beware: a team's weaknesses and reliances, and who can punish them.

Rows come from soccer-data's team_threats (through src/teams_data.py). Each weakness shows
how weak the team is (league percentile), whether the pairing held up in the pairing
screen, and the opponents set up to punish it: the top three by mismatch, the rest behind
"Show all". Wording is a likelihood, never "will".
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from src import teams_data
from src.ui import teams, theme

WAITING = "Threats arrive with the next data load."
TOP = 3
BADGE_HELP = {
    "tested": "This pairing held up when tested on two seasons of pre-match numbers.",
    "didn't hold up": "This pairing did not hold up when tested: treat it as a lead, not a finding.",
    "untested": "This pairing has not been tested yet.",
}


def who_table(rows: pd.DataFrame, name_col: str = "opponent_name",
              name_label: str = "Opponent") -> pd.DataFrame:
    """The shown columns of teams.threat_rows output."""
    return pd.DataFrame({
        name_label: rows[name_col],
        "Likelihood": rows["wording"],
        "Their players": rows["capable_players"].fillna("Team numbers only"),
        "Reliability": rows["reliability"],
        "Why": rows["why"],
    })


def _order(threats: pd.DataFrame) -> list:
    """Weaknesses, the most exposed first."""
    return list(threats.groupby("pairing_id")["weak_pct"].max()
                .sort_values(ascending=False).index)


def report_body(league_code: str, season_label: str, team_id: int) -> str | None:
    """The Beware section for the export report (top three punishers per weakness)."""
    from src.ui.views import teams_export as ex

    try:
        threats = teams_data.threats_against(league_code, season_label, team_id)
    except Exception:  # noqa: BLE001 - the table may not be loaded yet
        return None
    if threats is None or threats.empty:
        return None
    parts = []
    for pairing_id in _order(threats):
        group = threats[threats["pairing_id"] == pairing_id]
        first = group.iloc[0]
        parts.append(f"<h3>{ex.esc(first['pairing_label'])} ({ex.esc(first['tested'])})</h3>"
                     f"<p class='ev'>{teams.pct_text(first['weak_pct'])} percentile in the "
                     "league (100 = most exposed).</p>")
        rows = teams.threat_rows(group)
        if rows.empty:
            parts.append("<p>No opponent in this league is set up to punish it.</p>")
            continue
        more = f" (top {TOP} of {len(rows)})" if len(rows) > TOP else ""
        parts.append(f"<p>Who can punish it{more}:</p>"
                     + ex.table_html(who_table(rows.head(TOP))))
    return "".join(parts)


def _weakness(group: pd.DataFrame) -> None:
    first = group.iloc[0]
    badge = str(first["tested"])
    head = (f"<p class='fl-card-text'><b>{theme.esc(first['pairing_label'])}</b>"
            f"{theme.chip(badge, accent=badge == 'tested')}"
            f"<span class='fl-tag-evidence'>{teams.pct_text(first['weak_pct'])} percentile "
            "in the league (100 = most exposed). "
            f"{theme.esc(BADGE_HELP.get(badge, ''))}</span></p>")
    st.markdown(head, unsafe_allow_html=True)
    rows = teams.threat_rows(group)
    if rows.empty:
        st.caption("No opponent in this league is set up to punish it.")
        return
    st.caption(f"Who can punish it ({len(rows)} {'team' if len(rows) == 1 else 'teams'})")
    st.dataframe(who_table(rows.head(TOP)), hide_index=True, width="stretch")
    if len(rows) > TOP:
        with st.expander(f"Show all {len(rows)}"):
            st.dataframe(who_table(rows), hide_index=True, width="stretch")


def render(league_code: str, season_label: str, team_id: int) -> None:
    st.markdown(theme.section_label_html("Beware"), unsafe_allow_html=True)
    try:
        threats = teams_data.threats_against(league_code, season_label, team_id)
    except Exception:  # noqa: BLE001 - the table may not be loaded yet
        threats = None
    if threats is None or threats.empty:
        st.caption(WAITING)
        return
    st.caption("Where this team is exposed, and the league's teams most likely to exploit it. "
               "Likelihoods from season numbers. " + teams.INJURY_NOTE)
    for pairing_id in _order(threats):
        _weakness(threats[threats["pairing_id"] == pairing_id])

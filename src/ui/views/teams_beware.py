"""Where a team can be hurt, as tables: the matchup page's threat tables and the printable
report. The team page draws the same rows as pictures (src/ui/team_visuals.py).

Rows come from soccer-data's team_threats (through src/teams_data.py): how weak the team is
(league percentile), whether the pairing held up in the pairing screen, and the opponents
set up to use it. Wording is a likelihood, never "will".
"""

from __future__ import annotations

import pandas as pd

from src import teams_data
from src.ui import team_visuals, teams

WAITING = "Threats arrive with the next data load."
TOP = 3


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
    """The weaknesses for the export report (top three opponents per weakness)."""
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
        title = team_visuals.plain(first["pairing_id"], first["pairing_label"])[0]
        parts.append(f"<h3>{ex.esc(title)} ({ex.esc(first['tested'])})</h3>"
                     f"<p class='ev'>{teams.pct_text(first['weak_pct'])} percentile in the "
                     "league (100 = most exposed).</p>")
        rows = teams.threat_rows(group)
        if rows.empty:
            parts.append("<p>No opponent in this league is set up to use it.</p>")
            continue
        more = f" (top {TOP} of {len(rows)})" if len(rows) > TOP else ""
        parts.append(f"<p>Who can use it{more}:</p>"
                     + ex.table_html(who_table(rows.head(TOP))))
    return "".join(parts)

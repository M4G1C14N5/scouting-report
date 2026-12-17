"""Matchup: two teams of one league-season, seen from either side.

Danger (what they can do to us), Opportunity (what we can do to them), how we do against
teams that play like them, recent form, and for a played meeting whether each flagged
danger happened, both ways. Every number comes from src/teams_data.py; wording is a
likelihood. report_html builds the same content as one HTML file.
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from src import teams_data
from src.ui import teams, theme
from src.ui.views import teams_beware, teams_profile

SIDE = "teams_side"
REVIEW_PICK = "teams_review_pick"
FORM_MEASURES = ["goals_pm", "goals_against_pm", "xg_pm", "xg_against_pm", "shots_pm",
                 "possession_pct", "points_pm"]
REVIEW_NOTE = ("Flags use the whole season's data, including this match. Happened: the side "
               "that could exploit it beat its own season average on it.")


def _name(league_code: str, season_label: str, team_id: int) -> str:
    roster = teams_data.teams(league_code, season_label)
    hit = roster.loc[roster["team_id"] == team_id, "team_name"]
    return str(hit.iloc[0]) if len(hit) else f"Team {team_id}"


def _threat_table(rows: pd.DataFrame) -> pd.DataFrame:
    """Shown columns for Danger / Opportunity; empty when nothing is flagged."""
    shown = teams.threat_rows(rows)
    if shown.empty:
        return pd.DataFrame()
    table = teams_beware.who_table(shown, name_col="pairing_label", name_label="Threat")
    table.insert(2, "Screen", shown["badge"])
    return table


def _style_record(rec: pd.Series | None, us: str, them: str) -> str:
    if rec is None or not bool(rec["enough"]):
        return "Too few matches against this style to say."

    def count(n, word: str) -> str:
        n = int(n)
        return f"{n} {word}" if n == 1 else f"{n} {word}{'es' if word == 'loss' else 's'}"

    xg = ("" if pd.isna(rec["xg_diff_pm"])
          else f", xG difference {rec['xg_diff_pm']:+.2f} a match")
    return (f"Against teams that play like {them} ({rec['like_teams']}), {us} have "
            f"{count(rec['wins'], 'win')}, {count(rec['draws'], 'draw')}, "
            f"{count(rec['losses'], 'loss')} in {int(rec['matches'])} matches, "
            f"goals {int(rec['goals_for'])}-{int(rec['goals_against'])}{xg}.")


def _form(league_code: str, season_label: str, sides: list[tuple[int, str]]) -> pd.DataFrame:
    meas = teams_data.measures().set_index("measure")
    cols = {}
    for team_id, name in sides:
        prof = teams_data.profile(league_code, season_label, team_id)
        last6 = prof[prof["span"] == "last6"].set_index("measure")
        cols[name] = {meas.loc[m, "label"]: teams.fmt_value(last6.loc[m, "value"],
                                                            meas.loc[m, "unit"])
                      for m in FORM_MEASURES if m in last6.index and m in meas.index}
    form = pd.DataFrame(cols)
    form.index.name = "Last 6 matches"
    return form


def _meetings(league_code: str, season_label: str, us_id: int,
              them_id: int) -> pd.DataFrame:
    try:
        fx = teams_data.fixtures(league_code, season_label, us_id)
    except Exception:  # noqa: BLE001 - the table may not be loaded yet
        return pd.DataFrame()
    return fx[fx["opponent_id"] == them_id]


def _meeting_label(r: pd.Series) -> str:
    return (f"{teams_profile._day(r['kickoff_utc'])}, {'home' if r['is_home'] else 'away'}, "
            f"{r['result']} {int(r['goals_for'])}-{int(r['goals_against'])}")


def _review_table(fixture_id: int, sides: list[tuple[int, str]]) -> pd.DataFrame:
    """Both directions: the dangers to the first side, then to the second."""
    parts = [teams_data.review(fixture_id, team_id).assign(exposed=name, _side=i)
             for i, (team_id, name) in enumerate(sides)]
    parts = [p for p in parts if not p.empty]
    if not parts:
        return pd.DataFrame()
    rows = pd.concat(parts, ignore_index=True)
    order = rows["label"].map({label: i for i, label in enumerate(teams.LABEL_ORDER)})
    rows = rows.assign(_o=order).sort_values(["_side", "_o"], kind="stable")
    return pd.DataFrame({
        "Exposed": rows["exposed"],
        "Threat": rows["pairing_label"],
        "Likelihood": rows["label"].map(teams.likelihood),
        "Their value": [f"{v:.2f}" if pd.notna(v) else "n/a" for v in rows["opp_value"]],
        "Their average": [f"{v:.2f}" if pd.notna(v) else "n/a" for v in rows["opp_avg"]],
        "Happened": ["Unknown" if pd.isna(h) else ("Yes" if h else "No")
                     for h in rows["happened"]],
    }).reset_index(drop=True)


def _parts(league_code: str, season_label: str, us_id: int, them_id: int) -> dict:
    us, them = _name(league_code, season_label, us_id), _name(league_code, season_label, them_id)
    ls = teams_data.league_seasons()
    ls_rows = ls[(ls["league_code"] == league_code) & (ls["season_label"] == season_label)]
    banners = []
    if not ls_rows.empty:
        matches = [int(p.loc[p["span"] == "season", "matches"].max())
                   for p in (teams_data.profile(league_code, season_label, t)
                             for t in (us_id, them_id)) if not p.empty]
        banners = teams.banners(ls_rows.iloc[0], min(matches) if matches else 0)
    try:
        against_us = teams_data.threats_against(league_code, season_label, us_id)
        against_them = teams_data.threats_against(league_code, season_label, them_id)
        danger = _threat_table(against_us[against_us["opponent_id"] == them_id])
        opportunity = _threat_table(against_them[against_them["opponent_id"] == us_id])
        threats_ok = True
    except Exception:  # noqa: BLE001 - the table may not be loaded yet
        danger = opportunity = pd.DataFrame()
        threats_ok = False
    return {
        "us": us, "them": them, "us_id": us_id, "them_id": them_id,
        "ls_row": ls_rows.iloc[0] if not ls_rows.empty else None, "banners": banners,
        "threats_ok": threats_ok, "danger": danger, "opportunity": opportunity,
        "style": _style_record(teams_data.vs_style(league_code, season_label, us_id, them_id),
                               us, them),
        "form": _form(league_code, season_label, [(us_id, us), (them_id, them)]),
        "meetings": _meetings(league_code, season_label, us_id, them_id),
    }


def _played(p: dict) -> pd.DataFrame:
    m = p["meetings"]
    return m[m["is_finished"].astype(bool)] if not m.empty else m


def report_html(league_code: str, season_label: str, us_id: int, them_id: int,
                fixture_id: int | None = None, notes: str | None = None) -> str:
    """The matchup, seen from us_id, as one self-contained HTML file."""
    from src.ui.views import teams_export as ex  # noqa: PLC0415

    p = _parts(league_code, season_label, us_id, them_id)
    title = f"{p['us']} v {p['them']}, {teams.league_name(league_code)} {season_label}"
    sections = []
    if p["threats_ok"]:
        sections.append(("Danger", ex.text_html(
            f"Where {p['us']} are exposed and {p['them']} are set up to exploit it.")
            + (ex.table_html(p["danger"]) if not p["danger"].empty
               else ex.text_html(f"No flagged danger from {p['them']}."))))
        sections.append(("Opportunity", ex.text_html(
            f"Where {p['them']} are exposed and {p['us']} are set up to exploit it.")
            + (ex.table_html(p["opportunity"]) if not p["opportunity"].empty
               else ex.text_html(f"No flagged opportunity against {p['them']}."))))
    sections.append(("Against this style", ex.text_html(p["style"])))
    sections.append(("Recent form", ex.table_html(p["form"].reset_index())))
    played = _played(p)
    hit = played[played["fixture_id"] == fixture_id] if not played.empty else played
    if fixture_id is not None and not hit.empty:
        row = hit.iloc[0]
        review = _review_table(fixture_id, [(us_id, p["us"]), (them_id, p["them"])])
        body = (ex.table_html(review) if not review.empty
                else ex.text_html("No flagged danger to review for this match."))
        sections.append((f"Did the dangers happen? {_meeting_label(row)}",
                         body + ex.text_html(REVIEW_NOTE)))
    subtitle = " ".join(b for b in p["banners"] if b != teams.INJURY_NOTE)
    footer = (teams_profile.report_footer(p["ls_row"]) if p["ls_row"] is not None
              else teams.INJURY_NOTE)
    return ex.report_html(title, sections, notes, footer=footer,
                          subtitle=f"Matchup, seen from {p['us']}. {subtitle}".strip())


def _threat_block(title: str, help_text: str, table: pd.DataFrame, empty: str) -> None:
    st.markdown(theme.section_label_html(title), unsafe_allow_html=True)
    st.caption(help_text)
    if table.empty:
        st.caption(empty)
    else:
        st.dataframe(table, hide_index=True, width="stretch")


def _review(p: dict, fixture_id: int | None) -> int | None:
    """Next meeting note and the review of a played meeting; returns the picked fixture."""
    meetings = p["meetings"]
    if meetings.empty:
        return None
    for _, r in meetings[~meetings["is_finished"].astype(bool)].iterrows():
        stale = ", the date may have moved" if bool(r["date_stale"]) else ""
        st.caption(f"Next meeting: {teams_profile._day(r['kickoff_utc'])}"
                   f"{' at home' if r['is_home'] else ' away'}{stale}.")
    played = _played(p)
    if played.empty:
        return None
    labels = {int(r["fixture_id"]): _meeting_label(r) for _, r in played.iterrows()}
    ids = list(labels)
    st.markdown(theme.section_label_html("Did the dangers happen?"), unsafe_allow_html=True)
    start = ids.index(fixture_id) if fixture_id in ids else None
    pick = st.selectbox("Review a played meeting", ids, index=start, key=REVIEW_PICK,
                        format_func=labels.get, placeholder="Pick a played meeting")
    if pick is None:
        return None
    table = _review_table(pick, [(p["us_id"], p["us"]), (p["them_id"], p["them"])])
    if table.empty:
        st.caption("No flagged danger to review for this match.")
        return pick
    st.dataframe(table, hide_index=True, width="stretch")
    st.caption(REVIEW_NOTE)
    return pick


def render(league_code: str, season_label: str, team_id: int, opponent_id: int,
           fixture_id: int | None = None) -> None:
    a, b = _name(league_code, season_label, team_id), _name(league_code, season_label, opponent_id)
    st.markdown(theme.section_label_html(f"Matchup: {a} v {b}"), unsafe_allow_html=True)
    st.button(f"Back to {a}'s profile", key="teams_back", on_click=teams_profile.close_matchup)
    if st.session_state.get(SIDE) not in (a, b):
        st.session_state[SIDE] = a
    side = st.radio("View as", [a, b], key=SIDE, horizontal=True)
    us_id, them_id = (team_id, opponent_id) if side == a else (opponent_id, team_id)
    p = _parts(league_code, season_label, us_id, them_id)

    for line in p["banners"]:
        st.caption(line)
    if not p["threats_ok"]:
        st.caption(teams_beware.WAITING)
    else:
        _threat_block("Danger", f"Where {p['us']} are exposed and {p['them']} are set up to "
                      "exploit it.", p["danger"], f"No flagged danger from {p['them']}.")
        _threat_block("Opportunity", f"Where {p['them']} are exposed and {p['us']} are set up "
                      "to exploit it.", p["opportunity"],
                      f"No flagged opportunity against {p['them']}.")

    st.markdown(theme.section_label_html("Against this style"), unsafe_allow_html=True)
    st.markdown(f"<p class='fl-card-text'>{theme.esc(p['style'])}</p>", unsafe_allow_html=True)

    st.markdown(theme.section_label_html("Recent form"), unsafe_allow_html=True)
    st.dataframe(p["form"], width="stretch")

    picked = _review(p, fixture_id)

    teams_profile._notes_and_export(
        "matchup", league_code, season_label, f"{team_id}_v_{opponent_id}",
        lambda notes: report_html(league_code, season_label, us_id, them_id, picked, notes),
        f"{p['us']} v {p['them']}, {teams.league_name(league_code)} {season_label}")

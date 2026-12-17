"""Team profile: style tags, plays like, shape, top-quarter measures, Beware, fixtures (each
opens the matchup), home and away. The sidebar's "Matchup against" opens a matchup too.

Every number comes from src/teams_data.py (computed in soccer-data); this view only picks
rows and formats them.
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from src import teams_data
from src.ui import teams, theme

TOP_QUARTER = 75  # league percentile for the "top quarter of the league" table
OPPONENT = "teams_opponent"   # sidebar "Matchup against" (a team name or NO_MATCHUP)
FIXTURE = "teams_fixture"     # the fixture a matchup was opened from, for its review
FIXTURE_TABLE = "teams_fixture_table"
FIXTURE_TABLE_FOR = "teams_fixture_table_for"
NO_MATCHUP = "No matchup"


def _init(key: str, value) -> None:
    if key not in st.session_state:
        st.session_state[key] = value


def open_matchup(opponent_name: str, fixture_id: int | None = None) -> None:
    """Widget callback: show the matchup against opponent_name (from a fixture row)."""
    st.session_state[OPPONENT] = opponent_name
    st.session_state[FIXTURE] = fixture_id


def close_matchup() -> None:
    """Widget callback: back to the profile."""
    st.session_state[OPPONENT] = NO_MATCHUP
    st.session_state.pop(FIXTURE, None)


def _picked_by_hand() -> None:
    st.session_state.pop(FIXTURE, None)  # a hand-picked opponent has no fixture


def sidebar(ls: pd.DataFrame) -> tuple[str, str, int] | None:
    """League, season and team pickers for the Teams section; None when the season has no
    teams."""
    with st.sidebar:
        st.markdown(theme.brand_html(), unsafe_allow_html=True)
        leagues = teams.league_order(ls["league_code"])
        st.markdown(theme.section_label_html("League"), unsafe_allow_html=True)
        league = st.selectbox("League", leagues, key="teams_league",
                              format_func=teams.league_name, label_visibility="collapsed")
        seasons = sorted(ls.loc[ls["league_code"] == league, "season_label"].unique(),
                         reverse=True)
        if st.session_state.get("teams_season") not in seasons:  # league changed under it
            st.session_state["teams_season"] = seasons[0]
        st.markdown(theme.section_label_html("Season"), unsafe_allow_html=True)
        season = st.selectbox("Season", seasons, key="teams_season",
                              label_visibility="collapsed")
        roster = teams_data.teams(league, season)
        if roster.empty:
            return None
        names = dict(zip(roster["team_name"], roster["team_id"]))
        if st.session_state.get("teams_team") not in names:
            st.session_state["teams_team"] = next(iter(names))
        st.markdown(theme.section_label_html("Team"), unsafe_allow_html=True)
        team = st.selectbox("Team", list(names), key="teams_team", label_visibility="collapsed",
                            on_change=close_matchup)
    return league, season, int(names[team])


def opponent(league_code: str, season_label: str, team_id: int) -> int | None:
    """Sidebar "Matchup against": another team of the league-season, or None for the
    profile. Also set from a fixture row's "Open the matchup" button."""
    roster = teams_data.teams(league_code, season_label)
    others = roster[roster["team_id"] != team_id]
    names = dict(zip(others["team_name"], others["team_id"]))
    options = [NO_MATCHUP, *names]
    if st.session_state.get(OPPONENT) not in options:
        st.session_state[OPPONENT] = NO_MATCHUP
    with st.sidebar:
        st.markdown(theme.section_label_html("Matchup against"), unsafe_allow_html=True)
        name = st.selectbox("Matchup against", options, key=OPPONENT,
                            label_visibility="collapsed", on_change=_picked_by_hand)
    return None if name == NO_MATCHUP else int(names[name])


def _day(ts) -> str:
    t = pd.Timestamp(ts)
    return f"{t.day} {t.strftime('%b %Y')}"


def fixture_table(fx: pd.DataFrame, data_through) -> pd.DataFrame:
    """Date, opponent, venue, result ("W 2-1") and a note for moved or stale dates."""
    def result(r) -> str:
        if not bool(r["is_finished"]) or pd.isna(r["goals_for"]):
            return ""
        return f"{r['result']} {int(r['goals_for'])}-{int(r['goals_against'])}"

    def note(r) -> str:
        if bool(r["is_finished"]):
            return ""
        if r["status"] in ("PST", "CANC", "ABD", "SUSP"):
            return {"PST": "postponed", "CANC": "cancelled", "ABD": "abandoned",
                    "SUSP": "suspended"}[r["status"]]
        if bool(r["date_stale"]):
            return f"date as of {_day(data_through)}, may have moved"
        return ""

    return pd.DataFrame({
        "Date": [_day(k) for k in fx["kickoff_utc"]],
        "Opponent": fx["opponent_name"],
        "Venue": ["Home" if h else "Away" for h in fx["is_home"]],
        "Result": [result(r) for _, r in fx.iterrows()],
        "Note": [note(r) for _, r in fx.iterrows()],
    })


def _fixtures(league_code: str, season_label: str, team_id: int, data_through) -> None:
    st.markdown(theme.section_label_html("Fixtures"), unsafe_allow_html=True)
    try:
        fx = teams_data.fixtures(league_code, season_label, team_id)
    except Exception:  # noqa: BLE001 - the table may not be loaded yet
        fx = pd.DataFrame()
    if fx.empty:
        st.caption("Fixtures arrive with the next data load.")
        return
    # a keyed table keeps its selection when the data changes: drop it for another team
    if st.session_state.get(FIXTURE_TABLE_FOR) != (league_code, season_label, team_id):
        st.session_state.pop(FIXTURE_TABLE, None)
        st.session_state[FIXTURE_TABLE_FOR] = (league_code, season_label, team_id)
    event = st.dataframe(fixture_table(fx, data_through), hide_index=True, width="stretch",
                         on_select="rerun", selection_mode="single-row", key=FIXTURE_TABLE)
    rows = [i for i in (list(event.selection.rows) if event is not None else []) if i < len(fx)]
    if not rows:
        st.caption("Select a fixture to open the matchup.")
        return
    row = fx.iloc[rows[0]]
    st.button(f"Open the matchup against {row['opponent_name']}", key="teams_open_matchup",
              type="primary", on_click=open_matchup,
              args=(str(row["opponent_name"]), int(row["fixture_id"])))


def _tags_html(tags: pd.DataFrame) -> str:
    if tags.empty:
        return "<p class='fl-card-text'>No tag clears its threshold: a balanced profile.</p>"
    items = []
    for t in tags.itertuples():
        proxy = theme.chip("proxy") if bool(t.proxy) else ""
        items.append(f"<li>{theme.esc(t.tag)}{proxy}"
                     f"<span class='fl-tag-evidence'>{theme.esc(t.evidence)}</span></li>")
    return "<ul class='fl-tags'>" + "".join(items) + "</ul>"


def _measure_rows(prof: pd.DataFrame, meas: pd.DataFrame, span: str) -> pd.DataFrame:
    rows = prof[prof["span"] == span].merge(meas, on="measure")
    rows["shown"] = [teams.fmt_value(v, u) for v, u in zip(rows["value"], rows["unit"])]
    rows["rank"] = [teams.rank_text(r, n)
                    for r, n in zip(rows["league_rank"], rows["league_teams"])]
    return rows


def _empty(title: str, body: str) -> None:
    st.markdown(theme.empty_state_html(title, body), unsafe_allow_html=True)


def _parts(league_code: str, season_label: str, team_id: int) -> dict | None:
    """Everything the profile and its report show, from teams_data; None without a profile."""
    ls = teams_data.league_seasons()
    ls_rows = ls[(ls["league_code"] == league_code) & (ls["season_label"] == season_label)]
    prof = teams_data.profile(league_code, season_label, team_id)
    if ls_rows.empty or prof.empty:
        return None
    meas = teams_data.measures()
    season_rows = _measure_rows(prof, meas, "season")
    head = prof[prof["span"] == "coach"].iloc[0]
    lines = teams.banners(ls_rows.iloc[0], int(season_rows["matches"].max()))
    if bool(head["coach_mixed"]):
        lines.insert(-1, f"New coach ({head['coach_name']}, {int(head['coach_matches'])} "
                         "matches): the profile mixes his matches with his predecessor's.")
    near = teams_data.neighbours(league_code, season_label, team_id).head(3)
    top = season_rows[(season_rows["family"] == "style")
                      & (season_rows["league_pct"] >= TOP_QUARTER)]
    top = top.sort_values("league_rank", kind="stable")[["label", "shown", "rank"]].rename(
        columns={"label": "Measure", "shown": "Value", "rank": "League rank"})
    home = _measure_rows(prof, meas, "home").set_index("label")["shown"]
    away = _measure_rows(prof, meas, "away").set_index("label")["shown"]
    split = pd.DataFrame({"Home": home, "Away": away})
    split = split.reindex([m for m in meas["label"] if m in split.index])
    split.index.name = "Measure"
    return {
        "ls_row": ls_rows.iloc[0],
        "team_name": str(head["team_name"]),
        "banners": lines,
        "tags": teams_data.tags(league_code, season_label, team_id),
        "like": ", ".join(near["other_team_name"]) if not near.empty else "Not enough data",
        "shape": f"{head['main_formation']} ({int(head['formations_used'])} formations used)",
        "top": top,
        "split": split,
    }


def report_title(team_name: str, league_code: str, season_label: str) -> str:
    return f"{team_name}, {teams.league_name(league_code)} {season_label}"


def report_footer(ls_row: pd.Series) -> str:
    return f"Data through {_day(ls_row['data_through'])}. {teams.INJURY_NOTE}"


def report_html(league_code: str, season_label: str, team_id: int,
                notes: str | None = None) -> str:
    """The profile as one self-contained HTML file (teams_export)."""
    from src.ui.views import teams_beware, teams_export as ex  # noqa: PLC0415

    p = _parts(league_code, season_label, team_id)
    if p is None:
        return ex.report_html("No profile", [], notes)
    sections = [("Style", ex.tags_html(p["tags"])), ("Plays like", ex.text_html(p["like"])),
                ("Shape", ex.text_html(p["shape"])),
                ("Top quarter of the league", ex.table_html(p["top"]))]
    beware = teams_beware.report_body(league_code, season_label, team_id)
    if beware:
        sections.append(("Beware", beware))
    sections.append(("Home and away", ex.table_html(p["split"].reset_index())))
    subtitle = " ".join(b for b in p["banners"] if b != teams.INJURY_NOTE)
    return ex.report_html(report_title(p["team_name"], league_code, season_label), sections,
                          notes, footer=report_footer(p["ls_row"]),
                          subtitle=f"Team profile. {subtitle}".strip())


def render(league_code: str, season_label: str, team_id: int) -> None:
    if league_code in teams.NO_STATS_LEAGUES:
        _empty("No match stats for this league yet",
               "API-Football holds lineups but no team or player match stats for this league, "
               "so there is no style profile.")
        return
    p = _parts(league_code, season_label, team_id)
    if p is None:
        _empty("No profile for this team", "Pick another team or season.")
        return
    for line in p["banners"]:
        st.caption(line)

    theme.card(st, "Style", _tags_html(p["tags"]),
               help="A tag appears only when its measure is in the top or bottom quarter of "
                    "the league. Proxy: the measure stands in for something the data cannot "
                    "see directly.")
    theme.card(st, "Plays like", f"<p class='fl-card-text'>{theme.esc(p['like'])}</p>",
               help="The three teams in this league-season with the closest style numbers.")
    theme.card(st, "Shape", f"<p class='fl-card-text'>{theme.esc(p['shape'])}</p>")

    st.markdown(theme.section_label_html("Top quarter of the league"), unsafe_allow_html=True)
    st.dataframe(p["top"], hide_index=True, width="stretch")

    from src.ui.views import teams_beware  # noqa: PLC0415 - small module, loaded on demand
    teams_beware.render(league_code, season_label, team_id)

    _fixtures(league_code, season_label, team_id, p["ls_row"]["data_through"])

    st.markdown(theme.section_label_html("Home and away"), unsafe_allow_html=True)
    st.dataframe(p["split"], width="stretch")

    _notes_and_export("team", league_code, season_label, team_id,
                      lambda notes: report_html(league_code, season_label, team_id, notes),
                      report_title(p["team_name"], league_code, season_label))


def _notes_and_export(kind: str, league_code: str, season_label: str, key, build,
                      title: str) -> None:
    """Notes (when SCOUTING_NOTES=on) and the "Export report" download, at a page's end."""
    from src.ui.views import teams_export, teams_notes  # noqa: PLC0415

    if teams_notes.enabled():
        st.markdown(theme.section_label_html("Notes"), unsafe_allow_html=True)
    notes = teams_notes.render(kind, league_code, season_label, key)
    st.download_button("Export report", build(notes), file_name=f"{teams_export.slug(title)}.html",
                       mime="text/html", key=f"export_{kind}_{key}",
                       help="One HTML file you can open anywhere and print to PDF.")

"""Team profile: headline numbers, the line-up on a pitch, the season bar by bar, the style in
words and where the team can be hurt (pictures from src/ui/team_visuals.py), then tabs:
fixtures (each opens the matchup), home and away, all numbers, the report. The picker row (League · Team · Season · Matchup
against) sits at the top of the page; "Matchup against" opens a matchup too.

Every number comes from src/teams_data.py (computed in soccer-data); this view only picks
rows and formats them.
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from src import teams_data
from src.ui import stats, team_visuals, teams, theme

TOP_QUARTER, BOTTOM_QUARTER = 75, 25  # league percentiles marked in "All numbers"
OPPONENT = "teams_opponent"   # picker row "Matchup against" (a team name or NO_MATCHUP)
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


ALL_LEAGUES = "All leagues"
LEAGUE = "teams_league"    # picker row: League (a league code or ALL_LEAGUES)
TEAM = "teams_team"        # picker row: Team ("<league_code>:<team_id>" or None)
SEASON = "teams_season"    # picker row: Season (a season label of the team's league)
CREST_URL = team_visuals.CREST_URL
LEAGUE_LOGO_URL = "https://media.api-sports.io/football/leagues/{}.png"


def team_key(league_code: str, team_id: int) -> str:
    return f"{league_code}:{int(team_id)}"


def parse_team_key(key: str) -> tuple[str, int]:
    code, _, team_id = str(key).partition(":")
    return code, int(team_id)


def _team_picked() -> None:
    """Team box callback: a team picked under "All leagues" brings its league with it."""
    close_matchup()
    key = st.session_state.get(TEAM)
    if key:
        st.session_state[LEAGUE] = parse_team_key(key)[0]


def _league_changed() -> None:
    close_matchup()
    key = st.session_state.get(TEAM)
    if key and st.session_state.get(LEAGUE) not in (ALL_LEAGUES, parse_team_key(key)[0]):
        st.session_state[TEAM] = None


def _seasons_of(ls: pd.DataFrame, league_code: str) -> list[str]:
    return sorted(ls.loc[ls["league_code"] == league_code, "season_label"].unique(), reverse=True)


def default_season(ls: pd.DataFrame, league_code: str) -> str:
    """The league's newest finished season (no fixtures left), else its newest one: a
    league opens on a complete season, the part-season is one click away."""
    rows = ls[ls["league_code"] == league_code]
    done = rows[rows["fixtures_left"].fillna(0).astype(int) == 0]["season_label"]
    return max(done) if len(done) else max(rows["season_label"])


def season_option(label: str, ls: pd.DataFrame, league_code: str) -> str:
    """"2026-27 (so far)" while the league-season still has fixtures left, else "2025-26"."""
    row = ls[(ls["league_code"] == league_code) & (ls["season_label"] == label)]
    short = label if "-" not in label else f"{label[:4]}-{label[-2:]}"
    if not row.empty and int(row.iloc[0].get("fixtures_left") or 0) > 0:
        return f"{short} (so far)"
    return short


def _apply_query_params(ls: pd.DataFrame, index: pd.DataFrame) -> None:
    """A crest tile or a shared link opens the page with ?league=&season=&team=; read
    them once per session, before the widgets are drawn."""
    if st.session_state.get("_teams_qp_read"):
        return
    st.session_state["_teams_qp_read"] = True
    qp = st.query_params
    league = qp.get("league")
    if league not in set(ls["league_code"]):
        return
    st.session_state[LEAGUE] = league
    seasons = _seasons_of(ls, league)
    season = qp.get("season") if qp.get("season") in seasons else default_season(ls, league)
    st.session_state[SEASON] = season
    team = qp.get("team")
    if team and team.isdigit():
        rows = index[(index["league_code"] == league) & (index["season_label"] == season)
                     & (index["team_id"] == int(team))]
        if not rows.empty:
            st.session_state[TEAM] = team_key(league, int(team))


def _sync_query_params(league: str, season: str | None, key: str | None) -> None:
    """Keep the address bar on the current pick, so the link can be shared."""
    want = {}
    if league != ALL_LEAGUES:
        want["league"] = league
        if season:
            want["season"] = season
        if key:
            want["team"] = str(parse_team_key(key)[1])
    if dict(st.query_params) != want:
        st.query_params.from_dict(want)


def row(ls: pd.DataFrame, index: pd.DataFrame) -> tuple[str, str, int, int | None] | None:
    """The picker row across the top of the Teams page: League · Team · Season · Matchup.

    The Team box is a list and a search in one: under "All leagues" it holds every team
    (type to find one; the league comes with it), under a league it lists that season's
    teams in table order. Returns (league_code, season_label, team_id, opponent_id or
    None), or None while no team is picked (the page then shows crest tiles)."""
    _apply_query_params(ls, index)
    leagues = teams.league_order(ls["league_code"])
    _init(LEAGUE, ALL_LEAGUES)
    _init(TEAM, None)
    if st.session_state[LEAGUE] not in [ALL_LEAGUES, *leagues]:
        st.session_state[LEAGUE] = ALL_LEAGUES
    c_league, c_team, c_season, c_against = st.columns([1.2, 2.3, 1.0, 1.7], gap="small")
    with c_league:
        league = st.selectbox("League", [ALL_LEAGUES, *leagues], key=LEAGUE,
                              format_func=lambda c: c if c == ALL_LEAGUES else teams.league_name(c),
                              on_change=_league_changed)

    if league == ALL_LEAGUES:
        newest = index.sort_values("season_label", ascending=False, kind="stable")
        teams_all = newest.drop_duplicates(["league_code", "team_id"])
        teams_all = teams_all.sort_values("team_name", key=lambda s: s.str.casefold())
        labels = {team_key(r.league_code, r.team_id): f"{r.team_name} · {teams.league_name(r.league_code)}"
                  for r in teams_all.itertuples()}
        season = None
    else:
        seasons = _seasons_of(ls, league)
        key_now = st.session_state.get(TEAM)
        if st.session_state.get(SEASON) not in seasons:
            # a team picked under All leagues opens in its newest season in this league
            have = (index[(index["league_code"] == league)
                          & (index["team_id"] == parse_team_key(key_now)[1])]["season_label"]
                    if key_now else pd.Series(dtype=str))
            st.session_state[SEASON] = (default_season(ls, league) if not len(have)
                                        else default_season(ls, league) if default_season(ls, league) in set(have)
                                        else max(have))
        season = st.session_state[SEASON]
        roster = index[(index["league_code"] == league) & (index["season_label"] == season)]
        roster = roster.sort_values(["league_rank", "team_name"], kind="stable")
        labels = {team_key(league, r.team_id): f"{int(r.league_rank)}  {r.team_name}"
                  for r in roster.itertuples()}
    if st.session_state.get(TEAM) not in labels:
        st.session_state[TEAM] = None
    with c_team:
        key = st.selectbox("Team", list(labels), index=None, key=TEAM,
                           format_func=labels.__getitem__,
                           placeholder="Pick or type a team", on_change=_team_picked)
    with c_season:
        if league == ALL_LEAGUES:
            st.selectbox("Season", ["Pick a league or team"], disabled=True, key="teams_season_off")
        else:
            st.session_state[SEASON] = season  # survives the options changing with the league
            st.selectbox("Season", seasons, key=SEASON, on_change=close_matchup,
                         format_func=lambda s: season_option(s, ls, league))
    _sync_query_params(league, season, key)
    if key is None or league == ALL_LEAGUES:
        return None
    team_id = parse_team_key(key)[1]
    with c_against:
        opponent_id = opponent(league, season, team_id)
    return league, season, team_id, opponent_id


def opponent(league_code: str, season_label: str, team_id: int) -> int | None:
    """"Matchup against": another team of the league-season, or None for the profile.
    Also set from a fixture row's "Open the matchup" button."""
    roster = teams_data.teams(league_code, season_label)
    others = roster[roster["team_id"] != team_id]
    names = dict(zip(others["team_name"], others["team_id"]))
    options = [NO_MATCHUP, *names]
    if st.session_state.get(OPPONENT) not in options:
        st.session_state[OPPONENT] = NO_MATCHUP
    name = st.selectbox("Matchup against", options, key=OPPONENT, on_change=_picked_by_hand)
    return None if name == NO_MATCHUP else int(names[name])


def _tile(href: str, img: str, title: str, sub: str) -> str:
    return (f'<a class="fl-tile" href="{theme.esc(href)}" target="_self">'
            f'<img src="{theme.esc(img)}" alt="" loading="lazy" referrerpolicy="no-referrer">'
            f'<span><span class="fl-tile-title">{theme.esc(title)}</span>'
            f'<span class="fl-tile-sub">{theme.esc(sub)}</span></span></a>')


def landing(ls: pd.DataFrame, index: pd.DataFrame) -> None:
    """Nothing picked yet: league tiles under "All leagues", the league's crests (table
    order, newest season) under a league. Each tile is a link (?league=&team=)."""
    league = st.session_state.get(LEAGUE, ALL_LEAGUES)
    if league == ALL_LEAGUES:
        st.markdown(theme.section_label_html("Browse by league"), unsafe_allow_html=True)
        ids = ls.drop_duplicates("league_code").set_index("league_code")["league_id"]
        def size(code: str) -> str:  # clubs in the league's newest season
            newest = _seasons_of(ls, code)[0]
            n = index[(index["league_code"] == code) & (index["season_label"] == newest)]
            return f"{n['team_id'].nunique()} teams"

        tiles = [_tile(f"?league={code}", LEAGUE_LOGO_URL.format(int(ids[code])),
                       teams.league_name(code), size(code))
                 for code in teams.league_order(ls["league_code"])]
        st.markdown(f'<div class="fl-tiles fl-tiles-league">{"".join(tiles)}</div>',
                    unsafe_allow_html=True)
        st.caption("Or type any team in the Team box.")
        return
    season = st.session_state.get(SEASON) or default_season(ls, league)
    roster = index[(index["league_code"] == league) & (index["season_label"] == season)]
    roster = roster.sort_values(["league_rank", "team_name"], kind="stable")
    st.markdown(theme.section_label_html(
        f"{teams.league_name(league)} {season_option(season, ls, league)}"), unsafe_allow_html=True)
    tiles = [_tile(f"?league={league}&season={season}&team={int(r.team_id)}",
                   CREST_URL.format(int(r.team_id)), r.team_name,
                   f"{stats.ordinal(int(r.league_rank))} · {int(r.points)} pts")
             for r in roster.itertuples()]
    st.markdown(f'<div class="fl-tiles">{"".join(tiles)}</div>', unsafe_allow_html=True)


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


def _optional(reader, *args) -> pd.DataFrame:
    """A table the page can do without: empty while it is not loaded yet."""
    try:
        rows = reader(*args)
    except Exception:  # noqa: BLE001 - the table may not be loaded yet
        return pd.DataFrame()
    return pd.DataFrame() if rows is None else rows


def _fixtures(fx: pd.DataFrame, league_code: str, season_label: str, team_id: int,
              data_through) -> None:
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


def _measure_rows(prof: pd.DataFrame, meas: pd.DataFrame, span: str) -> pd.DataFrame:
    rows = prof[prof["span"] == span].merge(meas, on="measure")
    rows["shown"] = [teams.fmt_value(v, u) for v, u in zip(rows["value"], rows["unit"])]
    rows["rank"] = [teams.rank_text(r, n)
                    for r, n in zip(rows["league_rank"], rows["league_teams"])]
    return rows


def all_numbers(season_rows: pd.DataFrame) -> pd.DataFrame:
    """Every season measure with its value and league rank, grouped as in the catalog;
    "Stands out" marks the league's highest and lowest quarter (high is not always good)."""
    def quarter(pct: float) -> str:
        return ("Highest quarter" if pct >= TOP_QUARTER else
                "Lowest quarter" if pct <= BOTTOM_QUARTER else "")

    rows = season_rows.sort_values(["grp", "label"], kind="stable")
    return pd.DataFrame({"About": rows["grp"], "Measure": rows["label"], "Value": rows["shown"],
                         "League rank": rows["rank"],
                         "Stands out": [quarter(p) for p in rows["league_pct"]]})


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
    points = season_rows[season_rows["measure"] == "points_pm"]
    place = []
    if not points.empty:
        pr = points.iloc[0]
        place = [f"{teams.rank_text(pr['league_rank'], pr['league_teams'])} on points per match",
                 f"{int(pr['matches'])} matches"]
    return {
        "ls_row": ls_rows.iloc[0],
        "team_name": str(head["team_name"]),
        "place": place,
        "coach": f"Coach {head['coach_name']}" if pd.notna(head.get("coach_name")) else "",
        "banners": lines,
        "tags": teams_data.tags(league_code, season_label, team_id),
        "near": near,
        "season_rows": season_rows,
        "league_teams": int(season_rows["league_teams"].max()),
        "like": ", ".join(near["other_team_name"]) if not near.empty else "Not enough data",
        "shape": f"{head['main_formation']} ({int(head['formations_used'])} formations used)",
        "top": top,
        "split": split,
    }


def _header_html(league_code: str, season_label: str, team_id: int, p: dict) -> str:
    """Crest, name, one facts line (league and season, table place, matches, coach) and the
    four headline numbers."""
    ls = teams_data.league_seasons()
    facts = [f"{teams.league_name(league_code)} {season_option(season_label, ls, league_code)}"]
    facts.extend(p.get("place") or [])
    if p.get("coach"):
        facts.append(p["coach"])
    meta = theme.meta_html_line([theme.esc(f) for f in facts])
    return (f'<div class="fl-card"><div class="fl-identity">'
            f'<img class="fl-crest" src="{theme.esc(CREST_URL.format(int(team_id)))}" alt="" '
            f'referrerpolicy="no-referrer"><div><div class="fl-name">{theme.esc(p["team_name"])}</div>'
            f'{meta}</div></div>{team_visuals.headlines_html(p["season_rows"])}</div>')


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
        sections.append(("Where they can be hurt", beware))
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
    from src.ui.views import teams_beware  # noqa: PLC0415 - small module, loaded on demand

    st.markdown(_header_html(league_code, season_label, team_id, p), unsafe_allow_html=True)
    for line in p["banners"]:
        st.caption(line)

    scope = (league_code, season_label, team_id)
    lineup = team_visuals.lineup_html(_optional(teams_data.lineup, *scope), p["season_rows"])
    fx = _optional(teams_data.fixtures, *scope)
    words = team_visuals.words_html(p["tags"], p["near"], shape="" if lineup else p["shape"])
    st.markdown(team_visuals.page_html(lineup, team_visuals.season_html(fx), words),
                unsafe_allow_html=True)

    try:
        threats = teams_data.threats_against(*scope)
    except Exception:  # noqa: BLE001 - not loaded is not the same as no weakness
        threats = None
    if threats is None:
        st.caption(teams_beware.WAITING)
    else:
        st.markdown(team_visuals.hurt_html(threats, p["league_teams"]), unsafe_allow_html=True)

    t_fixtures, t_split, t_all, t_report = st.tabs(
        ["Fixtures", "Home and away", "All numbers", "Report"])
    with t_fixtures:
        _fixtures(fx, *scope, p["ls_row"]["data_through"])
    with t_split:
        st.dataframe(p["split"], width="stretch")
    with t_all:
        st.dataframe(all_numbers(p["season_rows"]), hide_index=True, width="stretch")
        st.caption("Rank 1 is the highest number, which is not always the best one.")
    with t_report:
        _notes_and_export("team", *scope,
                          lambda notes: report_html(*scope, notes),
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

"""The two pages of the Hub, Players and Teams, run by app.py through st.navigation.

Each page draws its own picker row at the top (no sidebar anywhere): Players has
League · Club · Player · Season (src/ui/views/picker.py), Teams has League · Team · Season
(src/ui/views/teams_profile.py).
"""

from __future__ import annotations

import streamlit as st

from src.similarity import OUTFIELD
from src.ui import data, stats, theme
from src.ui.views import header, picker, profile, similar, stats_tab


def _photo(bq, row) -> str | None:
    """The row's photo, else a newer season's (FBref seasons have none). A
    failed lookup just means initials, never an error on the page."""
    own = header.photo_of(row)
    if own is not None:
        return own
    born = stats.to_float(row.get("Born"))
    try:
        return data.player_photo(bq, str(row["Player"]), born)
    except Exception:  # noqa: BLE001 - a photo is decoration
        return None


def players_page() -> None:
    try:
        bq = data.get_bq_client()
        index = data.load_player_index(bq)
    except Exception as exc:  # noqa: BLE001 - any auth/BigQuery failure gets the same message
        theme.error_box(st, "Couldn't load the player list from BigQuery. "
                            "Check the Google Cloud credentials and try again.", exc)
        return

    scoped, player, season = picker.row(index)
    if scoped.empty:
        st.markdown(theme.empty_state_html(
            "No players match these filters",
            "Set League and Club back to All."),
            unsafe_allow_html=True)
        return
    if player is None:
        st.caption(picker.scope_caption(scoped, season))
        in_season = scoped if season is None else scoped[scoped["Season"] == season]
        picker.onboarding(in_season if not in_season.empty else scoped)
        return

    try:
        row = data.player_stats(bq, player, season)
    except Exception as exc:  # noqa: BLE001
        theme.error_box(st, f"Couldn't load stats for {player} ({season}).", exc)
        return
    group = row["position_group"]
    header.render(row, photo_url=_photo(bq, row))

    pool, pool_error = None, None
    try:
        # every outfield position, so the Profile tab can rank him against any of them;
        # fetched once, shared by two tabs
        pool = data.position_pool(bq, group if group == "GK" else OUTFIELD, season)
    except Exception as exc:  # noqa: BLE001
        pool_error = exc

    tab_profile, tab_stats, tab_similar = st.tabs(["Profile", "Stats", "Similar players"])
    with tab_profile:
        if pool_error is not None:
            theme.error_box(st, "Couldn't load the position pool for percentiles.", pool_error)
        else:
            profile.render(pool, player, season, group)
    with tab_stats:
        stats_tab.render(row, group)
    with tab_similar:
        similar.render(bq, pool, row)


def teams_page() -> None:
    from src import teams_data
    from src.ui.views import teams_matchup, teams_profile

    try:
        ls = teams_data.league_seasons()
        index = teams_data.team_index()
    except Exception as exc:  # noqa: BLE001 - one message for any storage failure
        theme.error_box(st, "Couldn't load the team tables.", exc)
        return
    chosen = teams_profile.row(ls, index)
    if chosen is None:
        teams_profile.landing(ls, index)
        return
    league_code, season_label, team_id, opponent_id = chosen
    if opponent_id is None:
        teams_profile.render(league_code, season_label, team_id)
    else:
        teams_matchup.render(league_code, season_label, team_id, opponent_id,
                             st.session_state.get(teams_profile.FIXTURE))

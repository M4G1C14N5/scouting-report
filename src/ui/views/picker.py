"""The Players picker row (League, Club, Player, Season), onboarding and the example.

Fixes the old app's stateless season buttons (every rerun snapped back to
the oldest season) and its selectbox that auto-picked the first player.
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from src.similarity import MIN_MINUTES
from src.ui import filters, state, stats, theme

EXAMPLE_PLAYERS = ("Mohamed Salah", "Kevin De Bruyne", "Erling Haaland", "Virgil van Dijk")
SEARCH_PLACEHOLDER = "Search a player, e.g. Salah"
STEPS = (
    ("Set the scope", "Pick a league, club or season above to narrow the list."),
    ("Find a player", "Type a name in the Player box."),
    ("Read the profile", "Percentiles against his position, every stat, and his most similar players."),
)


def _init(key: str, value: object) -> None:
    if key not in st.session_state:
        st.session_state[key] = value


def _season_label(value: str) -> str:
    return value if value == state.ALL_SEASONS else stats.season_option(value)


def row(index: pd.DataFrame) -> tuple[pd.DataFrame, str | None, str | None]:
    """The picker row across the top of the Players page: League · Club · Player · Season.

    Returns (scoped, player, season): the index narrowed by league and club only (every
    season kept, so the search never hides a player), the picked player or None, and the
    season. One Season picker does both jobs: with no player it scopes the list ("All"
    or a season, newest European season first); with a player it lists only his seasons
    and opens him in the chosen season when he has MIN_MINUTES there, else in his most
    recent season that has them (filters.preferred_season)."""
    seasons = filters.seasons_desc(index)
    _init(state.SEASON, filters.default_season(seasons) or state.ALL_SEASONS)
    _init(state.LEAGUE, state.ALL_LEAGUES)
    _init(state.CLUB, state.ALL_CLUBS)
    c_league, c_club, c_player, c_season = st.columns([1.15, 1.15, 2.5, 1.0], gap="small")
    with c_league:
        league = st.selectbox("League", [state.ALL_LEAGUES, *filters.leagues(index)],
                              key=state.LEAGUE)
    league_filter = None if league == state.ALL_LEAGUES else league
    clubs = [state.ALL_CLUBS, *filters.clubs(index, league_filter)]
    if st.session_state.get(state.CLUB) not in clubs:  # league changed under the club
        st.session_state[state.CLUB] = state.ALL_CLUBS
    with c_club:
        club = st.selectbox("Club", clubs, key=state.CLUB)
    scoped = filters.filter_index(
        index, league=league_filter, club=None if club == state.ALL_CLUBS else club)
    with c_player:
        player = search(scoped)
    with c_season:
        season = _season(scoped, player, seasons)
    return scoped, player, season


def _season(scoped: pd.DataFrame, player: str | None, seasons: list[str]) -> str | None:
    if player is None:
        st.session_state.pop(state.SWITCH_FOR, None)  # the next pick opens in this season
        if st.session_state.get(state.SEASON) not in [state.ALL_SEASONS, *seasons]:
            st.session_state[state.SEASON] = filters.default_season(seasons) or state.ALL_SEASONS
        else:  # re-set so the value survives the options changing back from a player's list
            st.session_state[state.SEASON] = st.session_state[state.SEASON]
        value = st.selectbox("Season", [state.ALL_SEASONS, *seasons], key=state.SEASON,
                             format_func=_season_label)
        return None if value == state.ALL_SEASONS else value
    own = filters.player_seasons(scoped, player)[::-1]  # newest first
    if not own:
        return None
    rows = scoped[scoped["Player"] == player]
    minutes = rows.groupby("Season")["minutes"].max().to_dict()
    current = st.session_state.get(state.SEASON)
    if st.session_state.get(state.SWITCH_FOR) != player or current not in own:
        preferred = None if current == state.ALL_SEASONS else current
        st.session_state[state.SEASON] = filters.preferred_season(minutes, preferred, MIN_MINUTES)
        st.session_state[state.SWITCH_FOR] = player
    else:
        st.session_state[state.SEASON] = current
    return st.selectbox("Season", own, key=state.SEASON, format_func=stats.season_option)


def scope_caption(scoped: pd.DataFrame, season: str | None) -> str:
    in_season = scoped if season is None else scoped[scoped["Season"] == season]
    where = "" if season is None else f" in {stats.season_option(season)}"
    return f"{in_season['Player'].nunique():,} players{where}. The search covers every season."


def search(filtered: pd.DataFrame) -> str | None:
    options = filters.search_options(filtered)
    labels = {player: filters.option_label(player, club, league)
              for player, club, league in zip(options["Player"], options["Squad"], options["League"])}
    if st.session_state.get(state.PLAYER) not in labels:  # filters moved the player out of view
        st.session_state[state.PLAYER] = None
    return st.selectbox("Player", list(labels), index=None, key=state.PLAYER,
                        format_func=labels.__getitem__, placeholder=SEARCH_PLACEHOLDER)


def _choose(player: str) -> None:
    st.session_state[state.PLAYER] = player


def onboarding(filtered: pd.DataFrame) -> None:
    st.markdown(theme.steps_html(STEPS), unsafe_allow_html=True)
    example = filters.pick_example(filtered, EXAMPLE_PLAYERS)
    if example:
        st.button(f"Try an example: {example}", key="try_example", type="primary",
                  on_click=_choose, args=(example,))

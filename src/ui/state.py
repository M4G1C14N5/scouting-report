"""Session-state keys shared by the picker row, the search box and the Similar tab."""

from __future__ import annotations

import streamlit as st

ALL_SEASONS = "All"
ALL_LEAGUES = "All leagues"
ALL_CLUBS = "All clubs"

SEASON = "f_season"          # picker row: Season (scopes the list; a player's own seasons once picked)
LEAGUE = "f_league"          # picker row: League
CLUB = "f_club"              # picker row: Club
PLAYER = "player_pick"       # picker row: Player search
SWITCH_FOR = "_switch_for"   # which player SEASON was last opened for
COMPARE = "profile_compare"  # Profile tab: "Compare with" selectbox (same league, top 5, all leagues)
PROFILE_POSITION = "profile_position"  # Profile tab: "Compare against" selectbox (a position)
SIMILAR_MODE = "similar_mode"  # Similar tab: "Compare on" selectbox
SIMILAR_TABLE = "similar_table"
SIMILAR_FOR = "_similar_for"  # (player, season, mode) the table selection belongs to


def goto(player: str, season: str) -> None:
    """on_click callback: open `player` in `season`.

    League and Club are widened to all, so the player is always in the search
    options when the page reruns."""
    st.session_state[SEASON] = season
    st.session_state[LEAGUE] = ALL_LEAGUES
    st.session_state[CLUB] = ALL_CLUBS
    st.session_state[PLAYER] = player
    st.session_state[SWITCH_FOR] = player
    st.session_state.pop(SIMILAR_TABLE, None)  # a new player starts with no row selected

"""The only module that reads the team-style tables (Teams section).

Every number is computed in soccer-data. Two backends with the same table and column
names:
- bigquery (default, the hosted Hub): `<table>_v2` in scouting-466001.scouting, loaded by
  src/teams_loader.py, which keeps only the league-seasons the section shows;
- duckdb (TEAMS_BACKEND=duckdb): the soccer-data warehouse file (SOCCER_DATA_WAREHOUSE,
  else SOCCER_DATA_ROOT, else ~/soccer-data), for local dev now and a Streamlit site later.
  duckdb is a dev dependency (requirements-dev.txt), imported only on this path.
Moving the Teams section means swapping this module's storage, not the views.
Queries are cached for an hour. Call through the module (`teams_data.profile(...)`) so
tests can monkeypatch _read or the readers (tests/team_fakes.py).
"""

from __future__ import annotations

import os

import numpy as np
import pandas as pd
import streamlit as st

from src.soccer_data_loader import BQ_DATASET, GCP_PROJECT, warehouse_path

TTL = 3600
BACKENDS = ("bigquery", "duckdb")


def _backend() -> str:
    backend = os.environ.get("TEAMS_BACKEND", "bigquery").lower()
    if backend not in BACKENDS:
        raise ValueError(f"TEAMS_BACKEND must be one of {', '.join(BACKENDS)}, not {backend!r}")
    return backend


@st.cache_resource
def _bq_client():
    from google.cloud import bigquery

    return bigquery.Client(project=GCP_PROJECT)


def _read(table: str, where: dict[str, object]) -> pd.DataFrame:
    """Rows of `table` matching every `column = value` in `where`. Table and column names
    come from this module, never from the user; values are always query parameters."""
    if _backend() == "duckdb":
        import duckdb

        con = duckdb.connect(str(warehouse_path()), read_only=True)
        try:
            clause = " and ".join(f"{c} = ?" for c in where) or "true"
            values = [int(v) if isinstance(v, np.integer) else v for v in where.values()]
            return con.execute(f"select * from {table} where {clause}", values).df()
        finally:
            con.close()
    from google.cloud import bigquery

    clause = " AND ".join(f"{c} = @{c}" for c in where) or "TRUE"
    # ids arrive as numpy ints from DataFrames: send them as INT64, not STRING
    params = [bigquery.ScalarQueryParameter(c, "INT64", int(v))
              if isinstance(v, (int, np.integer)) and not isinstance(v, bool)
              else bigquery.ScalarQueryParameter(c, "STRING", str(v))
              for c, v in where.items()]
    sql = f"SELECT * FROM `{GCP_PROJECT}.{BQ_DATASET}.{table}_v2` WHERE {clause}"
    job = _bq_client().query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params))
    return job.to_dataframe(create_bqstorage_client=False)


def _scope(league_code: str, season_label: str, **more) -> dict[str, object]:
    return {"league_code": league_code, "season_label": season_label, **more}


@st.cache_data(ttl=TTL, show_spinner=False)
def league_seasons() -> pd.DataFrame:
    """The league-seasons the Teams section shows, with their data-through date and gates.
    BigQuery holds only shown rows; the warehouse holds all."""
    rows = _read("team_style_league_seasons", {})
    return rows[rows["is_shown"].astype(bool)].reset_index(drop=True)


@st.cache_data(ttl=TTL, show_spinner=False)
def measures() -> pd.DataFrame:
    """The measure catalog: label, group, unit, proxy marker, family."""
    return _read("team_style_measures", {})


@st.cache_data(ttl=TTL, show_spinner="Loading teams…")
def teams(league_code: str, season_label: str) -> pd.DataFrame:
    """[team_id, team_name] of the league-season, by name."""
    rows = _read("team_style_profile", _scope(league_code, season_label, span="season",
                                             measure="points_pm"))
    return (rows[["team_id", "team_name"]].drop_duplicates()
            .sort_values("team_name").reset_index(drop=True))


@st.cache_data(ttl=TTL, show_spinner="Loading teams…")
def team_index() -> pd.DataFrame:
    """Every team of every shown league-season, one read, for the Teams pickers and crest
    tiles: league_code, season_label, team_id, team_name, matches, points (points per match
    x matches, rounded), league_rank, league_teams (rank on points per match)."""
    rows = _read("team_style_profile", {"span": "season", "measure": "points_pm"})
    shown = league_seasons()[["league_code", "season_label"]]
    rows = rows.merge(shown, on=["league_code", "season_label"])
    rows["points"] = (rows["value"] * rows["matches"]).round().astype(int)
    cols = ["league_code", "season_label", "team_id", "team_name", "matches", "points",
            "league_rank", "league_teams"]
    return rows[cols].sort_values(["league_code", "season_label", "league_rank", "team_name"],
                                  kind="stable").reset_index(drop=True)


@st.cache_data(ttl=TTL, show_spinner="Loading the profile…")
def profile(league_code: str, season_label: str, team_id: int) -> pd.DataFrame:
    """Every span and measure of one team (long format)."""
    return _read("team_style_profile", _scope(league_code, season_label, team_id=team_id))


@st.cache_data(ttl=TTL, show_spinner=False)
def tags(league_code: str, season_label: str, team_id: int) -> pd.DataFrame:
    return _read("team_style_tags", _scope(league_code, season_label, team_id=team_id))


@st.cache_data(ttl=TTL, show_spinner=False)
def neighbours(league_code: str, season_label: str, team_id: int) -> pd.DataFrame:
    """The other teams of the league-season, most alike first."""
    rows = _read("team_style_neighbours", _scope(league_code, season_label, team_id=team_id))
    return rows.sort_values("nearness").reset_index(drop=True)


@st.cache_data(ttl=TTL, show_spinner=False)
def threats_against(league_code: str, season_label: str, team_id: int) -> pd.DataFrame:
    """Threat rows where team_id is the team that gets hurt."""
    return _read("team_threats", _scope(league_code, season_label, team_id=team_id))


@st.cache_data(ttl=TTL, show_spinner=False)
def threats_by(league_code: str, season_label: str, team_id: int) -> pd.DataFrame:
    """Threat rows where team_id is the team that punishes."""
    return _read("team_threats", _scope(league_code, season_label, opponent_id=team_id))


@st.cache_data(ttl=TTL, show_spinner=False)
def vs_style(league_code: str, season_label: str, team_id: int,
             opponent_id: int) -> pd.Series | None:
    """team_id's record against teams that play like opponent_id, or None."""
    rows = _read("team_vs_style", _scope(league_code, season_label, team_id=team_id,
                                         opponent_id=opponent_id))
    return None if rows.empty else rows.iloc[0]


@st.cache_data(ttl=TTL, show_spinner=False)
def fixtures(league_code: str, season_label: str, team_id: int) -> pd.DataFrame:
    """The team's league fixtures, played and to come, by kickoff."""
    rows = _read("team_fixtures", _scope(league_code, season_label, team_id=team_id))
    return rows.sort_values("kickoff_utc").reset_index(drop=True)


@st.cache_data(ttl=TTL, show_spinner=False)
def lineup(league_code: str, season_label: str, team_id: int) -> pd.DataFrame:
    """The most regular starter in each place of the team's main formation, keeper first."""
    rows = _read("team_lineup", _scope(league_code, season_label, team_id=team_id))
    return rows.sort_values(["grid_row", "grid_col"]).reset_index(drop=True)


@st.cache_data(ttl=TTL, show_spinner=False)
def review(fixture_id: int, team_id: int) -> pd.DataFrame:
    """For a played match: did each flagged danger happen?"""
    return _read("team_match_review", {"fixture_id": fixture_id, "team_id": team_id})

"""src/teams_data.py: one reader, two backends; tests swap _read for fake frames."""

from __future__ import annotations

import duckdb
import numpy as np
import pandas as pd
import pytest
import streamlit as st

from src import teams_data
from tests import team_fakes


@pytest.fixture(autouse=True)
def clear_caches():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def _warehouse(path):
    con = duckdb.connect(str(path))
    con.execute("""create table team_style_tags as select * from (values
        ('ENG1', '2025-2026', 1, 'possession'), ('ENG1', '2025-2026', 2, 'direct'))
        t(league_code, season_label, team_id, tag_id)""")
    con.execute("""create table team_style_league_seasons as select * from (values
        ('ENG1', '2025-2026', true), ('ENG1', '2024-2025', false))
        t(league_code, season_label, is_shown)""")
    con.close()


def test_duckdb_backend_reads_the_warehouse_table_names(tmp_path, monkeypatch):
    path = tmp_path / "w.duckdb"
    _warehouse(path)
    monkeypatch.setenv("TEAMS_BACKEND", "duckdb")
    monkeypatch.setenv("SOCCER_DATA_WAREHOUSE", str(path))
    out = teams_data._read("team_style_tags", {"league_code": "ENG1", "team_id": np.int64(1)})
    assert list(out["tag_id"]) == ["possession"]
    # the warehouse holds every league-season; the reader keeps the shown ones
    assert list(teams_data.league_seasons()["season_label"]) == ["2025-2026"]


def test_bigquery_backend_uses_v2_tables_and_parameters(monkeypatch):
    seen = {}

    class Job:
        def to_dataframe(self, create_bqstorage_client=False):
            return pd.DataFrame({"x": [1]})

    class Client:
        def query(self, sql, job_config=None):
            seen["sql"] = sql
            seen["params"] = {p.name: (p.type_, p.value) for p in job_config.query_parameters}
            return Job()

    monkeypatch.setenv("TEAMS_BACKEND", "bigquery")
    monkeypatch.setattr(teams_data, "_bq_client", lambda: Client())
    teams_data._read("team_threats", {"league_code": "ENG1", "team_id": np.int64(7)})
    assert "`scouting-466001.scouting.team_threats_v2`" in seen["sql"]
    assert "league_code = @league_code AND team_id = @team_id" in seen["sql"]
    # ids from DataFrames are numpy ints: they go as INT64, not STRING
    assert seen["params"] == {"league_code": ("STRING", "ENG1"), "team_id": ("INT64", 7)}


def test_unknown_backend_is_an_error(monkeypatch):
    monkeypatch.setenv("TEAMS_BACKEND", "sqlite")
    with pytest.raises(ValueError, match="TEAMS_BACKEND"):
        teams_data._read("team_style_tags", {})


def test_vs_style_returns_none_without_a_row(monkeypatch):
    monkeypatch.setattr(teams_data, "_read", lambda table, where: pd.DataFrame())
    assert teams_data.vs_style("ENG1", "2025-2026", 1, 2) is None


def test_readers_pass_their_scope_and_sort(monkeypatch):
    seen = []

    def fake_read(table, where):
        seen.append((table, where))
        if table == "team_style_neighbours":
            return pd.DataFrame({"other_team_id": [3, 2], "nearness": [2, 1]})
        return pd.DataFrame({"team_id": [2, 1], "team_name": ["B", "A"]})

    monkeypatch.setattr(teams_data, "_read", fake_read)
    assert list(teams_data.neighbours("ENG1", "2025-2026", 1)["other_team_id"]) == [2, 3]
    assert list(teams_data.teams("ENG1", "2025-2026")["team_name"]) == ["A", "B"]
    teams_data.threats_by("ENG1", "2025-2026", 5)
    assert seen[0] == ("team_style_neighbours",
                       {"league_code": "ENG1", "season_label": "2025-2026", "team_id": 1})
    assert seen[1][1]["span"] == "season" and seen[1][1]["measure"] == "points_pm"
    assert seen[2] == ("team_threats",
                       {"league_code": "ENG1", "season_label": "2025-2026", "opponent_id": 5})


def test_fakes_cover_every_reader(monkeypatch):
    team_fakes.patch(monkeypatch)
    assert list(teams_data.league_seasons()["league_code"]) == ["ENG1"]
    assert len(teams_data.measures()) == 5
    assert list(teams_data.teams("ENG1", "2025-2026")["team_id"]) == [2, 3, 1]  # by name
    assert len(teams_data.profile("ENG1", "2025-2026", 1)) == 25  # 5 spans x 5 measures
    assert "Possession 61%, 1st of 20" in set(teams_data.tags("ENG1", "2025-2026", 1)["evidence"])
    assert list(teams_data.neighbours("ENG1", "2025-2026", 1)["nearness"]) == [1, 2]
    labels = set(teams_data.threats_against("ENG1", "2025-2026", 1)["label"]) | set(
        teams_data.threats_by("ENG1", "2025-2026", 1)["label"])
    assert labels == {"Real threat", "Star-dependent", "Latent", "No threat"}
    assert bool(teams_data.vs_style("ENG1", "2025-2026", 1, 2)["enough"]) is True
    assert bool(teams_data.vs_style("ENG1", "2025-2026", 2, 1)["enough"]) is False
    assert teams_data.vs_style("ENG1", "2025-2026", 3, 1) is None
    fx = teams_data.fixtures("ENG1", "2025-2026", 1)
    assert list(fx["is_finished"]) == [True, True, True, False] and fx["date_stale"].iloc[-1]
    assert len(teams_data.review(fx["fixture_id"].iloc[0], 1)) == 2
    assert teams_data.profile("USLC", "2026", 1).empty

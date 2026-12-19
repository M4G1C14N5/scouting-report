"""src/teams_loader.py: warehouse marts -> BigQuery v2 tables (no BigQuery in tests)."""

from __future__ import annotations

import duckdb
import pandas as pd
import pytest

from src import teams_loader


def _warehouse(path, skip=()):
    con = duckdb.connect(str(path))
    con.execute("""create table team_style_league_seasons as select * from (values
        (39, 2025, 'ENG1', '2025-2026', true), (39, 2024, 'ENG1', '2024-2025', false))
        t(league_id, season, league_code, season_label, is_shown)""")
    for mart in teams_loader.TEAM_TABLES:
        if mart in ("team_style_league_seasons", "team_style_measures", *skip):
            continue
        con.execute(f"""create table {mart} as select * from (values (39, 2025, 1), (39, 2024, 2))
                        t(league_id, season, team_id)""")
    con.execute("create table team_style_measures as select 'possession_pct' as measure")
    con.close()


def test_reads_only_shown_league_seasons(tmp_path):
    path = tmp_path / "w.duckdb"
    _warehouse(path)
    frames = teams_loader.read_team_tables(path)
    assert set(frames) == set(teams_loader.TEAM_TABLES)
    assert list(frames["team_style_profile"]["team_id"]) == [1]
    assert list(frames["team_style_league_seasons"]["season"]) == [2025]
    assert len(frames["team_style_measures"]) == 1  # not per league-season


def test_missing_marts_are_named(tmp_path):
    path = tmp_path / "w.duckdb"
    _warehouse(path, skip=("team_threats", "team_fixtures"))
    with pytest.raises(ValueError, match="team_fixtures, team_threats"):
        teams_loader.read_team_tables(path)


def test_only_reads_the_named_marts(tmp_path, capsys):
    path = tmp_path / "w.duckdb"
    _warehouse(path, skip=("team_threats",))  # a mart it was not asked for may be missing
    assert teams_loader.main(["--dry-run", "--warehouse", str(path), "--only", "team_lineup"]) == 0
    out = capsys.readouterr().out
    assert "team_lineup_v2: 1 rows" in out and "team_style_profile_v2" not in out


def test_dry_run_writes_nothing(tmp_path, capsys):
    path = tmp_path / "w.duckdb"
    _warehouse(path)
    assert teams_loader.main(["--dry-run", "--warehouse", str(path)]) == 0
    out = capsys.readouterr().out
    assert "team_style_profile_v2: 1 rows" in out
    assert "Dry run: nothing written to BigQuery." in out


def test_load_truncates_each_table():
    calls = []

    class Job:
        def result(self):
            return None

    class Client:
        def load_table_from_dataframe(self, frame, target, job_config):
            calls.append((target, job_config.write_disposition))
            return Job()

    teams_loader.load({"team_style_profile": pd.DataFrame({"a": [1]})}, Client(), "p", "d")
    assert calls == [("p.d.team_style_profile_v2", "WRITE_TRUNCATE")]

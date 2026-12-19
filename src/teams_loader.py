"""Copy the soccer-data team-style marts into the Scouting Hub's BigQuery v2 tables.

    .venv\\Scripts\\python scripts\\load_team_tables.py --dry-run   # read and count only
    .venv\\Scripts\\python scripts\\load_team_tables.py             # WRITE_TRUNCATE the v2 tables
    .venv\\Scripts\\python scripts\\load_team_tables.py --only team_lineup   # just that one

Every number is computed in soccer-data; this module only keeps the league-seasons the
Teams section shows (team_style_league_seasons.is_shown) and copies. Needs duckdb
(requirements-dev.txt) and, for the real load, gcloud ADC. A real load needs the project
owner's OK.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from src.soccer_data_loader import BQ_DATASET, GCP_PROJECT, warehouse_path

# warehouse mart -> BigQuery table
TEAM_TABLES = {
    "team_style_league_seasons": "team_style_league_seasons_v2",
    "team_style_measures": "team_style_measures_v2",
    "team_style_profile": "team_style_profile_v2",
    "team_style_tags": "team_style_tags_v2",
    "team_style_neighbours": "team_style_neighbours_v2",
    "team_vs_style": "team_vs_style_v2",
    "team_threats": "team_threats_v2",
    "team_fixtures": "team_fixtures_v2",
    "team_match_review": "team_match_review_v2",
    "team_lineup": "team_lineup_v2",
}
UNSCOPED = {"team_style_measures"}  # the measure catalog: not per league-season


def read_team_tables(path: Path | str, only: list[str] | None = None) -> dict[str, pd.DataFrame]:
    """Every team mart (or just `only`), limited to the league-seasons the section shows."""
    marts = only or list(TEAM_TABLES)
    import duckdb  # dev-only dependency: the app never imports this module

    con = duckdb.connect(str(path), read_only=True)
    try:
        have = {name for (name,) in con.execute("show tables").fetchall()}
        missing = sorted({*marts, "team_style_league_seasons"} - have)
        if missing:
            raise ValueError(f"{path} lacks the team marts: {', '.join(missing)}")
        frames = {}
        for mart in marts:
            if mart in UNSCOPED:
                frames[mart] = con.execute(f"select * from {mart}").df()
            elif mart == "team_style_league_seasons":
                frames[mart] = con.execute(f"select * from {mart} where is_shown").df()
            else:
                frames[mart] = con.execute(f"""
                    select t.* from {mart} as t
                    inner join team_style_league_seasons as s using (league_id, season)
                    where s.is_shown""").df()
        return frames
    finally:
        con.close()


def load(frames: dict[str, pd.DataFrame], client, project: str = GCP_PROJECT,
         dataset: str = BQ_DATASET) -> None:
    """Replace each v2 table with its frame (WRITE_TRUNCATE)."""
    from google.cloud import bigquery

    for mart, frame in frames.items():
        config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)
        client.load_table_from_dataframe(frame, f"{project}.{dataset}.{TEAM_TABLES[mart]}",
                                         job_config=config).result()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="read and count, write nothing")
    parser.add_argument("--only", nargs="+", choices=sorted(TEAM_TABLES), metavar="MART",
                        help="read and load only these marts")
    parser.add_argument("--warehouse", type=Path, default=None,
                        help="warehouse.duckdb path (default: SOCCER_DATA_WAREHOUSE, "
                             "SOCCER_DATA_ROOT, ~/soccer-data)")
    args = parser.parse_args(argv)
    path = args.warehouse or warehouse_path()
    print(f"Warehouse: {path}")
    frames = read_team_tables(path, args.only)
    for mart, frame in frames.items():
        print(f"{TEAM_TABLES[mart]}: {len(frame)} rows")
    if args.dry_run:
        print("Dry run: nothing written to BigQuery.")
        return 0
    from google.cloud import bigquery

    load(frames, bigquery.Client(project=GCP_PROJECT))
    print(f"Loaded {len(frames)} tables into {GCP_PROJECT}.{BQ_DATASET}.")
    return 0

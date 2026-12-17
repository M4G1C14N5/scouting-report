"""Load the soccer-data team-style marts into the Scouting Hub's BigQuery v2 tables.

    .venv\\Scripts\\python scripts\\load_team_tables.py --dry-run   # read and count only
    .venv\\Scripts\\python scripts\\load_team_tables.py             # WRITE_TRUNCATE the v2 tables

Needs duckdb (requirements-dev.txt) and, for the real load, gcloud ADC.
See src/teams_loader.py.
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.teams_loader import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())

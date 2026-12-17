"""Pure helpers for the Teams section: banners, formatting, label wording. No Streamlit."""

from __future__ import annotations

import math
from collections.abc import Iterable
from datetime import date

import pandas as pd

from src.soccer_data_loader import LEAGUES

NO_STATS_LEAGUES = {"USLC", "USL1", "MLSNP"}
LABEL_ORDER = ["Real threat", "Star-dependent", "Latent"]
EARLY_SEASON = 8
INJURY_NOTE = "Doesn't know who is injured or suspended."
_LIKELIHOOD = {"Real threat": "Likely threat", "Star-dependent": "Likely threat if he plays",
               "Latent": "Could become a threat", "No threat": "Unlikely threat"}


def _day(value) -> str:
    d = value if isinstance(value, date) else pd.Timestamp(value).date()
    return f"{d.day} {d.strftime('%b %Y')}"


def banners(ls_row: pd.Series, matches: int) -> list[str]:
    """Captions above a team page: data-through (only while the season has fixtures left),
    early season (under 8 matches), and always the injury note."""
    out = []
    if int(ls_row.get("fixtures_left") or 0) > 0:
        out.append(f"Data through {_day(ls_row['data_through'])}. "
                   "Matches after that are not in yet.")
    if matches < EARLY_SEASON:
        out.append(f"Early season: {matches} matches, so rankings still move a lot.")
    out.append(INJURY_NOTE)
    return out


def fmt_value(value: float, unit: str) -> str:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "n/a"
    if unit == "pct":
        return f"{value:.0f}%"
    if unit == "share":
        return f"{100 * value:.0f}%"
    if unit == "pm":
        return f"{value:.1f}"
    return f"{value:.2f}"


def _ordinal(n: int) -> str:
    suffix = "th" if n % 100 in (11, 12, 13) else {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return f"{n}{suffix}"


def rank_text(rank: int, teams: int) -> str:
    return f"{_ordinal(int(rank))} of {int(teams)}"


def likelihood(label: str) -> str:
    return _LIKELIHOOD[label]


def pct_text(pct: float) -> str:
    """A league percentile as an ordinal: 79.4 -> "79th"."""
    return _ordinal(int(round(float(pct))))


def _reliability(r: pd.Series) -> str:
    if pd.isna(r.get("consistency")):
        return ""
    parts = [f"Above league average in {100 * r['consistency']:.0f}% of matches"]
    good = (f"{r['vs_good_avg']:.2f} vs top-half teams, "
            if not pd.isna(r.get("vs_good_avg")) else "")
    if not pd.isna(r.get("overall_avg")):
        parts.append(f"{good}{r['overall_avg']:.2f} overall")
    return "; ".join(parts)


def threat_rows(threats: pd.DataFrame) -> pd.DataFrame:
    """Threat rows worth showing: Real threat, Star-dependent and Latent, in that order,
    the biggest mismatch first, with the likelihood wording, the screen badge, a
    reliability line and a one-line why."""
    rows = threats[threats["label"].isin(LABEL_ORDER)].copy()
    if rows.empty:
        return rows.assign(wording=[], badge=[], reliability=[], why=[])
    rows["_order"] = rows["label"].map({label: i for i, label in enumerate(LABEL_ORDER)})
    rows = rows.sort_values(["_order", "mismatch"], ascending=[True, False],
                            kind="stable").drop(columns="_order")
    rows["wording"] = rows["label"].map(likelihood)
    rows["badge"] = rows["tested"]
    rows["reliability"] = rows.apply(_reliability, axis=1)
    rows["why"] = [f"Weakness: {pct_text(w)} percentile. Punisher: {pct_text(p)} percentile at it."
                   for w, p in zip(rows["weak_pct"], rows["punish_pct"])]
    return rows.reset_index(drop=True)


def league_name(code: str) -> str:
    """The Players section's name for a soccer-data league code."""
    return LEAGUES.get(code, code)


def league_order(codes: Iterable[str]) -> list[str]:
    """League codes in the Players section's order (England first), unknown ones last."""
    known = list(LEAGUES)
    return sorted(set(codes), key=lambda c: (known.index(c) if c in known else len(known), c))

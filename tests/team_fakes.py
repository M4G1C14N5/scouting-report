"""Fake team-style tables for one league-season (ENG1 2025-2026, teams 1-3), with the
columns soccer-data's marts carry. patch(monkeypatch) replaces every reader in
src/teams_data.py, so views render without BigQuery or a warehouse.

Team 1 "Possession FC" (61% possession, 1st of 20), team 2 "Direct United" (low pass
accuracy, many offsides), team 3 "Middle Town". Team 1's weakness is exploited by team 2
(Real threat) and team 3 (Latent); team 1 punishes team 2 (Star-dependent) and team 3
(No threat). Team 1 has enough matches against team 2's style; team 2 has too few against
team 1's.
"""

from __future__ import annotations

import pandas as pd

from src import teams_data

LEAGUE = dict(league_id=39, season=2025, league_code="ENG1", season_label="2025-2026")
NAMES = {1: "Possession FC", 2: "Direct United", 3: "Middle Town"}


def league_seasons() -> pd.DataFrame:
    return pd.DataFrame([dict(
        **LEAGUE, season_kind="european", finished_fixtures=380, stats_share=1.0,
        xg_share=1.0, xg_full=True, events_share=1.0, goals_agree_share=1.0, has_events=True,
        side_ok=True, data_through=pd.Timestamp("2026-05-24").date(), fixtures_left=0,
        is_usable=True, is_shown=True)])


def measures() -> pd.DataFrame:
    return pd.DataFrame([
        ("possession_pct", "Possession", "Ball control", "pct", False, "", True, "style"),
        ("passes_pm", "Passes per match", "Ball control", "pm", False, "", True, "style"),
        ("offsides_pm", "Offsides per match", "Patient vs direct", "pm", True, "", True, "style"),
        ("xg_per_shot", "xG per shot", "Volume vs quality", "ratio", False, "xg", True, "style"),
        ("points_pm", "Points per match", "Outcomes", "pm", False, "", False, "outcome"),
    ], columns=["measure", "label", "grp", "unit", "proxy", "needs", "in_vector", "family"])


# value, rank (of 20) per team and measure; spans other than season shift values a little
_VALUES = {
    1: {"possession_pct": (61.0, 1), "passes_pm": (600.0, 1), "offsides_pm": (1.0, 18),
        "xg_per_shot": (0.13, 3), "points_pm": (2.1, 2)},
    2: {"possession_pct": (39.0, 20), "passes_pm": (300.0, 20), "offsides_pm": (4.0, 1),
        "xg_per_shot": (0.09, 17), "points_pm": (1.2, 12)},
    3: {"possession_pct": (50.0, 10), "passes_pm": (450.0, 10), "offsides_pm": (2.0, 9),
        "xg_per_shot": (0.11, 9), "points_pm": (1.4, 9)},
}
_SPANS = {"season": (38, 0.0), "coach": (38, 0.0), "home": (19, 1.0), "away": (19, -1.0),
          "last6": (6, 0.5)}


def profile() -> pd.DataFrame:
    rows = []
    for team_id, by_measure in _VALUES.items():
        for span, (matches, shift) in _SPANS.items():
            for measure, (value, rank) in by_measure.items():
                rows.append(dict(
                    **LEAGUE, team_id=team_id, team_name=NAMES[team_id], span=span,
                    matches=matches, coach_name=f"Coach {team_id}", coach_matches=38,
                    coach_mixed=False, main_formation="4-3-3" if team_id != 2 else "4-4-2",
                    formations_used=2, measure=measure, value=value + shift * value / 100,
                    league_pct=100.0 * (20 - rank) / 19, league_rank=rank, league_teams=20))
    return pd.DataFrame(rows)


def tags() -> pd.DataFrame:
    return pd.DataFrame([
        dict(**LEAGUE, team_id=1, team_name=NAMES[1], tag_id="possession",
             tag="Possession side", proxy=False, evidence="Possession 61%, 1st of 20",
             coach_mixed=False, added_on_review=False, review_source=None),
        dict(**LEAGUE, team_id=2, team_name=NAMES[2], tag_id="direct", tag="Direct",
             proxy=True,
             evidence="Offsides per match 4.0, 1st of 20; Pass accuracy 71%, 20th of 20",
             coach_mixed=False, added_on_review=False, review_source=None),
    ])


def neighbours() -> pd.DataFrame:
    dist = {(1, 3): 0.8, (1, 2): 1.9, (2, 3): 1.1}
    rows = []
    for team_id in NAMES:
        others = sorted((dist[tuple(sorted((team_id, o)))], o) for o in NAMES if o != team_id)
        for nearness, (d, other) in enumerate(others, start=1):
            rows.append(dict(**LEAGUE, team_id=team_id, team_name=NAMES[team_id],
                             other_team_id=other, other_team_name=NAMES[other], distance=d,
                             measures_used=19, nearness=nearness))
    return pd.DataFrame(rows)


def _threat(team_id, opponent_id, label, pairing_id, pairing_label, players, tested,
            mismatch):
    return dict(
        **LEAGUE, team_id=team_id, team_name=NAMES[team_id], opponent_id=opponent_id,
        opponent_name=NAMES[opponent_id], pairing_id=pairing_id, pairing_label=pairing_label,
        direction="danger", weak_pct=85.0, punish_pct=80.0, eff_pct=75.0,
        team_check=label != "No threat", capable_count=len(players),
        capable_players=", ".join(players), label=label, mismatch=mismatch,
        consistency=0.64, vs_good_avg=1.8, overall_avg=2.1, tested=tested,
        team_only=not players)


def threats() -> pd.DataFrame:
    return pd.DataFrame([
        _threat(1, 2, "Real threat", "left_back_dribbles",
                "Dribbles down their left back's side", ["A. Winger", "B. Runner"], "tested",
                0.82),
        _threat(1, 3, "Latent", "left_back_dribbles", "Dribbles down their left back's side",
                ["C. Wide"], "untested", 0.41),
        _threat(2, 1, "Star-dependent", "aerial_set_pieces", "Corners against a short side",
                ["D. Header"], "didn't hold up", 0.67),
        _threat(3, 1, "No threat", "aerial_set_pieces", "Corners against a short side", [],
                "untested", 0.10),
    ])


def vs_style() -> pd.DataFrame:
    return pd.DataFrame([
        dict(**LEAGUE, team_id=1, team_name=NAMES[1], opponent_id=2, opponent_name=NAMES[2],
             like_teams="Middle Town, Team Four, Team Five", matches=8, wins=6, draws=1,
             losses=1, goals_for=15, goals_against=6, xg_diff_pm=0.9, enough=True),
        dict(**LEAGUE, team_id=2, team_name=NAMES[2], opponent_id=1, opponent_name=NAMES[1],
             like_teams="Team Six", matches=2, wins=0, draws=1, losses=1, goals_for=1,
             goals_against=3, xg_diff_pm=-0.6, enough=False),
    ])


def fixtures() -> pd.DataFrame:
    games = [  # fixture_id, kickoff, opponent, home, finished, goals for/against
        (101, "2026-04-04 14:00", 2, True, True, 2, 1),
        (102, "2026-04-11 14:00", 3, False, True, 0, 0),
        (103, "2026-04-18 14:00", 2, False, True, 1, 2),
        (104, "2026-05-30 14:00", 3, True, False, None, None),
    ]
    rows = []
    for fid, kickoff, opp, home, done, gf, ga in games:
        result = None if not done else "W" if gf > ga else "D" if gf == ga else "L"
        rows.append(dict(
            fixture_id=fid, **LEAGUE, kickoff_utc=pd.Timestamp(kickoff, tz="UTC"), team_id=1,
            team_name=NAMES[1], opponent_id=opp, opponent_name=NAMES[opp], is_home=home,
            status="FT" if done else "NS", is_finished=done, goals_for=gf, goals_against=ga,
            result=result, date_stale=not done))
    return pd.DataFrame(rows)


def review() -> pd.DataFrame:
    return pd.DataFrame([
        dict(fixture_id=101, **LEAGUE, team_id=1, opponent_id=2,
             pairing_id="left_back_dribbles", pairing_label="Dribbles down their left back's side",
             label="Real threat", match_col="wide_dribbles_l", opp_value=5.0, opp_avg=3.2,
             happened=True),
        dict(fixture_id=101, **LEAGUE, team_id=1, opponent_id=2,
             pairing_id="aerial_set_pieces", pairing_label="Corners against a short side",
             label="Latent", match_col="corners", opp_value=3.0, opp_avg=4.5, happened=False),
    ])


def team_index() -> pd.DataFrame:
    rows = _where(profile(), span="season", measure="points_pm")
    rows["points"] = (rows["value"] * rows["matches"]).round().astype(int)
    return rows[["league_code", "season_label", "team_id", "team_name", "matches", "points",
                 "league_rank", "league_teams"]].sort_values("league_rank").reset_index(drop=True)


def lineup() -> pd.DataFrame:
    """Team 1's 4-3-3 (its keeper's place stays open); the other teams have no rows."""
    grids = [f"{r}:{c}" for r, n in ((2, 4), (3, 3), (4, 3)) for c in range(1, n + 1)]
    names = ["Left Back", "A. Stopper", "Virgil van Dijk", "Right Back", "M. One", "M. Two",
             "J. O&apos;Three", "Vinícius Júnior", "N. Nine", "B. Runner"]
    return pd.DataFrame([dict(
        **LEAGUE, team_id=1, grid=g, grid_row=int(g[0]), grid_col=int(g[2]), player_id=700 + i,
        player_name=name, starts_here=1 if i == 0 else 20, formation="4-3-3",
        formation_matches=24, second_formation="4-4-2", second_formation_matches=14,
        team_matches=38) for i, (g, name) in enumerate(zip(grids, names))])


def _where(frame: pd.DataFrame, **eq) -> pd.DataFrame:
    for column, value in eq.items():
        frame = frame[frame[column] == value]
    return frame.reset_index(drop=True)


def _one(frame: pd.DataFrame) -> pd.Series | None:
    return None if frame.empty else frame.iloc[0]


def patch(monkeypatch) -> None:
    """Replace every teams_data reader with these frames."""
    scope = lambda lc, sl: dict(league_code=lc, season_label=sl)  # noqa: E731
    readers = {
        "league_seasons": lambda: league_seasons(),
        "measures": lambda: measures(),
        "teams": lambda lc, sl: _where(profile(), **scope(lc, sl), span="season",
                                       measure="points_pm")[["team_id", "team_name"]]
        .sort_values("team_name").reset_index(drop=True),
        "team_index": lambda: team_index(),
        "profile": lambda lc, sl, t: _where(profile(), **scope(lc, sl), team_id=t),
        "tags": lambda lc, sl, t: _where(tags(), **scope(lc, sl), team_id=t),
        "neighbours": lambda lc, sl, t: _where(neighbours(), **scope(lc, sl), team_id=t)
        .sort_values("nearness").reset_index(drop=True),
        "threats_against": lambda lc, sl, t: _where(threats(), **scope(lc, sl), team_id=t),
        "threats_by": lambda lc, sl, t: _where(threats(), **scope(lc, sl), opponent_id=t),
        "vs_style": lambda lc, sl, t, o: _one(_where(vs_style(), **scope(lc, sl), team_id=t,
                                                     opponent_id=o)),
        "fixtures": lambda lc, sl, t: _where(fixtures(), **scope(lc, sl), team_id=t)
        .sort_values("kickoff_utc").reset_index(drop=True),
        "lineup": lambda lc, sl, t: _where(lineup(), **scope(lc, sl), team_id=t),
        "review": lambda f, t: _where(review(), fixture_id=f, team_id=t),
    }
    for name, fn in readers.items():
        monkeypatch.setattr(teams_data, name, fn)

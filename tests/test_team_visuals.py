"""src/ui/team_visuals.py: the pictures on a team's page (pure HTML, no Streamlit)."""

from __future__ import annotations

import re

import pandas as pd
import pytest

from src.ui import team_visuals as tv
from src.ui import theme
from tests import team_fakes


def _season_rows(**over) -> pd.DataFrame:
    """measure -> (value, league_pct, league_rank) of 20."""
    base = {"left_chance_share": (0.22, 53, 10), "centre_chance_share": (0.48, 0, 20),
            "right_chance_share": (0.30, 100, 1), "points_pm": (2.24, 100, 1),
            "goals_pm": (1.87, 95, 2), "goals_against_pm": (0.71, 0, 20),
            "possession_pct": (56.2, 84, 4), **over}
    return pd.DataFrame([dict(measure=m, value=v, league_pct=p, league_rank=r, league_teams=20)
                         for m, (v, p, r) in base.items()])


@pytest.mark.parametrize("name, short", [
    ("Bukayo Saka", "Saka"), ("Virgil van Dijk", "van Dijk"), ("E. van der Gouw", "van der Gouw"),
    ("Enzo Le Fée", "Le Fée"), ("Dayne St. Clair", "St. Clair"), ("Vinícius Júnior", "Vinícius Júnior"), ("Pedro Neto", "Pedro Neto"),
    ("Samuel Iling Junior", "Iling Junior"), ("D. O&apos;Shea", "O'Shea"), ("Rayan", "Rayan"), ("", "")])
def test_short_names(name, short):
    assert tv.short_name(name) == short


def test_headlines_word_conceded_as_lower_is_better():
    out = tv.headlines_html(_season_rows())
    assert "<b>0.71</b><small>fewest</small>" in out and "<b>2.24</b><small>1st</small>" in out
    out = tv.headlines_html(_season_rows(goals_against_pm=(1.42, 68.4, 7)))
    assert "<small>14th best</small>" in out


def test_spots_leave_room_for_every_line_and_keep_left_left():
    for formation in ("4-3-3", "4-2-3-1", "5-4-1", "3-4-2-1", "4-1-2-1-2"):
        lines = tv._lines(formation)
        assert sum(lines) == 11
        assert tv.spot(lines, 1, 1)[0] == 50
        for row, n in enumerate(lines, start=1):
            xs = [tv.spot(lines, row, c)[0] for c in range(1, n + 1)]
            assert xs == sorted(xs) and 8 < xs[0] and xs[-1] < 92
        assert tv.spot(lines, len(lines), 1)[1] > 25  # below the attack bands


def test_lineup_marks_only_the_side_that_stands_out():
    out = tv.lineup_html(team_fakes.lineup(), _season_rows())
    assert out.count("fl-tv-lane on") == 1
    assert '<div class="fl-tv-lane on"><b>30%</b><span>Right</span><small>most in the league' in out
    assert out.count("fl-tv-player ") == 10  # the keeper's place stays open
    assert 'data-tip="Left Back: 1 start here"' in out and "O&#x27;Three" in out
    # without sides (the league's side check failed) the pitch still draws
    bare = tv.lineup_html(team_fakes.lineup(), _season_rows().iloc[3:])
    assert "fl-tv-lane" not in bare and "bands" not in bare and "fl-tv-player" in bare


def test_lineup_needs_rows():
    assert tv.lineup_html(pd.DataFrame(), _season_rows()) == ""
    assert "Shape" in tv.words_html(team_fakes.tags().head(0), team_fakes.neighbours(), shape="4-3-3")


def test_season_bars_point_up_for_wins_and_down_for_losses():
    out = tv.season_html(team_fakes.fixtures())
    bars = re.findall(r'<i class="([wdl])" style="([^"]+)"></i></div>', out)
    assert [k for k, _ in bars] == ["w", "d", "l"]  # the unplayed match has no bar
    assert bars[0][1].startswith("bottom:") and bars[2][1].startswith("top:")
    assert "repeat(3," in out and "1 win " in out and "1 loss" in out
    assert tv.season_html(team_fakes.fixtures().iloc[3:]) == ""


def _threats(*rows) -> pd.DataFrame:
    base = team_fakes.threats().iloc[0].to_dict()
    return pd.DataFrame([{**base, **r} for r in rows])


def test_tested_weaknesses_get_rows_and_the_rest_one_line():
    out = tv.hurt_html(_threats(
        dict(pairing_id="corners", weak_pct=73.7, tested="tested"),
        dict(pairing_id="short_passing", weak_pct=78.9, tested="tested"),
        dict(pairing_id="late_goals", weak_pct=95.0, tested="didn't hold up"),
        dict(pairing_id="flank_left", weak_pct=90.0, tested="didn't hold up")), 20)
    assert out.count("fl-tv-weak\"") == 2
    assert out.index("Relies on short passing") < out.index("Gives away a lot of corners")
    assert "More than 15 of the other 19 teams." in out
    assert "concedes late, left side gets beaten. These didn&#x27;t predict" in out


def test_weaknesses_that_never_held_up_are_only_leads():
    out = tv.hurt_html(_threats(dict(pairing_id="late_goals", tested="didn't hold up")), 20)
    assert "No weakness stands out that held up when tested." in out
    assert "This didn&#x27;t predict results when tested, so treat it as a lead." in out


def test_opponents_are_capped_with_the_rest_in_the_detail():
    rows = [dict(opponent_id=i, opponent_name=f"Team {i}", mismatch=1 - i / 10) for i in range(1, 6)]
    out = tv.hurt_html(_threats(*rows), 20)
    assert out.count('class="fl-tv-opp"') == tv.SHOWN and "and 2 more" in out
    assert "See all 5 teams in detail" in out and "<td>Team 5</td>" in out


def test_a_weakness_nobody_can_use():
    out = tv.hurt_html(_threats(dict(label="No threat")), 20)
    assert "No team in the league is set up to use it." in out and "<details" not in out


def test_every_piece_is_one_line_and_escaped():
    bad = _threats(dict(opponent_name="<b>X</b>", pairing_id="new_one", pairing_label="<i>Y</i>"))
    parts = [tv.headlines_html(_season_rows()), tv.lineup_html(team_fakes.lineup(), _season_rows()),
             tv.season_html(team_fakes.fixtures()), tv.hurt_html(bad, 20),
             tv.words_html(team_fakes.tags(), team_fakes.neighbours())]
    assert all("\n" not in p for p in parts)
    assert "<b>X</b>" not in parts[3] and "<i>Y</i>" not in parts[3]


def test_crests_and_weak_colour_come_from_the_theme():
    assert theme.WEAK == theme.PCT_RAMP[0]
    assert f"background: {theme.LIGHT_CHIP}" in theme.CSS

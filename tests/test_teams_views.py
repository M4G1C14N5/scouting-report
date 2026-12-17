"""Teams views rendered with fake tables (AppTest.from_function; no BigQuery)."""

from __future__ import annotations

from streamlit.testing.v1 import AppTest

TIMEOUT = 60


def profile_script():
    import pytest

    from src.ui.views import teams_profile
    from tests import team_fakes

    mp = pytest.MonkeyPatch()
    team_fakes.patch(mp)
    teams_profile.render("ENG1", "2025-2026", 1)


def _text(at) -> str:
    return "\n".join([m.value for m in at.markdown] + [c.value for c in at.caption])


def _frame(at, column: str):
    """The first dataframe with this column (or index name)."""
    for df in at.dataframe:
        if column in df.value.columns or df.value.index.name == column:
            return df.value
    raise AssertionError(f"no dataframe with {column!r}")


def test_profile_shows_tags_with_evidence_plays_like_and_banners():
    at = AppTest.from_function(profile_script, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    text = _text(at)
    assert "Possession side" in text and "Possession 61%, 1st of 20" in text
    assert "Plays like" in text and "Middle Town, Direct United" in text
    assert "4-3-3 (2 formations used)" in text
    assert "Doesn't know who is injured or suspended." in text
    assert "Data through" not in text  # a complete season needs no data-through banner
    top = _frame(at, "League rank")
    assert list(top["Measure"]) == ["Possession", "Passes per match", "xG per shot"]
    assert list(top["League rank"]) == ["1st of 20", "1st of 20", "3rd of 20"]
    split = _frame(at, "Home")
    assert split.loc["Possession", "Home"] == "62%" and split.loc["Possession", "Away"] == "60%"
    assert split.index.name == "Measure"


def test_profile_beware_names_who_can_punish_each_weakness():
    at = AppTest.from_function(profile_script, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    text = _text(at)
    # the label is HTML-escaped on the page (back&#x27;s), so match the part before it
    assert "Dribbles down their left back" in text and "85th percentile" in text
    assert "Who can punish it" in text and ">tested<" in text
    who = _frame(at, "Their players")
    assert list(who["Opponent"]) == ["Direct United", "Middle Town"]
    assert list(who["Likelihood"]) == ["Likely threat", "Could become a threat"]
    assert who["Their players"].iloc[0] == "A. Winger, B. Runner"


def test_profile_lists_fixtures_with_stale_dates_marked():
    at = AppTest.from_function(profile_script, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    fx = _frame(at, "Result")
    assert list(fx["Result"])[:3] == ["W 2-1", "D 0-0", "L 1-2"]
    assert list(fx["Venue"]) == ["Home", "Away", "Away", "Home"]
    assert "date as of 24 May 2026, may have moved" in fx["Note"].iloc[3]


def matchup_script():
    import pytest
    import streamlit as st

    from src.ui.views import teams_matchup
    from tests import team_fakes

    mp = pytest.MonkeyPatch()
    team_fakes.patch(mp)
    teams_matchup.render("ENG1", "2025-2026", 1, 2, st.session_state.get("fx"))


def test_matchup_shows_danger_opportunity_and_style_record():
    at = AppTest.from_function(matchup_script, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    text = _text(at)
    assert "Danger" in text and "Opportunity" in text
    danger = _frame(at, "Their players")
    assert danger["Likelihood"].iloc[0] == "Likely threat"
    assert danger["Their players"].iloc[0] == "A. Winger, B. Runner"
    assert "Likely threat if he plays" in "\n".join(
        str(v) for d in at.dataframe for v in d.value.get("Likelihood", []))
    assert "6 wins, 1 draw, 1 loss" in text  # Possession FC against Direct United's style
    form = _frame(at, "Possession FC")
    assert "Direct United" in form.columns and form.index.name == "Last 6 matches"
    assert "Flags use the whole season's data" not in text  # no played match picked
    # view as the other side: Direct United has too few matches against team 1's style
    at.radio(key="teams_side").set_value("Direct United").run()
    assert "Too few matches against this style" in _text(at)


def test_matchup_reviews_a_played_match():
    at = AppTest.from_function(matchup_script, default_timeout=TIMEOUT)
    at.session_state["fx"] = 101
    at.run()
    assert not at.exception, at.exception
    review = _frame(at, "Happened")
    assert list(review["Happened"]) == ["Yes", "No"]  # the fakes review team 1's side only
    assert set(review["Exposed"]) == {"Possession FC"}
    assert "Flags use the whole season's data" in _text(at)


def proxy_script():
    import pytest

    from src.ui.views import teams_profile
    from tests import team_fakes

    mp = pytest.MonkeyPatch()
    team_fakes.patch(mp)
    teams_profile.render("ENG1", "2025-2026", 2)


def test_proxy_tags_carry_a_marker():
    at = AppTest.from_function(proxy_script, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    assert "Direct" in _text(at) and ">proxy<" in _text(at)


def no_stats_script():
    import pytest

    from src.ui.views import teams_profile
    from tests import team_fakes

    mp = pytest.MonkeyPatch()
    team_fakes.patch(mp)
    teams_profile.render("USLC", "2026", 1)


def test_league_without_match_stats_says_so():
    at = AppTest.from_function(no_stats_script, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    assert "No match stats for this league yet" in _text(at)


def no_threats_script():
    import pandas as pd
    import pytest

    from src import teams_data
    from src.ui.views import teams_beware
    from tests import team_fakes

    mp = pytest.MonkeyPatch()
    team_fakes.patch(mp)

    def missing(*_args):
        raise RuntimeError("team_threats_v2 not found")

    mp.setattr(teams_data, "threats_against", missing)
    teams_beware.render("ENG1", "2025-2026", 1)
    mp.setattr(teams_data, "threats_against", lambda *_a: pd.DataFrame())
    teams_beware.render("ENG1", "2025-2026", 1)


def test_beware_waits_for_the_threat_tables():
    at = AppTest.from_function(no_threats_script, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    assert _text(at).count("Threats arrive with the next data load") == 2


def test_profile_report_holds_the_page(monkeypatch):
    from src.ui.views import teams_profile
    from tests import team_fakes

    team_fakes.patch(monkeypatch)
    out = teams_profile.report_html("ENG1", "2025-2026", 1, notes="Press their left back")
    assert "<title>Possession FC, Premier League 2025-2026</title>" in out
    assert "Possession 61%, 1st of 20" in out and "Middle Town, Direct United" in out
    assert "Who can punish it" in out and "A. Winger, B. Runner" in out
    assert "Press their left back" in out
    assert "Data through 24 May 2026. Doesn&#x27;t know who is injured or suspended." in out


def test_matchup_report_holds_both_sides(monkeypatch):
    from src.ui.views import teams_matchup
    from tests import team_fakes

    team_fakes.patch(monkeypatch)
    out = teams_matchup.report_html("ENG1", "2025-2026", 1, 2, fixture_id=101)
    assert "Possession FC v Direct United" in out
    assert "<h2>Danger</h2>" in out and "<h2>Opportunity</h2>" in out
    assert "Likely threat if he plays" in out and "6 wins, 1 draw, 1 loss" in out
    assert "<h2>Did the dangers happen?" in out and "Flags use the whole season" in out


def notes_script():
    import pytest

    from src.ui.views import teams_profile
    from tests import team_fakes

    mp = pytest.MonkeyPatch()
    team_fakes.patch(mp)
    teams_profile.render("ENG1", "2025-2026", 1)


def test_notes_save_to_this_computer_only(tmp_path, monkeypatch):
    monkeypatch.setenv("SCOUTING_NOTES", "on")
    monkeypatch.setenv("SCOUTING_NOTES_DIR", str(tmp_path))
    at = AppTest.from_function(notes_script, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    at.text_area[0].input("Their left back struggles.").run()
    at.button(key="save_team_ENG1_2025-2026_1").click().run()
    assert (tmp_path / "ENG1" / "2025-2026" / "team_1.md").read_text(
        encoding="utf-8") == "Their left back struggles."
    assert any(b.proto.label == "Export report" for b in at.get("download_button"))


def test_notes_hidden_without_the_switch(monkeypatch):
    monkeypatch.delenv("SCOUTING_NOTES", raising=False)
    at = AppTest.from_function(notes_script, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    assert len(at.text_area) == 0
    assert any(b.proto.label == "Export report" for b in at.get("download_button"))

"""Smoke tests: the whole app renders with the data layer stubbed (no BigQuery)."""

from __future__ import annotations

import html
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from src.ui import data
from tests import fakes

ROOT = Path(__file__).resolve().parents[1]
APP = str(ROOT / "app.py")
TIMEOUT = 60


@pytest.fixture
def stub_data(monkeypatch):
    monkeypatch.setattr(data, "get_bq_client", lambda: object())
    monkeypatch.setattr(data, "load_player_index", lambda _bq: fakes.player_index())
    monkeypatch.setattr(data, "player_stats",
                        lambda _bq, player, season: fakes.player_stats(player, season))
    monkeypatch.setattr(data, "position_pool",
                        lambda _bq, group, season, paired=False: fakes.position_pool(group, season))
    monkeypatch.setattr(data, "similar_players",
                        lambda _bq, player, season, group, mode=None: fakes.similar_players(
                            player, season, group))
    photos = []
    monkeypatch.setattr(data, "player_photo",
                        lambda _bq, player, born: photos.append((player, born)) or "https://img/newer.png")
    return photos


def _app() -> AppTest:
    at = AppTest.from_file(APP, default_timeout=TIMEOUT).run()
    assert not at.exception, at.exception
    return at


def _select(at: AppTest, player: str) -> AppTest:
    at.selectbox(key="player_pick").set_value(player).run()
    assert not at.exception, at.exception
    return at


def _markdown(at) -> str:
    return "\n".join(m.value for m in at.markdown)


def _captions(at) -> str:
    return "\n".join(c.value for c in at.caption)


def test_no_selection_shows_hero_onboarding_and_footer(stub_data):
    at = _app()
    md = _markdown(at)
    assert "Scouting <em>Hub</em>" in md
    assert "19 leagues · FBref 2017/18 to 2023/24 · 2024 to 2026 from API-Football, Understat and ASA" in md
    assert 'class="fl-hero-meta">BigQuery<' in md
    assert "Set the scope" in md and "Find a player" in md and "Read the profile" in md
    assert at.button(key="try_example").label == "Try an example: Mohamed Salah"
    assert "Thomas Tsangou and Ajaiah Darlington" in md
    assert "FBref → GCS → BigQuery" in md
    data_credit = md.split("<strong>Data</strong>", 1)[1].split("</div>", 1)[0]
    for source in ("FBref (Big 5, 2017/18 to 2023/24)", "API-Football", "Understat",
                   "American Soccer Analysis"):
        assert source in data_credit, source
    assert "19 leagues" in md.split('class="fl-brand-sub">', 1)[1].split("<", 1)[0]
    assert "—" not in md and "–" not in md  # no em or en dashes in the page copy
    assert not at.tabs
    assert "11 players in 2023/24. The search covers every season." in " ".join(
        c.value for c in at.sidebar.caption)
    assert at.selectbox(key="player_pick").value is None  # nobody auto-selected
    assert at.selectbox(key="f_season").value == fakes.LATEST  # sidebar defaults to the latest season


def _index_with_new_seasons():
    import pandas as pd

    extra = pd.DataFrame(
        [("Mohamed Salah", "2025-2026", "Liverpool", "Premier League", "FW", "ATT", 2148,
          "API-Football + Understat"),
         ("Mohamed Salah", "2024-2025", "Liverpool", "Premier League", "FW", "ATT", 3371,
          "API-Football + Understat"),
         ("US Striker", "2026", "Greenville Triumph", "USL League One", "FW", "ATT", 2400,
          "American Soccer Analysis")],
        columns=fakes.INDEX_COLUMNS)
    return pd.concat([fakes.player_index(), extra], ignore_index=True)


def test_sidebar_opens_on_the_newest_european_season(stub_data, monkeypatch):
    monkeypatch.setattr(data, "load_player_index", lambda _bq: _index_with_new_seasons())
    at = _app()
    season = at.selectbox(key="f_season")
    assert season.options[:4] == ["All", "2026 (US)", "2025/26", "2024/25"]  # newest first
    assert season.value == "2025-2026"  # not "2026", which holds only US leagues
    assert at.button(key="try_example").label == "Try an example: Mohamed Salah"


def test_season_switch_lists_every_season_newest_first(stub_data, monkeypatch):
    monkeypatch.setattr(data, "load_player_index", lambda _bq: _index_with_new_seasons())
    at = _app()
    at.selectbox(key="f_season").set_value("All").run()
    at.selectbox(key="player_pick").set_value("Mohamed Salah").run()
    switch = at.selectbox(key="season_switch")
    assert switch.options == ["2025/26", "2024/25", "2023/24", "2022/23"]
    assert switch.value == "2025-2026"


def test_example_button_opens_a_profile(stub_data):
    at = _app()
    at.button(key="try_example").click().run()
    assert not at.exception
    assert at.session_state["player_pick"] == "Mohamed Salah"
    assert [t.label for t in at.tabs] == ["Profile", "Stats", "Similar players"]


def test_outfield_player_renders_every_tab(stub_data):
    at = _select(_app(), "Mohamed Salah")
    md = _markdown(at)
    assert "Forward" in md and "xAG" in md
    assert "Ranked against 2 forwards in Premier League 2023/24 with 450+ minutes" in _captions(at)
    assert len(at.get("plotly_chart")) == 4  # profile cards with FBref stats
    assert md.count('class="fl-stat-card"') == 7 and len(at.dataframe) == 1  # stat cards + similar table
    assert not at.error


def test_goalkeeper_renders_every_tab(stub_data):
    at = _select(_app(), "Alisson")
    md = _markdown(at)
    assert "Goalkeeper" in md and "Save %" in md and "Saves / 90" in md
    assert "Ranked against 2 goalkeepers in Premier League 2023/24 with 450+ minutes" in _captions(at)
    assert len(at.get("plotly_chart")) == 1
    assert md.count('class="fl-stat-card"') == 2 and len(at.dataframe) == 1  # stat cards + similar table
    assert not at.error


def test_season_switcher_defaults_to_latest_and_sticks(stub_data):
    at = _app()
    at.selectbox(key="f_season").set_value("All").run()
    at = _select(at, "Mohamed Salah")
    assert at.selectbox(key="season_switch").value == fakes.LATEST
    at.selectbox(key="season_switch").set_value(fakes.PREVIOUS).run()
    assert not at.exception
    assert "Ranked against 1 forward in Premier League 2022/23 with 450+ minutes" in _captions(at)
    at.slider(key="top_n").set_value(5).run()  # any rerun keeps the chosen season
    assert at.selectbox(key="season_switch").value == fakes.PREVIOUS


def test_low_minutes_player_gets_empty_states(stub_data):
    md = _markdown(_select(_app(), "Bench Striker"))
    # theme helpers html-escape their text (isn&#x27;t), so unescape before matching prose
    assert "isn't in the percentile pool" in html.unescape(md)
    assert "below the 450-minute threshold" in md


def test_a_season_without_the_league_still_searches_its_other_seasons(stub_data):
    at = _app()
    at.selectbox(key="f_season").set_value(fakes.PREVIOUS).run()
    at.selectbox(key="f_league").set_value("Bundesliga").run()
    assert not at.exception
    assert "No players match these filters" not in _markdown(at)
    assert "0 players in 2022/23" in " ".join(c.value for c in at.sidebar.caption)
    assert any(o.startswith("Gregor Kobel") for o in at.selectbox(key="player_pick").options)
    assert "Thomas Tsangou" in _markdown(at)


def test_search_lists_players_from_other_seasons_and_opens_their_best_season(stub_data):
    at = _app()
    at.selectbox(key="f_season").set_value(fakes.PREVIOUS).run()  # Kobel only has 2023/24
    at = _select(at, "Gregor Kobel")
    md = _markdown(at)
    assert "Gregor Kobel" in md and ">2023/24<" in md and not at.error  # opened in his season


def test_club_resets_when_league_changes(stub_data):
    at = _app()
    at.selectbox(key="f_club").set_value("Sevilla").run()
    at.selectbox(key="f_league").set_value("Bundesliga").run()
    assert not at.exception
    assert at.selectbox(key="f_club").value == "All clubs"


def test_player_cleared_when_league_filter_excludes_them(stub_data):
    at = _select(_app(), "Mohamed Salah")
    at.selectbox(key="f_league").set_value("Bundesliga").run()
    assert not at.exception
    assert at.session_state["player_pick"] is None
    assert not at.tabs
    assert "Find a player" in _markdown(at)  # onboarding shows, not a stale profile


def test_season_switch_recovers_when_season_filter_narrows(stub_data):
    at = _app()
    at.selectbox(key="f_season").set_value("All").run()
    at = _select(at, "Mohamed Salah")
    at.selectbox(key="season_switch").set_value(fakes.PREVIOUS).run()
    assert not at.exception
    at.selectbox(key="f_season").set_value(fakes.LATEST).run()
    assert not at.exception
    assert at.session_state["player_pick"] == "Mohamed Salah"
    assert at.session_state["season_switch"] == fakes.LATEST  # follows the new sidebar season
    assert "Ranked against 2 forwards in Premier League 2023/24 with 450+ minutes" in _captions(at)  # only 2023/24 is in view


def test_view_profile_switches_player(stub_data):
    at = _select(_app(), "Mohamed Salah")
    at.session_state["similar_table"] = {"selection": {"rows": [0], "columns": []}}
    at.run()
    at.button(key="view_profile").click().run()
    assert not at.exception
    assert at.session_state["player_pick"] == "Erling Haaland"
    assert 'class="fl-name">Erling Haaland<' in _markdown(at)


def test_bigquery_failure_shows_a_readable_error(stub_data, monkeypatch):
    def boom(_bq):
        raise RuntimeError("no credentials")

    monkeypatch.setattr(data, "load_player_index", boom)
    at = _app()
    assert at.error[0].value.startswith("Couldn't load the player list from BigQuery")
    assert "Thomas Tsangou" in _markdown(at)


def test_section_picker_defaults_to_players(stub_data):
    at = _app()
    section = at.selectbox(key="section")
    assert section.options == ["Players", "Teams"] and section.value == "Players"
    assert at.selectbox(key="player_pick").value is None  # the Players page as before


def test_teams_section_opens_the_first_team(stub_data, monkeypatch):
    from tests import team_fakes

    team_fakes.patch(monkeypatch)
    at = _app()
    at.selectbox(key="section").set_value("Teams").run()
    assert not at.exception, at.exception
    assert at.selectbox(key="teams_league").value == "ENG1"
    assert at.selectbox(key="teams_season").value == "2025-2026"
    assert at.selectbox(key="teams_team").value == "Direct United"  # first by name
    assert "Direct" in _markdown(at) and "Doesn't know who is injured" in _captions(at)
    at.selectbox(key="teams_team").set_value("Possession FC").run()
    assert "Possession 61%, 1st of 20" in _markdown(at)


def test_a_fixture_row_opens_the_matchup_and_back(stub_data, monkeypatch):
    from tests import team_fakes

    team_fakes.patch(monkeypatch)
    at = _app()
    at.selectbox(key="section").set_value("Teams").run()
    at.selectbox(key="teams_team").set_value("Possession FC").run()
    at.selectbox(key="teams_opponent").set_value("Direct United").run()  # the sidebar way
    assert not at.exception, at.exception
    md = _markdown(at)
    assert "Matchup: Possession FC v Direct United" in md
    at.button(key="teams_back").click().run()
    assert at.selectbox(key="teams_opponent").value == "No matchup"
    assert "Possession 61%, 1st of 20" in _markdown(at)


def test_teams_storage_failure_shows_a_readable_error(stub_data, monkeypatch):
    from src import teams_data

    def boom():
        raise RuntimeError("team_style_league_seasons_v2 not found")

    monkeypatch.setattr(teams_data, "league_seasons", boom)
    at = _app()
    at.selectbox(key="section").set_value("Teams").run()
    assert at.error[0].value == "Couldn't load the team tables."


def test_no_deprecated_use_container_width():
    files = [ROOT / "app.py", *(ROOT / "src" / "ui").rglob("*.py")]
    offenders = [str(f) for f in files if "use_container_width" in f.read_text(encoding="utf-8")]
    assert not offenders


def test_fbref_season_borrows_the_newer_seasons_photo(stub_data):
    at = _select(_app(), "Mohamed Salah")
    assert 'src="https://img/newer.png"' in _markdown(at)
    assert stub_data and stub_data[0][0] == "Mohamed Salah"


def test_photo_lookup_failure_falls_back_to_initials(stub_data, monkeypatch):
    def boom(*_args):
        raise RuntimeError("no BigQuery")
    monkeypatch.setattr(data, "player_photo", boom)
    at = _select(_app(), "Mohamed Salah")
    md = _markdown(at)
    assert ">MS</span>" in md and "<img src" not in md and not at.error

"""src/ui/teams.py: banners, formatting and label wording (pure helpers)."""

from __future__ import annotations

from datetime import date

import pandas as pd

from src.ui import teams


def test_banners_always_warn_about_injuries_and_show_data_through():
    row = pd.Series({"data_through": "2026-11-25", "fixtures_left": 25})
    out = teams.banners(row, matches=13)
    assert "Data through 25 Nov 2026" in out[0]
    assert any("Doesn't know who is injured or suspended" in b for b in out)
    assert not any("Early season" in b for b in out)


def test_early_season_under_eight_matches_and_no_data_through_when_complete():
    row = pd.Series({"data_through": date(2026, 5, 24), "fixtures_left": 0})
    out = teams.banners(row, matches=7)
    assert any("Early season" in b for b in out)
    assert not any("Data through" in b for b in out)


def test_value_formats_and_ranks():
    assert teams.fmt_value(61.04, "pct") == "61%"
    assert teams.fmt_value(0.284, "share") == "28%"
    assert teams.fmt_value(2.94, "pm") == "2.9"
    assert teams.fmt_value(0.137, "ratio") == "0.14"
    assert teams.fmt_value(float("nan"), "pm") == "n/a"
    assert teams.rank_text(3, 20) == "3rd of 20"
    assert teams.rank_text(12, 20) == "12th of 20"
    assert teams.rank_text(22, 24) == "22nd of 24"


def test_labels_are_likelihoods():
    assert teams.likelihood("Real threat") == "Likely threat"
    assert teams.likelihood("Star-dependent") == "Likely threat if he plays"
    assert teams.likelihood("Latent") == "Could become a threat"


def test_threat_rows_order_and_wording():
    df = pd.DataFrame([
        dict(label="Latent", mismatch=30, tested="tested", consistency=0.5, vs_good_avg=1.0,
             overall_avg=1.2, pairing_label="x", weak_pct=70.0, punish_pct=40.0),
        dict(label="No threat", mismatch=50, tested="tested", consistency=None,
             vs_good_avg=None, overall_avg=None, pairing_label="y", weak_pct=70.0,
             punish_pct=80.0),
        dict(label="Real threat", mismatch=10, tested="didn't hold up", consistency=0.64,
             vs_good_avg=1.8, overall_avg=2.1, pairing_label="z", weak_pct=66.0,
             punish_pct=44.0),
        dict(label="Real threat", mismatch=20, tested="tested", consistency=0.7,
             vs_good_avg=None, overall_avg=2.0, pairing_label="w", weak_pct=90.0,
             punish_pct=30.0),
    ])
    out = teams.threat_rows(df)
    assert list(out["label"]) == ["Real threat", "Real threat", "Latent"]
    assert list(out["pairing_label"]) == ["w", "z", "x"]  # higher mismatch first
    assert out.iloc[0]["wording"] == "Likely threat"
    assert out.iloc[1]["reliability"] == (
        "Above league average in 64% of matches; 1.80 vs top-half teams, 2.10 overall")
    assert out.iloc[0]["reliability"] == "Above league average in 70% of matches; 2.00 overall"
    assert out.iloc[1]["badge"] == "didn't hold up"
    assert out.iloc[1]["why"] == "Weakness: 66th percentile. Punisher: 44th percentile at it."
    assert teams.threat_rows(df.iloc[:0]).empty


def test_percentile_text():
    assert teams.pct_text(79.4) == "79th"
    assert teams.pct_text(100.0) == "100th"
    assert teams.pct_text(0.6) == "1st"


def test_report_is_self_contained_and_escapes():
    from src.ui.views import teams_export

    html_text = teams_export.report_html(
        "Arsenal <2025-26>", [("Style", "<ul><li>Possession side</li></ul>")],
        "My note & more", footer="Data through 24 May 2026. Doesn't know who is injured.")
    assert html_text.startswith("<!DOCTYPE html>")
    assert "http://" not in html_text and "https://" not in html_text
    assert "Arsenal &lt;2025-26&gt;" in html_text and "My note &amp; more" in html_text
    assert "<ul><li>Possession side</li></ul>" in html_text  # section bodies are pre-built
    assert "@media print" in html_text
    assert "Data through 24 May 2026." in html_text


def test_report_pieces_escape_the_data():
    from src.ui.views import teams_export

    tags = pd.DataFrame({"tag": ["A <b>"], "evidence": ["x & y"], "proxy": [True]})
    out = teams_export.tags_html(tags)
    assert "A &lt;b&gt;" in out and "x &amp; y" in out and "(proxy)" in out
    table = teams_export.table_html(pd.DataFrame({"Team": ["<script>"]}))
    assert "&lt;script&gt;" in table and "<script>" not in table
    assert teams_export.slug("Arsenal v Burnley, 2025-2026") == "arsenal-v-burnley-2025-2026"


def test_notes_off_by_default_and_saved_under_the_notes_dir(tmp_path, monkeypatch):
    from src.ui.views import teams_notes

    monkeypatch.delenv("SCOUTING_NOTES", raising=False)
    assert not teams_notes.enabled()
    monkeypatch.setenv("SCOUTING_NOTES", "On")
    assert teams_notes.enabled()
    monkeypatch.setenv("SCOUTING_NOTES_DIR", str(tmp_path))
    p = teams_notes.path("team", "ENG1", "2025-2026", 42)
    assert p == tmp_path / "ENG1" / "2025-2026" / "team_42.md"


def test_league_names_follow_the_players_section():
    assert teams.league_name("ENG1") == "Premier League"
    assert teams.league_name("XYZ9") == "XYZ9"
    assert teams.league_order(["SCO1", "ENG2", "ENG1", "ENG1"]) == ["ENG1", "ENG2", "SCO1"]

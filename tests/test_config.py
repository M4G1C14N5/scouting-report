"""Theme config, Docker image, requirements and repo hygiene."""

from __future__ import annotations

import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _config() -> dict:
    return tomllib.loads((ROOT / ".streamlit" / "config.toml").read_text(encoding="utf-8"))


def test_theme_mirrors_dim_slate_tokens():
    cfg = _config()
    theme = cfg["theme"]
    assert theme["base"] == "dark"
    assert theme["primaryColor"] == "#5ccf8c"
    assert theme["backgroundColor"] == "#1a1f26"
    assert theme["secondaryBackgroundColor"] == "#2a313b"
    assert theme["textColor"] == "#eef1f4"
    assert theme["borderColor"] == "#323a45"
    assert theme["baseRadius"] == "10px"
    assert theme["buttonRadius"] == "10px"
    assert theme["dataframeHeaderBackgroundColor"] == "#2a313b"
    assert theme["dataframeBorderColor"] == "#323a45"
    assert theme["sidebar"]["backgroundColor"] == "#222831"


def test_theme_fonts_are_inter_and_barlow_condensed():
    theme = _config()["theme"]
    for key, family in (("font", "Inter"), ("headingFont", "Barlow Condensed")):
        name, url = theme[key].split(":", 1)
        assert name == family
        assert url.startswith("https://fonts.googleapis.com/css2?family=")
        assert url.count("family=") == 1  # Streamlit rejects multi-font URLs


def test_dockerfile_ships_the_streamlit_config():
    assert "COPY .streamlit/ ./.streamlit/" in (ROOT / "Dockerfile").read_text(encoding="utf-8")


def test_requirements_add_plotly_and_dev_pytest():
    reqs = (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines()
    dev = (ROOT / "requirements-dev.txt").read_text(encoding="utf-8").splitlines()
    assert "plotly>=6.0" in reqs
    assert "streamlit>=1.56" in reqs
    assert "streamlit" not in reqs  # the unpinned line is replaced
    assert dev[0] == "-r requirements.txt"
    assert "pytest>=8.3" in dev


def test_editor_temp_files_are_gone():
    assert not list((ROOT / "src").glob("similarity.py.tmp.*"))

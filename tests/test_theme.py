from __future__ import annotations

import contextlib
import re
import tomllib
from pathlib import Path

from src.ui import stats, theme

ROOT = Path(__file__).resolve().parents[1]


def test_tokens_are_dim_slate_verbatim():
    assert (theme.PAGE, theme.SURFACE, theme.SURFACE_2, theme.BORDER) == \
        ("#1a1f26", "#222831", "#2a313b", "#323a45")
    assert (theme.INK, theme.INK_2, theme.MUTED) == ("#eef1f4", "#bcc4cd", "#8f98a3")
    assert theme.GRID == "rgba(238,241,244,0.07)"
    assert (theme.ACCENT, theme.ACCENT_2, theme.RULE, theme.PLAYER, theme.COMPARE) == \
        ("#5ccf8c", "#3fb8c9", "#c9cfd4", "#5aa82c", "#7c7cf2")
    assert theme.PCT_RAMP == ("#e3b26a", "#8a949e", "#3a8f62", "#5ccf8c")
    assert theme.RADIUS == "10px"


def _hex_rgb(hex_colour: str) -> str:
    return ",".join(str(int(hex_colour[i:i + 2], 16)) for i in (1, 3, 5))


def test_rgb_tints_match_their_hex_tokens():
    assert theme.ACCENT_RGB == _hex_rgb(theme.ACCENT)
    assert theme.ACCENT_2_RGB == _hex_rgb(theme.ACCENT_2)


def _rule(selector: str) -> str:
    """The body of the first CSS rule that starts with `selector`."""
    start = theme.CSS.index(selector + " {")
    return theme.CSS[start:theme.CSS.index("}", start)]


def test_green_accent_carries_the_structure():
    # section bars, avatar ring, position chip, step numbers
    assert theme.ACCENT in _rule(".fl-card-title::before")
    assert theme.ACCENT in _rule(".fl-avatar")
    assert theme.ACCENT in _rule(".fl-chip-accent")
    assert theme.ACCENT in _rule(".fl-step-num")


def test_page_is_flat_and_panels_carry_no_outline():
    assert _rule(".stApp").strip() == f".stApp {{ background: {theme.PAGE};"
    assert f"border: 1px solid {theme.SURFACE}" in _rule(".fl-card")
    for selector in (".fl-kpi", ".fl-stat-card"):
        assert "border:" not in _rule(selector) and "border-left" not in _rule(selector)


def test_top_bar_centres_the_page_links_on_desktop_only():
    css = theme.CSS
    start = css.index("@media (min-width: 641px)")
    block = css[start:css.index("@media (max-width: 640px)")]
    assert ".rc-overflow" in block and "justify-content: center" in block
    assert f"padding-right: {theme.LOGO_GUTTER}" in block


def test_page_links_are_sized_to_the_logo():
    assert "height: 38px" in _rule(".stApp header .rc-overflow a")
    assert "height: 44px" in _rule(".stApp .stSidebar li a")  # a comfortable tap on a phone
    assert "font-size: 17px" in _rule(".stApp header .rc-overflow a *, .stApp .stSidebar li a *")


def test_streamlit_config_mirrors_the_tokens():
    cfg = tomllib.loads((ROOT / ".streamlit" / "config.toml").read_text(encoding="utf-8"))["theme"]
    assert cfg["primaryColor"] == theme.ACCENT
    assert cfg["linkColor"] == theme.RULE
    assert cfg["backgroundColor"] == theme.PAGE
    assert cfg["secondaryBackgroundColor"] == theme.SURFACE_2
    assert cfg["textColor"] == theme.INK
    assert cfg["borderColor"] == theme.BORDER
    assert cfg["baseRadius"] == theme.RADIUS
    assert cfg["sidebar"]["backgroundColor"] == theme.SURFACE


def test_css_avoids_testids_and_leaves_alerts_native():
    assert "data-testid" not in theme.CSS
    assert "stAlert" not in theme.CSS
    assert "progressbar" not in theme.CSS


def test_css_loads_fonts_and_styles_keyed_cards():
    assert f"@import url('{theme.FONTS_URL}')" in theme.CSS
    assert "Barlow+Condensed" in theme.FONTS_URL and "family=Inter" in theme.FONTS_URL
    assert '.stApp [class*="st-key-card"]' in theme.CSS
    assert "Barlow Condensed" in theme.FONT_DISPLAY and "Inter" in theme.FONT_BODY


def test_kpi_markup():
    html = theme.kpi("Goals", "19", sub="in 31 games")
    assert '<div class="fl-kpi-label">Goals</div>' in html
    assert '<div class="fl-kpi-value">19</div>' in html
    assert '<div class="fl-kpi-sub">in 31 games</div>' in html
    assert "fl-tip" not in html
    assert 'class="fl-tip"' in theme.kpi("xG", "1.0", help="Expected goals")


def test_kpi_row_is_one_grid():
    row = theme.kpi_row_html([theme.kpi("A", "1"), theme.kpi("B", "2")])
    assert row.startswith('<div class="fl-kpi-row">') and row.count('class="fl-kpi"') == 2


def test_text_is_escaped():
    assert "&lt;b&gt;" in theme.chip("<b>")
    assert "A &amp; B" in theme.card_title_html("A & B")
    assert "O&#x27;Brien" in theme.identity_html("O'Brien", [])
    assert 'data-tip="a &quot;b&quot;"' in theme.tip('a "b"')


def test_chip_variants():
    assert theme.chip("Liverpool") == '<span class="fl-chip">Liverpool</span>'
    assert theme.chip("Forward", accent=True) == '<span class="fl-chip fl-chip-accent">Forward</span>'


def test_avatar_and_identity_with_a_meta_line():
    assert ">MS</span>" in theme.avatar_html("Mohamed Salah")
    ident = theme.identity_html("Mohamed Salah", [theme.chip("Forward")], meta=["Liverpool", "Age 33"])
    assert "fl-name" in ident and "Mohamed Salah" in ident and "Forward" in ident
    assert ('<div class="fl-meta"><span class="fl-fact">Liverpool</span><span class="fl-dot"> · </span>'
            '<span class="fl-fact">Age 33</span></div>') in ident
    assert "fl-meta" not in theme.identity_html("A B", [])


def test_steps_empty_state_footer_and_labels():
    steps = theme.steps_html([("One", "a"), ("Two", "b"), ("Three", "c")])
    assert ">01<" in steps and ">03<" in steps and "Three" in steps
    empty = theme.empty_state_html("Nothing here", "Try again")
    assert "fl-empty-title" in empty and "Try again" in empty
    footer = theme.footer_html([("Data", "FBref"), ("Built by", "Thomas Tsangou and Ajaiah Darlington")])
    assert "<strong>Built by</strong> Thomas Tsangou and Ajaiah Darlington" in footer
    assert "fl-label" in theme.section_label_html("Season")


def test_every_html_helper_is_a_single_line():
    outputs = [
        theme.kpi("A", "1", "s", "h"), theme.kpi_row_html([theme.kpi("A", "1")]),
        theme.card_html("T", "<p>x</p>", "h"), theme.identity_html("A B", [theme.chip("c")]),
        theme.meta_html_line(["a", "b"]), theme.section_label_html("x"),
        theme.steps_html([("a", "b")]), theme.empty_state_html("a", "b"),
        theme.footer_html([("a", "b")]), theme.avatar_html("A B"), theme.band_key_html("n"),
    ]
    for html in outputs:
        assert "\n" not in html


def test_band_key_stacks_four_bands_best_first_with_bar_colours():
    key = theme.band_key_html("Counting stats are ranked per 90 minutes.")
    assert "\n" not in key and key.startswith('<div class="fl-band-key">')
    rows = re.findall(r'<div class="fl-band-row"><span class="fl-band-swatch" style="background:(#[0-9a-f]{6})">'
                      r'</span><span class="fl-band-label">([^<]+)</span>'
                      r'<span class="fl-band-range">([^<]+)</span></div>', key)
    assert rows == [
        (theme.PCT_RAMP[3], "Elite", "75th+"),
        (theme.PCT_RAMP[2], "Above avg", "50th-74th"),
        (theme.PCT_RAMP[1], "Below avg", "25th-49th"),
        (theme.PCT_RAMP[0], "Poor", "under 25th"),
    ]
    assert [label for _, label, _ in rows] == list(reversed(stats.BAND_LABELS))
    assert key.endswith('<div class="fl-band-note">Counting stats are ranked per 90 minutes.</div></div>')
    assert "fl-band-note" not in theme.band_key_html()
    assert "a &amp; b" in theme.band_key_html("a & b")


def test_band_key_css_is_caption_sized_and_muted():
    assert theme.MUTED in _rule(".fl-band-key") and "font-size: .78rem" in _rule(".fl-band-key")
    assert theme.INK_2 in _rule(".fl-band-label")
    assert theme.MUTED in _rule(".fl-band-note")
    assert "border-radius: 3px" in _rule(".fl-band-swatch")


class _FakeSt:
    """Records the calls error_box makes on streamlit."""

    def __init__(self):
        self.calls = []

    def error(self, message):
        self.calls.append(("error", message))

    def expander(self, label):
        self.calls.append(("expander", label))
        return contextlib.nullcontext()

    def code(self, text, language=None):
        self.calls.append(("code", text))


def test_error_box_hides_exception_text_by_default(monkeypatch):
    monkeypatch.delenv("PROFILER_DEBUG", raising=False)
    st = _FakeSt()
    theme.error_box(st, "Couldn't load.", RuntimeError("SELECT secret FROM sa@proj.iam"))
    assert st.calls == [("error", "Couldn't load.")]


def test_error_box_shows_details_only_when_debugging(monkeypatch):
    monkeypatch.setenv("PROFILER_DEBUG", "1")
    st = _FakeSt()
    theme.error_box(st, "Couldn't load.", RuntimeError("boom"))
    assert ("expander", "Error details") in st.calls and ("code", "RuntimeError: boom") in st.calls
    monkeypatch.setenv("PROFILER_DEBUG", "0")
    off = _FakeSt()
    theme.error_box(off, "Couldn't load.", RuntimeError("boom"))
    assert off.calls == [("error", "Couldn't load.")]

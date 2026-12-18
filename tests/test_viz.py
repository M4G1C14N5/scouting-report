from __future__ import annotations

import pytest

from src.ui import theme, viz

ROWS = [("A", 10.0, "1"), ("B", 30.0, "2"), ("C", 60.0, "3"), ("D", 90.0, "4")]


def test_layout_is_transparent_inter_and_fixed():
    layout = viz._layout()
    assert layout["paper_bgcolor"] == "rgba(0,0,0,0)" and layout["plot_bgcolor"] == "rgba(0,0,0,0)"
    assert "Inter" in layout["font"]["family"]
    assert layout["xaxis"]["fixedrange"] and layout["yaxis"]["fixedrange"]
    assert layout["xaxis"]["gridcolor"] == theme.GRID
    assert layout["dragmode"] is False
    assert viz.PLOTLY_CONFIG == {"displayModeBar": False}


def test_percentile_bars_colour_each_bar_by_band():
    fig = viz.percentile_bars(ROWS)
    assert list(fig.data[0].marker.color) == list(theme.PCT_RAMP)


def test_percentile_bars_label_value_percentile_and_band_as_text():
    fig = viz.percentile_bars(ROWS)
    band = "<span style='color:" + theme.MUTED + "'>{}</span>"
    value = "<span style='font-weight:600'>{}</span>"
    assert list(fig.data[0].text) == [f"{value.format(1)} · 10th<br>{band.format('Poor')}",
                                      f"{value.format(2)} · 30th<br>{band.format('Below avg')}",
                                      f"{value.format(3)} · 60th<br>{band.format('Above avg')}",
                                      f"{value.format(4)} · 90th<br>{band.format('Elite')}"]
    assert fig.data[0].hovertemplate.endswith("<extra></extra>")
    assert fig.data[0].textfont.color == theme.INK  # text never wears a series colour
    assert fig.data[0].textfont.size == 13  # the number is the main read, a notch under the old 14
    assert fig.data[0].constraintext == "none"  # not shrunk to the thin bar


def test_percentile_bars_metric_names_are_a_notch_larger():
    assert viz.percentile_bars(ROWS).layout.yaxis.tickfont.size == 13


def test_percentile_bars_size_axis_and_reference_line():
    fig = viz.percentile_bars(ROWS)
    assert fig.layout.height == viz.ROW_PX * 4 + 60
    assert tuple(fig.layout.xaxis.range) == (0, viz.PCT_X_MAX)  # headroom for the outside labels
    assert fig.layout.xaxis.fixedrange is True and fig.layout.yaxis.fixedrange is True
    assert fig.layout.yaxis.autorange == "reversed"
    assert any(shape.x0 == 50 for shape in fig.layout.shapes)


def test_percentile_bars_keep_x_ticks_horizontal():
    assert viz.percentile_bars(ROWS).layout.xaxis.tickangle == 0


def test_percentile_bars_show_five_horizontal_ticks():
    xaxis = viz.percentile_bars(ROWS).layout.xaxis
    assert list(xaxis.tickvals) == [0, 25, 50, 75, 100]
    assert xaxis.tickangle == 0
    assert xaxis.title.text == "Percentile in position pool"


def test_percentile_bars_range_leaves_label_room_without_starving_the_track():
    # under ~160 a 99th-percentile label clips on a half-width card; at 215 the
    # 0-100 track was too short for five ticks ("0 255075100")
    assert viz.PCT_X_MAX == 185
    assert tuple(viz.percentile_bars(ROWS).layout.xaxis.range) == (0, 185)


def test_percentile_bars_wrap_long_metric_names_but_hover_the_full_name():
    rows = [("Progressive Pass Distance / 90", 85.0, "113.94"), ("Save %", 50.0, "70.0%")]
    bar = viz.percentile_bars(rows).data[0]
    assert list(bar.y) == ["Progressive Pass<br>Distance / 90", "Save %"]
    assert bar.customdata[0][3] == "Progressive Pass Distance / 90"
    assert "%{customdata[3]}" in bar.hovertemplate and "%{y}" not in bar.hovertemplate


def test_wrap_label_splits_at_the_space_nearest_the_middle():
    assert viz._wrap_label("Shots on Target / 90") == "Shots on Target / 90"  # 20 chars: kept
    assert viz._wrap_label("Tackles + Interceptions") == "Tackles +<br>Interceptions"
    assert viz._wrap_label("Shots on Target Against / 90") == "Shots on Target<br>Against / 90"
    assert viz._wrap_label("Supercalifragilisticexpialidocious") == "Supercalifragilisticexpialidocious"


def test_percentile_bars_empty_state():
    fig = viz.percentile_bars([])
    assert fig.layout.annotations[0].text == "Not enough players in the pool to rank against"
    assert len(fig.data) == 0


def test_dumbbell_uses_player_and_compare_colours_with_legend():
    fig = viz.compare_dumbbell(["Goals / 90", "xG / 90"], [80.0, 40.0], [30.0, 70.0], "Salah", "Kane")
    markers = [t for t in fig.data if t.mode == "markers"]
    by_name = {t.name: t for t in markers}
    assert by_name["Salah"].marker.color == theme.PLAYER and by_name["Kane"].marker.color == theme.COMPARE
    assert [t.name for t in sorted(markers, key=lambda t: t.legendrank)] == ["Salah", "Kane"]
    assert fig.layout.showlegend is True
    assert all(t.hovertemplate.endswith("<extra></extra>") for t in markers)
    assert len([t for t in fig.data if t.mode == "lines"]) == 2  # one connector per metric


def test_dumbbell_direct_labels_on_first_row_in_ink():
    fig = viz.compare_dumbbell(["Goals / 90", "xG / 90"], [70.0, 40.0], [30.0, 70.0], "Salah", "Kane")
    labels = {a.text: a for a in fig.layout.annotations}
    assert set(labels) == {"Salah", "Kane"}
    assert all(a.y == "Goals / 90" for a in labels.values())
    assert all(a.font.color == theme.INK_2 for a in labels.values())
    assert all(a.xanchor == "center" for a in labels.values())
    assert labels["Salah"].yshift > 0 > labels["Kane"].yshift  # A above its dot, B below
    assert (labels["Salah"].x, labels["Kane"].x) == (70.0, 30.0)  # unclamped mid-range


def test_dumbbell_empty_state():
    fig = viz.compare_dumbbell([], [], [], "A", "B")
    assert fig.layout.annotations[0].text == "No shared metrics to compare"


def _labels(a_vals, b_vals):
    fig = viz.compare_dumbbell(["Goals / 90"], a_vals, b_vals, "Salah", "Kane")
    return {a.text: a for a in fig.layout.annotations}


@pytest.mark.parametrize("a, b, a_x, b_x", [
    (97.0, 3.0, 90, 10),      # both ends clamp
    (92.0, 97.0, 90, 90),     # both high: same x, but opposite sides
    (5.0, 20.0, 10, 20),      # both low
    (100.0, 100.0, 90, 90),   # tie at the edge
    (50.0, 50.0, 50, 50),     # tie mid-range
])
def test_dumbbell_labels_clamp_x_and_split_vertically(a, b, a_x, b_x):
    labels = _labels([a], [b])
    assert (labels["Salah"].x, labels["Kane"].x) == (a_x, b_x)
    assert labels["Salah"].yshift > 0 > labels["Kane"].yshift  # never the same side
    assert all(l.xanchor == "center" for l in labels.values())


def test_dumbbell_dots_keep_their_true_value_when_label_is_clamped():
    fig = viz.compare_dumbbell(["m"], [97.0], [3.0], "Salah", "Kane")
    markers = [t for t in fig.data if t.mode == "markers"]
    by_name = {t.name: t for t in markers}
    assert (list(by_name["Salah"].x), list(by_name["Kane"].x)) == ([97.0], [3.0])


def test_dumbbell_top_margin_leaves_room_for_the_label_above():
    fig = viz.compare_dumbbell(["m"], [50.0], [60.0], "Salah", "Kane")
    assert fig.layout.margin.t >= 48


def test_dumbbell_escapes_names_in_legend_and_labels():
    fig = viz.compare_dumbbell(["m"], [10.0], [20.0], "A<b>", "K&Co")
    markers = [t for t in fig.data if t.mode == "markers"]
    assert {t.name for t in markers} == {"A&lt;b&gt;", "K&amp;Co"}
    assert {a.text for a in fig.layout.annotations} == {"A&lt;b&gt;", "K&amp;Co"}


def test_dumbbell_range_is_padded_but_ticks_stay_0_to_100():
    fig = viz.compare_dumbbell(["m"], [0.0], [100.0], "A", "B")
    assert tuple(fig.layout.xaxis.range) == (-4, 104)
    assert tuple(fig.layout.xaxis.tickvals) == (0, 25, 50, 75, 100)


def test_dumbbell_rejects_mismatched_lengths():
    with pytest.raises(ValueError, match="equal-length"):
        viz.compare_dumbbell(["a", "b"], [1.0], [1.0, 2.0], "A", "B")
    with pytest.raises(ValueError, match="equal-length"):
        viz.compare_dumbbell([], [1.0], [], "A", "B")


def test_dumbbell_hover_does_not_splice_the_name():
    nasty = "X%{y}<b>"
    fig = viz.compare_dumbbell(["m"], [10.0], [20.0], nasty, "Kane")
    markers = [t for t in fig.data if t.mode == "markers"]
    assert all("%{fullData.name}" in t.hovertemplate and nasty not in t.hovertemplate for t in markers)

def test_dumbbell_tied_percentiles_stay_both_visible():
    fig = viz.compare_dumbbell(["m"], [40.2], [40.2], "A", "B")
    markers = [t for t in fig.data if t.mode == "markers"]
    assert len(markers) == 2
    a_idx = next(i for i, t in enumerate(fig.data) if t.name == "A")
    b_idx = next(i for i, t in enumerate(fig.data) if t.name == "B")
    assert a_idx > b_idx  # A is drawn after (on top of) B
    a, b = fig.data[a_idx], fig.data[b_idx]
    assert a.marker.symbol != b.marker.symbol and b.marker.symbol == "circle-open"
    assert b.marker.size > a.marker.size
    assert b.marker.color == theme.COMPARE and a.marker.line.color == theme.SURFACE
    assert (a.legendrank, b.legendrank) == (1, 2)
    assert fig.layout.hovermode == "y unified"


def test_percentile_bands_run_amber_slate_green():
    assert theme.PCT_RAMP == ("#e3b26a", "#8a949e", "#3a8f62", "#5ccf8c")
    assert theme.PCT_RAMP[3] == theme.ACCENT  # Elite wears the interface green
    assert viz.LINK == "rgba(238,240,242,0.22)"


def test_percentile_bars_show_n_a_for_a_missing_metric():
    import json

    from src.ui import viz

    fig = viz.percentile_bars([("Goals / 90", 80.0, "0.50"), ("Dribbled Past / 90", None, "n/a")])
    bar = json.loads(fig.to_json())["data"][0]
    assert bar["x"][1] == 0
    assert bar["text"][1] == "n/a"
    assert "Elite" in bar["text"][0] and "n/a" not in bar["text"][0]
    assert "percentile" not in json.dumps(bar["customdata"][1])


def test_label_px_fits_the_longest_wrapped_name():
    short = viz.label_px(["Goals / 90"])
    long_ = viz.label_px(["Goals / 90", "Shots on Target / 90"])
    assert long_ > short
    # a name past PCT_LABEL_WRAP wraps, so only its longer half counts
    assert viz.label_px(["Progressive Pass Distance / 90"]) < viz.label_px(["x" * 30])


def test_percentile_bars_take_a_fixed_label_margin():
    fig = viz.percentile_bars([("Goals / 90", 80.0, "0.5")], label_px=150)
    assert fig.layout.margin.l == 150 and fig.layout.yaxis.automargin is False
    auto = viz.percentile_bars([("Goals / 90", 80.0, "0.5")])
    assert auto.layout.yaxis.automargin is True

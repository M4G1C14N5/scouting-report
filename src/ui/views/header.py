"""Identity card (photo or initials, name, chips) and the KPI row."""

from __future__ import annotations

from typing import Any, Mapping

import streamlit as st

from src.ui import build, metrics, stats, theme


def chips_for(row: Mapping[str, Any]) -> list[str]:
    """What he is: the position (accent) and, in newer seasons, where he lined up most."""
    group = row.get("position_group")
    chips = [theme.chip(metrics.POSITION_NAMES.get(group, str(group)), accent=True)]
    role = row.get("main_role")
    if not stats.is_missing(role) and str(role) in metrics.ROLE_NAMES:
        chips.append(theme.chip(f"Mostly {metrics.ROLE_NAMES[str(role)].lower()}"))
    return chips


def meta_for(row: Mapping[str, Any]) -> list[str]:
    """The facts line under the chips: club, league, season, age, nation, then the data
    source, small and muted. HTML strings, already escaped."""
    parts = [theme.esc(row.get(key)) for key in ("Squad", "League")
             if not stats.is_missing(row.get(key))]
    parts.append(theme.esc(stats.short_season(row.get("Season"))))
    age = stats.to_float(row.get("Age"))
    if age is not None:
        parts.append(f"Age {int(age)}")
    nation = row.get("Nation")
    if not stats.is_missing(nation) and str(nation).strip():
        parts.append(theme.flag_text(str(nation).strip()))
    source = row.get("Source")  # which data provider the row comes from
    if not stats.is_missing(source) and str(source).strip():
        parts.append(f'<span class="fl-src">{theme.esc(str(source).strip())}</span>')
    return parts


def photo_of(row: Mapping[str, Any]) -> str | None:
    value = row.get("photo_url")
    return None if stats.is_missing(value) or not str(value).strip() else str(value)


def render(row, photo_url: str | None = None) -> None:
    """`photo_url` overrides the row's own (FBref seasons borrow a newer season's photo)."""
    tiles = [theme.kpi(label, text, help=help_text)
             for label, text, help_text in build.kpi_tiles(row, row["position_group"])]
    photo = photo_url or photo_of(row)
    st.markdown(theme.identity_html(str(row["Player"]), chips_for(row), photo_url=photo,
                                    meta=meta_for(row))
                + theme.kpi_row_html(tiles), unsafe_allow_html=True)

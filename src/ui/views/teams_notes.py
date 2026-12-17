"""Local-only scouting notes for team profiles and matchups.

Off unless the process environment has SCOUTING_NOTES=on (the Hub loads no .env file:
set it in the shell before `streamlit run`). The hosted site never sets it, so notes never
show there. Notes are Markdown files under SCOUTING_NOTES_DIR (default
~/soccer-data/scouting_notes/<league_code>/<season_label>/<kind>_<key>.md).
"""

from __future__ import annotations

import os
from pathlib import Path

import streamlit as st


def enabled() -> bool:
    return os.environ.get("SCOUTING_NOTES", "").lower() == "on"


def path(kind: str, league_code: str, season_label: str, key) -> Path:
    root = Path(os.environ.get("SCOUTING_NOTES_DIR")
                or Path.home() / "soccer-data" / "scouting_notes")
    return root / league_code / season_label / f"{kind}_{key}.md"


def render(kind: str, league_code: str, season_label: str, key) -> str | None:
    """A notes box with a Save button; returns the current text (for the export), or
    None when notes are off or empty."""
    if not enabled():
        return None
    p = path(kind, league_code, season_label, key)
    saved = p.read_text(encoding="utf-8") if p.exists() else ""
    ident = f"{kind}_{league_code}_{season_label}_{key}"
    text = st.text_area("Notes (saved on this computer only)", saved, height=160,
                        key=f"notes_{ident}")
    if st.button("Save notes", key=f"save_{ident}"):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")
        st.caption(f"Saved to {p}")
    return text or None

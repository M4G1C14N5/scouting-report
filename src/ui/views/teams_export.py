"""One self-contained HTML report for a team profile or a matchup; prints to PDF.

Inline CSS only and no external URLs, so the file opens anywhere and prints as is.
Callers pass section bodies built from escaped data only: tags_html and table_html here
escape every value.
"""

from __future__ import annotations

import html
import re

import pandas as pd

CSS = """
body{font-family:system-ui,-apple-system,"Segoe UI",sans-serif;color:#16191c;max-width:900px;margin:24px auto;padding:0 16px;line-height:1.4}
h1{font-size:26px;margin:0 0 4px} h2{font-size:17px;border-bottom:1px solid #c9cfd4;padding-bottom:4px;margin-top:24px}
h3{font-size:14px;margin:16px 0 4px}
.sub{color:#5b636a;font-size:13px;margin:0 0 12px}
table{border-collapse:collapse;width:100%;font-size:12px;margin:6px 0} th,td{border:1px solid #d5d9dd;padding:4px 6px;text-align:left;vertical-align:top}
th{background:#f4f6f7}
ul.tags{padding-left:18px} ul.tags li{margin-bottom:4px} .ev{color:#5b636a;font-size:12px}
.note{white-space:pre-wrap;background:#f4f6f7;padding:8px}
footer{margin-top:24px;font-size:12px;color:#5b636a;border-top:1px solid #d5d9dd;padding-top:8px}
@media print{body{margin:0;max-width:none} h2,h3{break-after:avoid} tr{break-inside:avoid}}
"""


def esc(value: object) -> str:
    return html.escape(str(value), quote=True)


def report_html(title: str, sections: list[tuple[str, str]], notes: str | None,
                footer: str = "Doesn't know who is injured or suspended.",
                subtitle: str = "") -> str:
    """The whole file: title, each (heading, body) section, the notes, the footer."""
    parts = [f"<h1>{esc(title)}</h1>"]
    if subtitle:
        parts.append(f"<p class='sub'>{esc(subtitle)}</p>")
    for heading, body in sections:
        parts.append(f"<h2>{esc(heading)}</h2>{body}")
    if notes:
        parts.append(f"<h2>Notes</h2><div class='note'>{esc(notes)}</div>")
    parts.append(f"<footer>{esc(footer)}</footer>")
    return ("<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'>"
            f"<title>{esc(title)}</title><style>{CSS}</style></head><body>"
            + "".join(parts) + "</body></html>")


def tags_html(tags: pd.DataFrame) -> str:
    if tags.empty:
        return "<p>No tag clears its threshold: a balanced profile.</p>"
    items = "".join(
        f"<li><b>{esc(t.tag)}</b>{' (proxy)' if bool(t.proxy) else ''}"
        f"<br><span class='ev'>{esc(t.evidence)}</span></li>" for t in tags.itertuples())
    return f"<ul class='tags'>{items}</ul>"


def table_html(df: pd.DataFrame, index: bool = False) -> str:
    return df.to_html(index=index, escape=True, border=0, na_rep="")


def text_html(text: str) -> str:
    return f"<p>{esc(text)}</p>"


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")

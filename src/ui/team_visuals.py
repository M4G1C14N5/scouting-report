"""The pictures on a team's page, as HTML strings: the line-up on a pitch, the season as one
bar per match, the weaknesses with the crests of the teams set up to use them, plus the
headline numbers and the style in words.

Pure functions (frames in, one line of HTML out, no Streamlit), styled by the .fl-tv-* rules
in theme.py. Plain HTML rather than Plotly so everything reflows on a phone. Every number is
computed in soccer-data; this module only words and places them.
"""

from __future__ import annotations

import html

import pandas as pd

from src.ui import stats, teams, theme

CREST_URL = "https://media.api-sports.io/football/teams/{}.png"
PHOTO_URL = "https://media.api-sports.io/football/players/{}.png"

HOT = 75          # league percentile from which a side of the attack is coloured
GOAL_PX = 13      # season bars: pixels per goal of margin
DRAW_PX = 5
SHOWN = 3         # opponents listed per likelihood group before "See all"
PLAYERS_SHOWN = 2

LANES = (("Left", "left_chance_share"), ("Middle", "centre_chance_share"),
         ("Right", "right_chance_share"))
# label on the page, measure, format, lower is better
HEADLINES = (("Points a match", "points_pm", "{:.2f}", False),
             ("Goals a match", "goals_pm", "{:.2f}", False),
             ("Conceded a match", "goals_against_pm", "{:.2f}", True),
             ("Possession", "possession_pct", "{:.0f}%", False))
GROUPS = (("Real threat", "Likely threat"), ("Star-dependent", "Likely, if their key player plays"),
          ("Latent", "Could become one"))
# pairing_id -> (what the team does, who can use it), in plain words
PLAIN = {
    "short_passing": ("Relies on short passing", "Teams that spoil passing can hurt them."),
    "corners": ("Gives away a lot of corners", "Teams that win a lot of corners can hurt them."),
    "fouls": ("Gives away a lot of free kicks", "Teams that draw fouls can hurt them."),
    "xg_quality": ("Allows good chances", "Teams that create good chances can hurt them."),
    "box_entry": ("Lets teams into the box", "Teams that work the ball into the box can hurt them."),
    "late_goals": ("Concedes late", "Teams that score late can hurt them."),
    "flank_left": ("Left side gets beaten", "Teams that dribble down that side can hurt them."),
    "flank_right": ("Right side gets beaten", "Teams that dribble down that side can hurt them."),
}
_PARTICLES = {"de", "van", "von", "der", "den", "da", "di", "dos", "do", "del", "della", "el",
              "al", "le", "la", "ten", "ter", "mac", "bin", "ben", "st", "saint"}
_SUFFIXES = {"jr", "junior", "júnior", "neto", "filho", "ii"}

esc = theme.esc


def short_name(name: str) -> str:
    """The surname for a small label: "Virgil van Dijk" -> "van Dijk", "Vinícius Júnior"
    stays whole, "D. O&apos;Shea" -> "O'Shea". Never empty."""
    parts = html.unescape(str(name)).split()
    if len(parts) < 2:
        return " ".join(parts)
    start = len(parts) - 1
    if parts[start].strip(".").lower() in _SUFFIXES:
        start -= 1
    while start > 1 and parts[start - 1].strip(".").lower() in _PARTICLES:
        start -= 1
    return " ".join(parts[start:])


def plain(pairing_id: str, label: str) -> tuple[str, str]:
    """(what the team does, who can use it); an unknown pairing keeps soccer-data's label."""
    return PLAIN.get(pairing_id, (str(label), ""))


def _crest(team_id) -> str:
    return (f'<img class="fl-tv-crest" src="{CREST_URL.format(int(team_id))}" alt="" '
            'loading="lazy" referrerpolicy="no-referrer">')


def _by_measure(season: pd.DataFrame) -> dict:
    return {r["measure"]: r for _, r in season.iterrows()}


# ---- headline numbers ------------------------------------------------------------------

def _place(row, low: bool) -> str:
    """"2nd", or for a lower-is-better number "fewest" / "14th best"."""
    if not low:
        return stats.ordinal(int(row["league_rank"]))
    below = round(float(row["league_pct"]) / 100 * (int(row["league_teams"]) - 1))
    return "fewest" if below == 0 else f"{stats.ordinal(below + 1)} best"


def headlines_html(season: pd.DataFrame) -> str:
    """Four headline numbers with their league place. `season`: the profile's season span."""
    rows = _by_measure(season)
    cells = "".join(
        f'<div><span>{label}</span><b>{fmt.format(rows[m]["value"])}</b>'
        f'<small>{_place(rows[m], low)}</small></div>'
        for label, m, fmt, low in HEADLINES if m in rows)
    return f'<div class="fl-tv-heads">{cells}</div>' if cells else ""


# ---- the line-up -------------------------------------------------------------------------

def _lines(formation: str) -> list[int]:
    """Players per line from the keeper up: "4-3-3" -> [1, 4, 3, 3]."""
    return [1, *(int(n) for n in str(formation).split("-") if n.isdigit())]


def spot(lines: list[int], row: int, col: int) -> tuple[float, float]:
    """(left %, top %) of a place on the pitch: the keeper at the bottom, column 1 on the
    left. Placed by the formation, so a place nobody fills stays open."""
    top, bottom = (31.0, 91.0) if len(lines) >= 5 else (33.0, 90.0)
    y = bottom - (row - 1) * (bottom - top) / max(len(lines) - 1, 1)
    n = lines[row - 1]
    gap = 80 / max(n, 3.2)
    return 50 + (col - (n + 1) / 2) * gap, y


def _lanes_html(rows: dict) -> str:
    if not all(m in rows for _, m in LANES):
        return ""
    cells = ""
    for label, m in LANES:
        r = rows[m]
        rank, n = int(r["league_rank"]), int(r["league_teams"])
        note = "most in the league" if rank == 1 else teams.rank_text(rank, n)
        hot = " on" if float(r["league_pct"]) >= HOT else ""
        cells += (f'<div class="fl-tv-lane{hot}"><b>{100 * r["value"]:.0f}%</b>'
                  f'<span>{label}</span><small>{note}</small></div>')
    return f'<div class="fl-tv-lanes">{cells}</div>'


def lineup_html(lineup: pd.DataFrame, season: pd.DataFrame) -> str:
    """The line-up card, or "" without line-up rows."""
    if lineup is None or lineup.empty:
        return ""
    first = lineup.iloc[0]
    lines = _lines(first["formation"])
    shape_n = int(first["formation_matches"])
    faces = ""
    for r in lineup.itertuples():
        x, y = spot(lines, int(r.grid_row), int(r.grid_col))
        full = html.unescape(str(r.player_name))
        starts = f"{int(r.starts_here)} {'start' if int(r.starts_here) == 1 else 'starts'} here"
        avatar = theme.avatar_html(full, size=42, photo_url=PHOTO_URL.format(int(r.player_id)))
        side = " r" if x > 60 else " l" if x < 40 else ""
        faces += (f'<div class="fl-tv-player fl-tv-tip{side}" style="left:{x:.1f}%;top:{y:.1f}%" '
                  f'tabindex="0" data-tip="{esc(full)}: {starts}">{avatar}'
                  f'<span>{esc(short_name(full))}</span></div>')
    text = f'{first["formation"]} in {shape_n} of {int(first["team_matches"])} matches.'
    if not stats.is_missing(first.get("second_formation")):
        text += f' Also {first["second_formation"]} ({int(first["second_formation_matches"])}).'
    lanes = _lanes_html(_by_measure(season))
    bands = " The bands show where chances come from." if lanes else ""
    deep = " deep" if len(lines) >= 5 else ""
    return (f'<section class="fl-tv-card"><h3>The line-up</h3><p class="fl-tv-sub">{esc(text)} '
            f'Most regular starters this season, even if since sold.{bands}</p>'
            f'<div class="fl-tv-pitch{deep}"><i class="half"></i><i class="ring"></i>'
            f'<i class="box"></i>{lanes}{faces}</div></section>')


# ---- the season ----------------------------------------------------------------------------

def _day(ts) -> str:
    t = pd.Timestamp(ts)
    return f"{t.day} {t.strftime('%b')}"


def season_html(fixtures: pd.DataFrame) -> str:
    """One bar per finished match in order: up = win, down = loss, height = goal margin."""
    if fixtures is None or fixtures.empty:
        return ""
    fx = fixtures[fixtures["is_finished"].astype(bool) & fixtures["goals_for"].notna()]
    if fx.empty:
        return ""
    fx = fx.sort_values("kickoff_utc")
    margin = (fx["goals_for"] - fx["goals_against"]).astype(int)
    up = max(int(margin.max()), 1) * GOAL_PX + 2
    down = max(-int(margin.min()), 1) * GOAL_PX + 2
    n = len(fx)
    bars = ""
    for i, ((_, r), gd) in enumerate(zip(fx.iterrows(), margin)):
        if gd > 0:
            kind, style = "w", f"bottom:{down}px;height:{gd * GOAL_PX}px"
        elif gd < 0:
            kind, style = "l", f"top:{up}px;height:{-gd * GOAL_PX}px"
        else:
            kind, style = "d", f"top:{up - DRAW_PX / 2}px;height:{DRAW_PX}px"
        where = "home to" if bool(r["is_home"]) else "away at"
        tip = (f'{_day(r["kickoff_utc"])}: {where} {r["opponent_name"]}, '
               f'{r["result"]} {int(r["goals_for"])}-{int(r["goals_against"])}')
        side = " r" if i >= n / 2 else " l"
        bars += (f'<div class="fl-tv-match fl-tv-tip{side}" tabindex="-1" data-tip="{esc(tip)}">'
                 f'<i class="{kind}" style="{style}"></i></div>')
    counts = {k: int((fx["result"] == k).sum()) for k in "WDL"}

    def count(k: str, one: str, many: str) -> str:
        return f'<i class="{k.lower()}"></i>{counts[k]} {one if counts[k] == 1 else many}'

    key = " ".join((count("W", "win", "wins"), count("D", "draw", "draws"),
                    count("L", "loss", "losses")))
    first, last = (pd.Timestamp(fx["kickoff_utc"].iloc[i]).strftime("%B") for i in (0, -1))
    label = f"{counts['W']} wins, {counts['D']} draws, {counts['L']} losses"
    return ('<section class="fl-tv-card"><h3>The season</h3><p class="fl-tv-sub">One bar per match. '
            'Up is a win, down is a loss, taller is a bigger margin.</p>'
            f'<div class="fl-tv-season" role="group" aria-label="{label}" style="grid-template-columns:'
            f'repeat({n},minmax(0,1fr));height:{up + down}px"><i class="base" style="top:{up}px"></i>'
            f'{bars}</div><div class="fl-tv-ends"><span>{first}</span><span>{last}</span></div>'
            f'<p class="fl-tv-key">{key}</p></section>')


# ---- the style in words ------------------------------------------------------------------------

def words_html(tags: pd.DataFrame, near: pd.DataFrame, shape: str = "") -> str:
    """The style tags with their evidence, and the three teams it plays most like.
    `shape`: the formation in words, for a page without the line-up picture."""
    if tags.empty:
        body = '<p class="fl-card-text">Nothing stands out: a balanced style.</p>'
    else:
        items = "".join(
            f'<li>{esc(t.tag)}{theme.chip("proxy") if bool(t.proxy) else ""}'
            f'<span class="fl-tag-evidence">{esc(t.evidence)}</span></li>' for t in tags.itertuples())
        body = f'<ul class="fl-tags">{items}</ul>'
    if shape:
        body += f'<p class="fl-tv-like"><span>Shape</span>{esc(shape)}</p>'
    if not near.empty:
        like = "".join(f'<span class="fl-tv-team">{_crest(r.other_team_id)}{esc(r.other_team_name)}</span>'
                       for r in near.itertuples())
        body += f'<p class="fl-tv-like"><span>Plays most like</span>{like}</p>'
    tip = theme.tip("Each line appears only when its number is in the top or bottom quarter of the "
                    "league. Proxy: the number stands in for something the data cannot see directly.")
    return f'<section class="fl-tv-card"><h3>In words{tip}</h3>{body}</section>'


# ---- where they can be hurt ------------------------------------------------------------------

def _opponent(r, with_players: bool) -> str:
    names = []
    if with_players and not stats.is_missing(r.capable_players):
        names = [short_name(p.split(" (")[0]) for p in str(r.capable_players).split(", ") if p.strip()]
    sub = f'<small>{esc(", ".join(names[:PLAYERS_SHOWN]))}</small>' if names else ""
    return (f'<div class="fl-tv-opp">{_crest(r.opponent_id)}'
            f'<span>{esc(r.opponent_name)}{sub}</span></div>')


def _details(rows: pd.DataFrame) -> str:
    """Every opponent behind one tap: likelihood, players, how reliable."""
    body = "".join(
        f"<tr><td>{esc(r.opponent_name)}</td><td>{esc(r.wording)}</td>"
        f"<td>{esc(html.unescape(str(r.capable_players))) if not stats.is_missing(r.capable_players) else 'Team numbers only'}</td>"
        f"<td>{esc(r.reliability)}</td></tr>" for r in rows.itertuples())
    n = len(rows)
    what = "the team" if n == 1 else f"all {n} teams"
    return (f'<details class="fl-tv-more"><summary>See {what} in detail</summary>'
            '<div class="fl-tv-scroll"><table><thead><tr><th>Team</th><th>Likelihood</th>'
            f'<th>Their players</th><th>How reliable</th></tr></thead><tbody>{body}</tbody></table>'
            '</div></details>')


def _weakness(group: pd.DataFrame, league_teams: int) -> str:
    first = group.iloc[0]
    title, why = plain(first["pairing_id"], first["pairing_label"])
    others = max(int(league_teams) - 1, 1)
    pct = float(first["weak_pct"])
    rows = teams.threat_rows(group)
    if rows.empty:
        who = '<p class="fl-tv-none">No team in the league is set up to use it.</p>'
    else:
        who = ""
        for label, heading in GROUPS:
            part = rows[rows["label"] == label]
            if part.empty:
                continue
            shown = "".join(_opponent(r, label != "Latent") for r in part.head(SHOWN).itertuples())
            extra = len(part) - SHOWN
            more = f'<p class="fl-tv-extra">and {extra} more</p>' if extra > 0 else ""
            who += f'<div><h5>{heading}</h5>{shown}{more}</div>'
        who = f'<div class="fl-tv-who">{who}</div>'
    return (f'<div class="fl-tv-weak"><div><h4>{esc(title)}</h4>'
            f'<p>More than {round(pct / 100 * others)} of the other {others} teams. {esc(why)}</p>'
            f'<div class="fl-tv-meter"><i style="width:{pct:.0f}%"></i></div>'
            '<div class="fl-tv-ends"><span>Least exposed</span><span>Most exposed</span></div></div>'
            f'<div>{who}{_details(rows) if not rows.empty else ""}</div></div>')


def hurt_html(threats: pd.DataFrame, league_teams: int) -> str:
    """Weaknesses that held up when tested get a row each, the most exposed first; the
    others share one line."""
    if threats.empty:
        return ('<section class="fl-tv-card"><h3>Where they can be hurt</h3>'
                '<p class="fl-tv-sub">No weakness stands out in this team\'s numbers.</p></section>')
    order = (threats.groupby("pairing_id")["weak_pct"].max()
             .sort_values(ascending=False, kind="stable").index)
    groups = [threats[threats["pairing_id"] == p] for p in order]
    solid = [g for g in groups if g["tested"].iloc[0] == "tested"]
    leads = [plain(g["pairing_id"].iloc[0], g["pairing_label"].iloc[0])[0]
             for g in groups if g["tested"].iloc[0] != "tested"]
    if solid:
        body = "".join(_weakness(g, league_teams) for g in solid)
    else:
        body = '<p class="fl-card-text">No weakness stands out that held up when tested.</p>'
    if leads:
        text = ", ".join(x[:1].lower() + x[1:] for x in leads)
        those = "This didn't" if len(leads) == 1 else "These didn't"
        treat = "it as a lead" if len(leads) == 1 else "them as leads"
        body += (f'<p class="fl-tv-leads"><b>Also looked shaky:</b> {esc(text)}. {esc(those)} predict '
                 f'results when tested, so treat {treat}.</p>')
    return ('<section class="fl-tv-card"><h3>Where they can be hurt</h3><p class="fl-tv-sub">'
            'Weaknesses that held up when tested on two seasons of results, and the teams built to '
            f'use them. Likelihoods, not predictions.</p>{body}</section>')


def page_html(lineup: str, season: str, words: str) -> str:
    """The line-up beside the season and the words; without a line-up, the two side by side."""
    solo = "" if lineup else " solo"
    return f'<div class="fl-tv-grid{solo}">{lineup}<div class="fl-tv-stack">{season}{words}</div></div>'

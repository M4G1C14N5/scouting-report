# Scouting Hub

An end-to-end football analytics platform built on a professional GCP data stack. Covers player statistics across 19 leagues: Europe's Big 5 from 2017-18 (FBref), 15 European leagues for 2024-25 and 2025-26, and four US leagues for 2024 to 2026. It has a player similarity model and an interactive Streamlit scouting app backed by BigQuery.

---

## What it does

- **Scrapes and cleans** player statistics from FBref across 5 stat categories (standard, shooting, passing, defending, goalkeeping)
- **Loads data** into Google Cloud Storage and BigQuery via an automated ETL pipeline
- **Computes similarity** between players using position-aware cosine similarity on z-scored stats
- **Visualises** player percentile rankings and similar players through a Streamlit app that queries BigQuery live

---

## Architecture

```
FBref (HTML/CSV)
      │
      ▼
run_cleaning.py  ──  src/fbref_utils.py
(clean, normalise, aggregate transfers)
      │
      ▼
cleaned_data/*.xlsx
      │
      ▼
gcp_loader.py
├── Upload to GCS (parquet)
└── Load into BigQuery
          │
          ▼
    BigQuery: scouting dataset
    ├── Layer 1: raw tables (standard, shooting, passing, defending, goalkeeping)
    ├── Layer 2: feature tables (outfield_features, goalkeeper_features)
    └── Layer 3: percentile views (attacker, midfielder, defender, goalkeeper)
          │
          ▼
       app.py  (Streamlit, runs locally, queries BigQuery)
```

---

## Data

The app reads two BigQuery views, `outfield_all` and `goalkeeper_all`. Each one unions the original FBref feature table with a newer table loaded from the soccer-data warehouse (`outfield_features_v2`, `goalkeeper_features_v2`, written by `scripts/load_soccer_data.py`) and adds a `Source` column, shown as a chip on every player card. The FBref tables are never modified. New seasons never overlap FBref seasons, so a similarity or percentile pool never mixes the two.

| Seasons | Leagues | Source |
|---------|---------|--------|
| 2017-18 to 2023-24 | Premier League, La Liga, Serie A, Bundesliga, Ligue 1 | FBref (frozen snapshot: standard, shooting, passing, defending, goalkeeping) |
| 2024-25, 2025-26 | Big 5 | API-Football, with xG from Understat |
| 2024-25, 2025-26 | Championship, League One, League Two, Primeira Liga, Eredivisie, Belgian Pro League, Austrian Bundesliga, Swiss Super League, Danish Superliga, Scottish Premiership | API-Football (season totals; for some leagues, totals built from match data) |
| 2024, 2025, 2026 | MLS, USL Championship, USL League One, MLS NEXT Pro | American Soccer Analysis |

European seasons are labelled `2025-2026` (shown as 2025/26) and US calendar seasons `2026` (shown as 2026 (US) in lists that mix both). Player photos come from API-Football: every European player-season has one, US players get one when exactly one API-Football player shares their birth date and name or surname (about three in four), and FBref seasons borrow the player's newer-season photo. Flags are flagcdn.com images keyed by the Nation code. The FBref part holds 16,532 player-seasons with 90+ minutes (15,184 outfield + 1,348 goalkeeper); 13,773 have 450+ minutes, the cut-off used for percentiles and similarity.

**What the newer sources add.** Metrics FBref never had, empty for 2017-18 to 2023-24:

- API-Football (all European leagues): appearances, starts, average match rating, duels and duels won %, dribbles attempted and completed, dribble success %, dribbled past, fouls drawn and committed, penalties won, conceded and missed, offsides.
- Understat (Big 5): xG Chain and xG Buildup.
- American Soccer Analysis (US leagues): goals added, in total, above average and by action (shooting, passing, receiving, dribbling, defending, fouling), passes completed over expected (total and per 100 passes), expected pass completion %, share of team touches, average pass distance and average vertical pass distance.

**What the newer sources lack.** Stats a source doesn't have are left empty, never filled with zeros:

- No progressive passing or carries after 2023-24, and none of FBref's other detailed passing, possession and defensive-action splits.
- US leagues have no tackles, interceptions, duels or dribbles, and no goalkeeper stats (American Soccer Analysis keepers are not loaded).
- In Europe only the Big 5 have xG (from Understat); the other ten European leagues have none in 2024-25 or 2025-26.
- Goalkeepers after 2023-24 have no penalty save %.

Stats are grouped the same way for every season: Shooting, Chance creation, Passing, Possession and dribbling, Defending, Duels, Goals added, Discipline, Playing time and Goalkeeping.

### Data families: the same stats for everyone

A stat that only some players have breaks the comparison, so every newer-season player is analysed on one fixed stat set, picked by the row's source (`Source` column). The sets live in `src/ui/metrics.py`.

| Family | Who | Outfield stat set (the same for forwards, midfielders and defenders) |
|---|---|---|
| **Europe** | every `API-Football...` source: all 15 European leagues, 2024-25 and 2025-26 | goals, assists, shots, shots on target, key passes, passes, pass completion %, tackles, interceptions, blocks, duels, duels won %, dribbles attempted, dribbles completed, dribble success %, dribbled past, fouls drawn, fouls committed, yellow cards, match rating (20) |
| **Big five extras** | European players in the Premier League, La Liga, Serie A, Bundesliga and Ligue 1 | xG, npxG, xA, xG Chain, xG Buildup (Understat). Shown in a separate "Big five only" card and ranked only against big-five players |
| **US** | American Soccer Analysis: MLS, MLS NEXT Pro, USL Championship, USL League One, 2024 to 2026 | goals, assists, shots, shots on target, key passes, passes, pass completion %, xG, xA, goals added and its six parts (shooting, passing, receiving, dribbling, defending, fouling), passes completed over expected per 100, expected pass completion %, share of team touches %, average pass distance, average vertical pass distance (21) |
| **FBref** | 2017-18 to 2023-24 | unchanged: the per-position profiles and similarity templates the app always had |

Goalkeepers: European keepers use save %, goals against per 90, clean sheet %, saves (per 90) and match rating. FBref keepers are unchanged. No US keepers are loaded.

Counts (goals, shots, key passes, passes, tackles, duels, cards...) are shown and compared per 90 minutes. Offsides and penalties won, conceded and missed are too patchy in the newer sources: they stay in the data and in BigQuery but are not shown in the Profile or Stats tab and not used for similarity in the newer seasons.

Coverage of the sets, outfield players with 450+ minutes in the newer seasons (non-null share): the Europe set 98 to 100% in all 15 leagues (pass completion %, dribble success % and dribbled past are the lowest, at 98% in some leagues); the big-five extras 99% of big-five players; the US set 100%. US rows have none of the API-Football defending, duel or dribble stats, and the European leagues outside the big five have no xG. European keepers: 99 to 100% on every keeper stat except clean sheet %, which 93% of the plain `API-Football` keepers have. A stat a player lacks shows "n/a" instead of disappearing.

---

## Key engineering decisions

**Transfer aggregation** — Mid-season transfers create duplicate player-season rows in FBref (one per club). The cleaning pipeline detects these and aggregates them: counting stats are summed, per-90 rates are recalculated from aggregated totals, and identity columns are taken from the spell with the most minutes. This runs automatically for all five stat categories with table-specific rules.

**Name normalisation** — Different FBref stat tables use slightly different name spellings (transliterations, middle names, name changes). A fuzzy-matching pass within each (Season, Squad) group at similarity ≥ 0.60 resolves these. Constraining to the same squad makes false positives extremely unlikely.

**GK data** — Goalkeeper stats are sourced from raw HTML (not CSV) because FBref's HTML export contains duplicate column names that require multi-level flattening. The pipeline handles this automatically.

**Join key** — Tables are joined on `(Player, Season)` rather than `(Player, Season, Squad)` because loan players can appear under different club names across stat categories. Nine remaining orphan rows are a known limitation of this approach.

**Parameterised queries** — All BigQuery queries use `@parameter` syntax rather than f-string interpolation, guarding against query breakage on player names containing apostrophes (e.g. O'Brien).

---

## Similarity model

Defined in `src/similarity.py`. Uses cosine similarity on z-scored stats.

1. Players are grouped into four pools by primary position: ATT, MID, DEF, GK
2. Each player-season is compared on a fixed feature template (below). Every season total (key passes, passes, tackles, duels, dribbles, cards, saves, xG Chain, goals added...) is divided by 90s played first, so players with more minutes are not favoured. Rates and percentages are used as they are
3. Feature columns are z-scored across the pool so no single stat dominates by scale
4. Cosine similarity is computed between the query player and every other player in the pool
5. Results are returned ranked by similarity score, filtered to players with ≥ 450 minutes

The Similar players tab has a **Compare on** dropdown:

| Mode | Offered for | Template | Pool |
|---|---|---|---|
| All leagues, shared stats (default) | everyone | the family set (Europe, US or the European keeper set), less the stats below; FBref keeps its template | every outfield player of the season (newer seasons, role-aware, below) or the same position (FBref, keepers), every league of the player's family |
| Big five, all stats | big-five outfield players | the Europe similarity template plus the big-five extras (20) | big-five players only. Note shown: "Big five only: uses Understat stats that the other leagues do not have." |
| Europe and US together (trial) | European and US outfield players (not FBref seasons, not keepers) | the seven stats both regions have: goals, assists, shots, shots on target, key passes, passes (per 90) and pass completion % | same position in the player's season plus the other region's paired season, paired by the year the season ends: US Y with the European (Y-1)-Y (US 2026 with 2025-26, US 2025 with 2024-25), and the European (Y-1)-Y with US Y |

The trial mode shows this disclaimer: "Trial: compares European and US players on the seven stats both regions have (goals, assists, shots, shots on target, key passes, passes, pass completion). League strength differs a lot between these leagues, so read a match as a similar style of play, not a similar level. Seasons are paired by the year they end: US 2026 with the European 2025-26, US 2025 with 2024-25." When the paired season is missing or an FBref season (US 2024 pairs with 2023-24, which has none of the shared newer-source rows), the tab says "No paired European season with matching stats for this season." instead of showing one region only.

The newer-season templates are fixed: nothing is dropped to find more candidates, and a candidate needs every template stat. If the query player lacks one, the tab says "This player's data is incomplete for this comparison (missing: X). Try another mode." Some family stats are left out of the similarity templates and stay Profile and Stats bars: the goals added total (US), because it is the sum of its six parts, which are in it; dribble success % (Europe), because it is 0/0 for a player who attempted no dribbles and would block him, so dribbles attempted and completed per 90 carry the dribbling; and, for outfielders, yellow cards, fouls committed, match rating and blocks, which say little about how a player plays. The Europe outfield similarity template therefore has 15 stats and the US one 20.

**Role-aware comparison (newer seasons, outfield).** API-Football's catalog has only three outfield positions (Attacker, Midfielder, Defender), which split wingers between "attackers" and "midfielders" (Olise is a midfielder there, Yamal an attacker). So newer-season outfielders are compared with every outfield player of the season, on two blocks together:

- **Style**: the template above, season totals per 90, z-scored over the pool and capped at +/-3 (`Z_CAP`), so one freak stat cannot decide a match on its own. Uncapped, Yamal's dribbling (+7 SD) and Olise's assists (+6 SD) pointed their vectors apart.
- **Role mix**: his share of starting minutes as a striker, attacking mid or winger, central mid, fullback or centre-back (`role_st` ... `role_cb`), centred on the pool mean and weighted by `ROLE_WEIGHT` (2). In Europe the shares come from where he lined up: soccer-data's `player_role_mix` turns each start's formation slot (API-Football lineup `grid` plus the team's formation) into a role. In the US they come from ASA's general positions (primary 0.7, secondary 0.3).

Players from a neighbouring role can still match, a step below one from the same role; versatile players match versatile players. The table shows each match's main role and share ("AM/W 85%") and the player card says where he lined up most. A player without a role mix (no starts with a lineup slot) is ranked the old way, within his position group. Weight and cap were set on a 2025/26 sanity set (Olise, Yamal, Foden, Haaland, Rodri, Saliba, a League Two and a USL League One striker): Olise's first match is Yamal, Rodri's are holding mids, Haaland's strikers, Saliba's centre-backs, Foden's other hybrids.

FBref seasons keep the original model: the position templates in `FEATURE_TEMPLATES` (15 stats per outfield position; save %, goals against per 90, clean sheet %, penalty save % and saves per 90 for keepers), using the template stats the player has and comparing only with players who have all of them; if fewer than 20 players qualify, the stat the pool has least often is dropped and the search repeats, and with fewer than 3 stats left the tab says "Not enough comparable stats for this player in this season". FBref rows have every FBref template stat, so they are always compared on all of them.

**Known limitation:** With FBref data, goals and assists naturally carry high signal weight. More granular tracking data (pressing, spatial, ball retention) would improve result quality.

---

## App

`app.py` runs **Scouting Hub**, a Streamlit app that queries BigQuery live (results are cached for an hour). It has two pages, **Players** and **Teams**, linked from the top bar (centred on desktop, in the side menu on phones), each with its own URL. There is no sidebar: each page has one row of pickers at the top. The look is a dim slate theme with rounded panels and no outlines; percentile bands run amber (weak), slate, mid green and green (top).

- Picker row: League · Club · Player · Season. The Player box searches every season. The Season picker scopes the list (or "All") until a player is picked, then lists only his seasons; a player opens in the chosen season when he has 450+ minutes there, else in his most recent season that has them.
- Identity card: position and role chips, then one facts line (club, league, season, age, nation, data source), and headline numbers that the player's whole family has: goals, assists, xG and xAG (FBref), goals, assists, shots and match rating (Europe), goals, assists, xG and xA (US), or save %, goals against per 90, clean-sheet % and saves per 90 for keepers.
- **Profile**: an even grid of cards in pairs (a pair ends level; every bar starts at the same x). Percentile bars against the same position, season and league by default (450+ minutes). "Compare with" widens it to the top 5 leagues (newer European seasons) or every league of the season; "Compare against" ranks him against any other outfield position instead of his own, to see how his numbers would stand there. Newer seasons use the role groups from where players lined up (strikers, attacking mids and wingers, central and defensive mids, fullbacks and wing-backs, centre-backs); FBref seasons use forwards, midfielders and defenders, with that position's curated list. Newer-season players get exactly their family set, grouped by category, with "n/a" for a stat they lack; big-five players get an extra "Big five only" card (its (i) explains: "These stats come from Understat and exist only for the Premier League, La Liga, Serie A, Bundesliga and Ligue 1, so they are ranked against big-five players only."), ranked within big-five players of the same position and season, or the same league with "Same league". FBref players keep their curated per-position list, where stats that fewer than 80% of the chosen pool have are not drawn. Lower-is-better stats (errors, cards, fouls committed, dribbled past, goals against) are inverted. Counting stats are ranked per 90 minutes.
- **Stats**: the season total next to per 90, by category. Newer seasons show the family set (plus minutes, 90s and appearances, and the big-five extras in their own card); FBref seasons show every stat.
- **Similar players**: the similarity model's top matches in the chosen compare mode. Select one to compare percentiles on the mode's stats side by side and jump to their profile.

UI code lives in `src/ui/`: theme, charts, cached queries and views. Per-position metric lists, labels and number formats are all in `src/ui/metrics.py`, the one file to edit when the data source changes.

### Teams section

The **Teams** page has its own picker row: League · Team · Season · Matchup against. The Team box is a list and a search in one: under "All leagues" it holds every team with its league (type "ars" for Arsenal or Marseille; the league comes with the team), under a league it lists that season's teams in table order. With no team picked the page shows league tiles, then a league's crests in table order; each tile is a link (`/teams?league=ENG1&season=2025-2026&team=42`), and the address bar always holds the current pick, so a team page can be shared. A league opens on its newest finished season; "2026-27 (so far)" is one click away. Teams covers the leagues with match stats (every Hub league except the USL Championship, USL League One and MLS NEXT Pro), European 2025-26 and 2026-27 and US 2026.

- **Team profile**: the crest, name, a facts line and four headline numbers with their league rank (points, goals, conceded, possession), then three pictures. **The line-up**: the most regular starter in each place of the main formation, on a pitch, with the share of chances from the left, middle and right (green when the league's top quarter). **The season**: one bar per match, up for a win, down for a loss, as tall as the margin. **Where they can be hurt**: weaknesses that held up when tested, how exposed the team is, and the crests of the teams set up to use each one, grouped by likelihood, with every team's players and reliability one tap deeper; weaknesses that did not hold up share one line as leads. Beside them, **In words**: style tags with the evidence behind each ("Possession 56%, 4th of 20"; a "proxy" chip where the measure stands in for something the data cannot see) and the three teams it plays most like. Tabs hold the fixtures, home against away, all the numbers and the report. The pictures are plain HTML (`src/ui/team_visuals.py`), so they reflow on a phone.
- **Matchup**: from a fixture row or the row's "Matchup against". Seen from either side: Danger, Opportunity, the record against teams that play like the opponent, the last six matches of both, the next meeting, and for a played meeting whether each flagged danger happened.
- **Export report**: the profile or matchup as one HTML file with no outside links, ready to print to PDF.
- **Notes** (this computer only): off unless `SCOUTING_NOTES=on` is set before starting the app; saved as Markdown under `~/soccer-data/scouting_notes/` (or `SCOUTING_NOTES_DIR`). The hosted site never shows them.

Wording is a likelihood ("Likely threat", "Could become a threat"), never a prediction, and every page says the data does not know who is injured or suspended. A season still being played shows a "Data through" date; API-Football data currently stops at 1 Dec 2026.

Every number is computed in the soccer-data repo and copied into ten BigQuery tables (`team_style_profile_v2`, `team_style_tags_v2`, `team_threats_v2` and others) by `scripts/load_team_tables.py`. The app reads them only through `src/teams_data.py`, which can also read the soccer-data warehouse file directly (`TEAMS_BACKEND=duckdb`), so moving the Teams section to another site means changing that one module.

### Screenshots

![Empty state](docs/screenshots/01-empty.png)
![Forward profile](docs/screenshots/03-outfield-profile.png)
![Similar players](docs/screenshots/05-outfield-similar.png)
![Goalkeeper profile](docs/screenshots/07-gk-profile.png)

---

## Setup

**Requirements**

```bash
.venv/Scripts/pip install -r requirements.txt
```

**GCP authentication**

```bash
gcloud auth application-default login
```

**Configure project**

Edit the two config lines at the top of `gcp_loader.py` and `src/similarity.py`:

```python
GCP_PROJECT = "your-project-id"
GCS_BUCKET  = "your-bucket-name"
```

The app reads `outfield_all` and `goalkeeper_all` by default. Set `BQ_OUTFIELD_TABLE` and `BQ_GOALKEEPER_TABLE` to point it at other tables, for example `outfield_features` and `goalkeeper_features` for the FBref data alone.

**Run the cleaning pipeline**

```bash
.venv/Scripts/python run_cleaning.py
```

**Load data into GCP**

```bash
.venv/Scripts/python gcp_loader.py
```

**Load the team tables** (from the soccer-data warehouse; needs `requirements-dev.txt`; `--dry-run` reads and counts only)

```bash
.venv/Scripts/python scripts/load_team_tables.py --dry-run
.venv/Scripts/python scripts/load_team_tables.py
```

**Start the app**

```bash
.venv/Scripts/python -m streamlit run app.py
```

To run the Teams section from a local soccer-data warehouse instead of BigQuery, with notes on (PowerShell):

```powershell
$env:TEAMS_BACKEND = "duckdb"
$env:SOCCER_DATA_WAREHOUSE = "$HOME\soccer-data\warehouse.duckdb"
$env:SCOUTING_NOTES = "on"
.venv\Scripts\python -m streamlit run app.py
```

**Run the tests** (no BigQuery needed: the data layer is stubbed; 444 tests)

```bash
.venv/Scripts/python -m pip install -r requirements-dev.txt
.venv/Scripts/python -m pytest
```

**Refresh the README screenshots** (needs the app running on port 8599 and Playwright: `pip install playwright && playwright install chromium`)

```bash
.venv/Scripts/python -m streamlit run app.py --server.headless true --server.port 8599
python scripts/screenshot.py
```

---

## Project structure

```
scouting-report/
├── run_cleaning.py          # Pipeline entry point — cleans all datasets
├── gcp_loader.py            # Uploads to GCS, loads into BigQuery, rebuilds feature tables
├── app.py                   # Streamlit app shell (Scouting Hub): logo, the two pages, footer
├── schema.sql               # Full BigQuery DDL (raw tables + feature tables + percentile views)
├── requirements.txt
├── requirements-dev.txt     # + pytest
├── .streamlit/config.toml   # Dim slate theme (green accent) for native widgets
├── src/
│   ├── fbref_utils.py       # All cleaning, normalisation, and aggregation logic
│   ├── similarity.py        # Similarity model and BigQuery query functions
│   ├── teams_data.py        # The only reader of the team tables (BigQuery or DuckDB)
│   ├── teams_loader.py      # soccer-data team marts -> BigQuery _v2 tables
│   ├── app_pages/           # players.py and teams.py: the two pages (bodies in src/ui/pages.py)
│   └── ui/                  # theme, charts, metric config, cached queries, views (teams_*.py: Teams section), team_visuals.py (a team's pictures), assets/logo.svg
├── tests/                   # pytest + Streamlit AppTest (BigQuery stubbed)
├── scripts/screenshot.py    # Playwright review screenshots
├── scripts/load_team_tables.py  # Teams section: load the team tables into BigQuery
├── docs/screenshots/        # README images
├── cleaned_data/            # Output of run_cleaning.py (gitignored)
├── uncleaned_data_csv/      # Raw FBref CSV exports (gitignored)
└── data_html/               # Raw FBref HTML files for goalkeeping (gitignored)
```

---

## Stack

| Layer | Technology |
|-------|------------|
| Data lake | Google Cloud Storage |
| Data warehouse | BigQuery |
| ETL | Python (pandas, pyarrow) |
| Similarity model | NumPy (cosine similarity) |
| App | Streamlit |
| Charts | Plotly |
| Tests | pytest, Streamlit AppTest |
| Auth | GCP Application Default Credentials |
| Packaging | Docker (`Dockerfile`, `docker-compose.yml`) |

---

## Contributors

Thomas Tsangou and Ajaiah Darlington.

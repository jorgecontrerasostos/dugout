# Dugout

Dugout is a TUI that displays current MLB data from all teams and players.

Data is pulled from the MLB StatsAPI by Dagster, transformed with dbt, stored in DuckDB,
and read by a Textual app.

```
MLB StatsAPI ──▶ Dagster (bronze) ──▶ dbt (silver ▶ gold) ──▶ db/mlb.duckdb ──▶ Textual TUI
```

## Prerequisites

| Tool | Version | Notes |
|---|---|---|
| [uv](https://docs.astral.sh/uv/) | any recent | manages Python, the venv, and all dependencies |
| Python | 3.12.12 | pinned in `.python-version`; `uv` installs it for you |

Everything else (Dagster, dbt-duckdb, Textual, textual-dev, ruff, mypy, pytest) comes from
`pyproject.toml`.

> All commands below run from the **project root** unless stated otherwise. The TUI and the
> DuckDB resource use paths relative to the root (`./db/mlb.duckdb`, `./public/baseball.png`).

## Setup

```bash
uv sync                    # creates .venv and installs deps (+ dev group)

cd dbt
uv run dbt deps            # installs dbt_utils
uv run dbt parse           # writes dbt/target/manifest.json — Dagster needs it to load
cd ..
```

`dbt/profiles.yml` points at `../db/mlb.duckdb`, which is relative to `dbt/` — so always run
`dbt` commands from inside `dbt/`.

## Running the pipeline (Dagster)

```bash
export DAGSTER_HOME="$PWD/.dagster_home"   # keeps run history/schedule state between restarts
uv run dg dev
```

Open <http://localhost:3000>, then fill the database:

1. **`bronze_snapshot_job`** — materializes `teams` and `standings`.
2. **`bronze_partitioned_job`** — materializes `schedule`, `game_feed`, `player_stats` for a
   chosen date partition.
3. **`dbt_job`** — builds the silver and gold models. The `on_bronze_partitioned_success`
   sensor triggers it automatically after step 2 succeeds.

Both bronze jobs are scheduled daily at 06:00 America/New_York while `dg dev` is running.

Sanity check that definitions load without starting the UI:

```bash
uv run dg list defs
```

## Running the TUI

The TUI reads `gold.gold_standings`, `gold.gold_wildcard`, and `silver.silver_teams`, so run the
pipeline at least once first.

```bash
uv run python ui/dugout.py
```

| Key | Action |
|---|---|
| `s` | Standings |
| `w` | Wildcard race |
| `t` | Teams |
| `b` | Back (inside a screen) |
| `d` | Toggle dark mode |
| `Ctrl+q` | Quit |

## TUI development mode

Dev mode gives you live CSS reload (edit `ui/dugout.tcss` and see it instantly) and sends
`print()` / `self.log(...)` output to a separate console instead of swallowing it.

Use **two terminals**, both in the project root:

```bash
# Terminal 1 — the devtools console (start this first)
uv run textual console

# Terminal 2 — the app, connected to the console
uv run textual run --dev ui/dugout.py
```

Useful extras:

```bash
uv run textual console -x SYSTEM -x EVENT     # hide noisy event/system messages
uv run textual console -v                     # verbose: show everything
uv run textual run --dev ui/dugout.py --screenshot 2   # save an SVG screenshot after 2s and exit
```

Python changes (screens, queries) still need a restart of terminal 2; only CSS hot-reloads.

## Checks (same as CI)

```bash
uv run ruff format --check
uv run ruff check
uv run mypy src/
uv run mypy ui/
uv run pytest
```

## Project layout

```
src/dugout/      Dagster code: assets/, jobs/, sensors/, resources/, definitions.py
src/constants.py Shared constants (dbt manifest path, sport id)
dbt/             dbt project: models/silver (stg), models/gold (marts)
ui/              Textual app: dugout.py (entry), screens/, dugout.tcss
db/mlb.duckdb    DuckDB database (git-ignored)
tests/           pytest suite
playground/      API exploration scratch scripts (git-ignored)
```

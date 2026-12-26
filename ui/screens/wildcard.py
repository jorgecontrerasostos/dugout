from collections import defaultdict

import duckdb as dd
from textual.app import ComposeResult
from textual.containers import Container, Vertical
from textual.screen import Screen
from textual.widgets import DataTable, Footer, Header, Label, Static


def format_games_back(games_back: float) -> str:
    """Format signed games back like MLB: -5.5 -> '+5.5', 0 -> '-', 2.5 -> '2.5'."""
    if games_back == 0:
        return "-"
    if games_back < 0:
        return f"+{-games_back}"
    return str(games_back)


class WildcardScreen(Screen):
    BINDINGS = [("b", "app.pop_screen", "Back")]

    def compose(self) -> ComposeResult:
        yield Header()
        yield Label("Wildcard Race", id="wildcard_screen_title")
        yield Container(id="wildcard_container")
        yield Footer()

    def on_mount(self):

        groups = defaultdict(list)

        wildcard_container = self.get_widget_by_id("wildcard_container", Container)

        with dd.connect("./db/mlb.duckdb") as con:
            wildcard = con.sql("""
                SELECT league_name, is_division_leader, team_name, wins, losses, pct,
                       wild_card_games_back, home_split, away_split, run_differential,
                       streak
                FROM gold.gold_wildcard
            """).fetchall()
            cols = [
                "team name",
                "wins",
                "losses",
                "pct",
                "wcgb",
                "home split",
                "away split",
                "run differential",
                "streak",
            ]
            for league, is_division_leader, *row in wildcard:
                row[4] = format_games_back(row[4])
                section = "leader" if is_division_leader else "wildcard"
                groups[league, section].append(row)

            current_league = None
            for group in sorted(groups):
                wildcard_individual_container = Vertical()
                wildcard_table = DataTable(
                    id=group[0].lower().replace(" ", "") + "_" + group[1].lower()
                )
                label_text = (
                    f"{group[0]} Leaders"
                    if group[1] == "leader"
                    else f"{group[0]} Wildcard"
                )

                label_color = "#D50032" if "National League" in group[0] else "#002D72"

                wildcard_table_title = Label(
                    f"[bold {label_color}]{label_text}[/bold {label_color}]"
                )

                if current_league != group[0] and current_league is not None:
                    wildcard_container.mount(Static("-" * self.size.width))

                wildcard_container.mount(wildcard_individual_container)
                wildcard_individual_container.mount(wildcard_table_title)
                wildcard_individual_container.mount(wildcard_table)

                wildcard_table.add_columns(*cols)
                wildcard_table.add_rows(groups[group])
                current_league = group[0]

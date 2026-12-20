from textual.screen import Screen
from textual.widgets import Header, Static, Footer, ListItem, ListView, Label
from textual.containers import Container
from textual.app import ComposeResult

from collections import defaultdict

import duckdb as dd

class TeamListItem(ListItem):
    def __init__(self, team_name: str):
        super().__init__(Label(team_name))
        self.team_name = team_name

class TeamsScreen(Screen):
    BINDINGS = [("b", "app.pop_screen", "Back")]

    def compose(self) -> ComposeResult:
        yield Header()
        yield Static("[bold]Teams[/bold]", id="teams_screen_title")
        yield Container(id="teams_container")
        yield Footer()

    def on_mount(self):

        teams_dict = defaultdict(list)
        teams_container = self.get_widget_by_id("teams_container")

        with dd.connect("./db/mlb.duckdb") as con:
            teams = con.sql("""
            SELECT
                team_name,
                league_name,
                division_name
            FROM silver.silver_teams
            ORDER BY team_name;
            """
            ).fetchall()
            items = []
            for team in teams:
                teams_dict[(team[1], team[2])].append(ListItem(Label(team[0])))

            for team in sorted(teams_dict):
                items.append(ListItem(Label(f"[bold]{team[1]}[/bold]")))
                items.extend(teams_dict[team])
            teams_container.mount(ListView(*items))


    def on_list_view_selected(self, event: ListView.Selected):
        team = event.item.team_name
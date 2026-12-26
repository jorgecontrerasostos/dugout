select
    t.league_name,
    t.team_name,
    s.wins,
    s.losses,
    s.pct,
    s.streak,
    s.is_division_leader,
    s.wild_card_games_back,
    concat(s.home_wins, '-', s.home_losses) as home_split,
    concat(s.away_wins, '-', s.away_losses) as away_split,
    case
        when s.run_differential::int > 0 then concat('+', s.run_differential)
        -- not checking < 0 since it already has a hyphen from source (-7)
        else s.run_differential::varchar
    end::varchar as run_differential
from {{ ref('silver_standings') }} as s
inner join {{ ref('silver_teams') }} as t
    on s.team_id = t.team_id
order by t.league_name asc, s.is_division_leader desc, s.wild_card_games_back asc, s.pct desc

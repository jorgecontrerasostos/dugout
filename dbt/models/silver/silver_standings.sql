select
    standingsType as standings_type,
    league.id as league_id,
    division.id as division_id,
    lastUpdated as last_updated,
    json_extract_string(record, '$.team.name') as team_name,
    json_extract_string(record, '$.team.id') as team_id,
    json_extract_string(record, '$.leagueRecord.wins') as wins,
    json_extract_string(record, '$.leagueRecord.losses') as losses,
    json_extract_string(record, '$.leagueRecord.pct') as pct,
    json_extract_string(record, '$.gamesBack') as games_back,
    -- API sends '+N' for teams holding a wild-card spot (N games ahead of the cutoff),
    -- '-' for division leaders and the cutoff team, and 'N' for teams N games behind.
    -- Stored as signed games back: '+5.5' -> -5.5, '-' -> 0, '2.5' -> 2.5.
    case json_extract_string(record, '$.wildCardGamesBack')
        when '-' then 0
        else replace(json_extract_string(record, '$.wildCardGamesBack'), '+', '-')::float
    end as wild_card_games_back,
    json_extract_string(record, '$.divisionLeader')::boolean as is_division_leader,
    json_extract_string(record, '$.records.splitRecords[0].wins') as home_wins,
    json_extract_string(record, '$.records.splitRecords[0].losses') as home_losses,
    json_extract_string(record, '$.records.splitRecords[1].wins') as away_wins,
    json_extract_string(record, '$.records.splitRecords[1].losses') as away_losses,
    json_extract_string(record, '$.runDifferential') as run_differential,
    json_extract_string(record, '$.streak.streakCode') as streak
from {{ source('bronze', 'standings') }},
    unnest(from_json(teamRecords, '["json"]')) as t (record)

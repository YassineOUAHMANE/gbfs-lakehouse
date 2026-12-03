-- Grain: one row per station per local hour. Out-of-service snapshots are excluded so
-- maintenance does not look like an "empty station" problem.

select
    station_key,
    system_id,
    station_id,
    date_trunc('hour', snapshot_local_at) as hour_local,
    count(*) as n_snapshots,
    avg(bikes_available) as avg_bikes_available,
    min(bikes_available) as min_bikes_available,
    max(bikes_available) as max_bikes_available,
    avg(ebikes_available) as avg_ebikes_available,
    avg(docks_available) as avg_docks_available,
    avg(case when is_empty then 1.0 else 0.0 end) as pct_time_empty,
    avg(case when is_full then 1.0 else 0.0 end) as pct_time_full
from {{ ref('fct_station_status') }}
where is_installed and is_renting
group by all

-- Current version of every station, plus when it was first and last changed.
with history as (
    select * from {{ ref('snap_station_information') }}
),

lifecycle as (
    select
        system_id,
        station_id,
        min(dbt_valid_from) as first_seen_at,
        count(*) as n_versions
    from history
    group by system_id, station_id
)

select
    md5(h.system_id || '|' || h.station_id) as station_key,
    h.system_id,
    h.station_id,
    h.station_name,
    h.lat,
    h.lon,
    h.capacity,
    h.dbt_valid_to is null as is_active,
    l.first_seen_at,
    h.dbt_valid_from as current_version_since,
    l.n_versions
from history as h
inner join lifecycle as l using (system_id, station_id)
-- latest version per station (active ones have dbt_valid_to = null)
qualify row_number() over (
    partition by h.system_id, h.station_id order by h.dbt_valid_from desc
) = 1

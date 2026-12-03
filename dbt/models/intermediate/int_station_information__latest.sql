-- Stations present in the *latest* snapshot of each system: the input of the SCD2 snapshot.
-- A station missing from the latest feed is considered removed (hard_deletes: invalidate).
with info as (
    select * from {{ ref('stg_gbfs__station_information') }}
),

latest_per_system as (
    select system_id, max(snapshot_at) as snapshot_at
    from info
    group by system_id
)

select
    info.system_id,
    info.station_id,
    info.station_name,
    info.lat,
    info.lon,
    info.capacity,
    info.snapshot_at
from info
inner join latest_per_system using (system_id, snapshot_at)
qualify row_number() over (
    partition by info.system_id, info.station_id order by info.ingested_at desc
) = 1

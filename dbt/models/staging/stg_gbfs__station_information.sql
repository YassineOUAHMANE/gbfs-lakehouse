with source as (
    select * from {{ source('bronze', 'station_information') }}
)

select
    system_id,
    station_id,
    trim(name) as station_name,
    round(lat, 6) as lat,
    round(lon, 6) as lon,
    cast(capacity as integer) as capacity,
    feed_last_updated as snapshot_at,
    ingested_at
from source

with source as (
    select * from {{ source('bronze', 'station_status') }}
)

select
    system_id,
    station_id,
    cast(num_bikes_available as integer) as bikes_available,
    cast(num_ebikes_available as integer) as ebikes_available,
    cast(num_docks_available as integer) as docks_available,
    is_installed,
    is_renting,
    is_returning,
    last_reported,
    feed_last_updated as snapshot_at,
    ingested_at
from source

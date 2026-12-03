-- One row per system: its most recently published metadata.
with source as (
    select * from {{ source('bronze', 'system_information') }}
)

select
    system_id,
    name as system_name,
    timezone,
    operator,
    feed_last_updated as snapshot_at
from source
qualify row_number() over (partition by system_id order by feed_last_updated desc) = 1

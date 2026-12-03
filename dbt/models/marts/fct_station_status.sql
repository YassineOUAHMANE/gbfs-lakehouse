{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['system_id', 'station_id', 'snapshot_at'],
    )
}}

-- Grain: one row per station per *distinct* feed snapshot. Re-polls of an unchanged feed
-- and late re-ingestions are de-duplicated; only newly ingested rows are processed.

with status as (
    select * from {{ ref('stg_gbfs__station_status') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), timestamptz '1970-01-01') from {{ this }})
    {% endif %}
),

deduped as (
    select *
    from status
    qualify row_number() over (
        partition by system_id, station_id, snapshot_at order by ingested_at desc
    ) = 1
),

systems as (
    select system_id, timezone from {{ ref('dim_system') }}
)

select
    md5(d.system_id || '|' || d.station_id) as station_key,
    d.system_id,
    d.station_id,
    d.snapshot_at,
    timezone(s.timezone, d.snapshot_at) as snapshot_local_at,
    d.bikes_available,
    d.ebikes_available,
    d.bikes_available - coalesce(d.ebikes_available, 0) as mechanical_bikes_available,
    d.docks_available,
    d.is_installed,
    d.is_renting,
    d.is_returning,
    d.bikes_available <= {{ var('empty_threshold') }} as is_empty,
    coalesce(d.docks_available <= {{ var('full_threshold') }}, false) as is_full,
    d.ingested_at
from deduped as d
inner join systems as s using (system_id)

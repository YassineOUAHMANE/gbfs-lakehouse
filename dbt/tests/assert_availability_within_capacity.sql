-- Bikes + free docks should never exceed the station's capacity (small tolerance for
-- operators that count bikes parked on overflow racks). Warn-only: real feeds do this.
{{ config(severity='warn') }}

select f.system_id, f.station_id, f.snapshot_at, f.bikes_available, f.docks_available, s.capacity
from {{ ref('fct_station_status') }} as f
inner join {{ ref('dim_station') }} as s using (station_key)
where s.capacity is not null
  and f.bikes_available + coalesce(f.docks_available, 0) > s.capacity + 2

-- Business question: where should the operator send rebalancing trucks, and when?
-- Grain: station x day type (weekday/weekend) x period (morning peak, evening peak, off-peak).

with hourly as (
    select
        *,
        case when dayofweek(hour_local) in (0, 6) then 'weekend' else 'weekday' end as day_type,
        case
            when hour(hour_local) between 7 and 9 then 'morning_peak'
            when hour(hour_local) between 17 and 19 then 'evening_peak'
            else 'off_peak'
        end as period
    from {{ ref('fct_station_availability_hourly') }}
),

aggregated as (
    select
        station_key,
        system_id,
        day_type,
        period,
        sum(n_snapshots) as n_snapshots,
        -- weight by snapshot count so sparse hours do not dominate
        sum(pct_time_empty * n_snapshots) / sum(n_snapshots) as pct_time_empty,
        sum(pct_time_full * n_snapshots) / sum(n_snapshots) as pct_time_full,
        avg(avg_bikes_available) as avg_bikes_available
    from hourly
    group by all
)

select
    a.station_key,
    a.system_id,
    st.station_id,
    st.station_name,
    st.lat,
    st.lon,
    st.capacity,
    a.day_type,
    a.period,
    a.n_snapshots,
    round(a.pct_time_empty, 4) as pct_time_empty,
    round(a.pct_time_full, 4) as pct_time_full,
    round(a.avg_bikes_available, 2) as avg_bikes_available,
    case
        when a.pct_time_empty >= {{ var('rebalancing_trigger') }}
            and a.pct_time_empty >= a.pct_time_full then 'needs_bikes'
        when a.pct_time_full >= {{ var('rebalancing_trigger') }} then 'needs_docks'
        else 'balanced'
    end as rebalancing_need,
    rank() over (
        partition by a.system_id, a.day_type, a.period
        order by greatest(a.pct_time_empty, a.pct_time_full) desc
    ) as priority_rank
from aggregated as a
inner join {{ ref('dim_station') }} as st using (station_key)
where st.is_active

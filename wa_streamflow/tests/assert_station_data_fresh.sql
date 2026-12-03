-- Stale data: every station's latest day WITH A VALUE must be no more than
-- dq_max_staleness_days days before the as-of date (today in Perth by default).
-- Driven from dim_station so a station with no values at all also fails.
-- BoM's normal lag is about 3 days (profiled 3 Dec 2026).

{{ config(severity = 'error', tags = ['data_quality']) }}

with latest as (

    select
        station_no,
        max(iff(not is_missing, reading_date, null)) as last_valued_date
    from {{ ref('fct_daily_discharge') }}
    group by station_no

)

select
    s.station_no,
    l.last_valued_date,
    {{ dq_as_of_date() }}                                          as as_of_date,
    datediff('day', l.last_valued_date, {{ dq_as_of_date() }})     as days_since_value
from {{ ref('dim_station') }} s
left join latest l
    on l.station_no = s.station_no
where l.last_valued_date is null
   or datediff('day', l.last_valued_date, {{ dq_as_of_date() }}) > {{ var('dq_max_staleness_days') }}

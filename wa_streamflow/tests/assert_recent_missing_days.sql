-- Missing days (recent values): a station fails if it has more than
-- dq_max_recent_missing_days days without a value in the dq_recent_window_days
-- days up to its latest valued date.
-- The window ends at the latest valued date, not today, so BoM's normal reporting
-- lag (placeholder rows with no value yet) is left to the staleness check.

{{ config(severity = 'error', tags = ['data_quality']) }}

with last_valued as (

    select
        station_no,
        max(iff(not is_missing, reading_date, null)) as last_valued_date
    from {{ ref('fct_daily_discharge') }}
    group by station_no

)

select
    f.station_no,
    l.last_valued_date,
    count_if(f.is_missing) as missing_days
from {{ ref('fct_daily_discharge') }} f
inner join last_valued l
    on l.station_no = f.station_no
where f.reading_date >  dateadd('day', -{{ var('dq_recent_window_days') }}, l.last_valued_date)
  and f.reading_date <= l.last_valued_date
group by f.station_no, l.last_valued_date
having count_if(f.is_missing) > {{ var('dq_max_recent_missing_days') }}

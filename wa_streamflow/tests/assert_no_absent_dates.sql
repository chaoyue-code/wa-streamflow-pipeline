-- Missing days (structural): every station's series must have one row for every
-- calendar day between its first and last date. Ingestion keeps days with no value
-- as rows (is_missing = true), so an absent date means rows were lost in the
-- pipeline, not just a gap in BoM's record.
-- Returns one row per station with absent dates. Any row fails the test.

{{ config(severity = 'error', tags = ['data_quality']) }}

select
    station_no,
    min(reading_date)                                            as first_date,
    max(reading_date)                                            as last_date,
    count(distinct reading_date)                                 as distinct_days,
    datediff('day', min(reading_date), max(reading_date)) + 1    as expected_days
from {{ ref('fct_daily_discharge') }}
group by station_no
having count(distinct reading_date)
       <> datediff('day', min(reading_date), max(reading_date)) + 1

# wa_streamflow (dbt project)

The dbt Core project for the WA Streamflow Pipeline. It transforms raw BoM discharge and DWER station data in Snowflake into tested marts.
For the project question, data sources and architecture, see the [main README](../README.md).

## Layers
| Layer | Models | Materialisation | Purpose |
|---|---|---|---|
| Staging | `stg_bom__discharge`, `stg_dwer__stations` | View | Flatten raw JSON, cast types, convert to Perth dates, keep the latest ingested row per station and day |
| Intermediate | `int_station_water_year` | View | Water year start month per station (BoM HRS rule: the month with the lowest average flow) |
| Marts | `fct_daily_discharge`, `dim_station`, `agg_annual_flow` | Table (`MARTS` schema) | Daily fact, station dimension, annual flow and runoff depth per water year |

Seed: `bom_quality_codes` maps BoM quality codes to grades and works as a small dimension.

## Tests
36 data tests, all passing (`dbt build`):
- **Grain:** station plus date is unique in the fact table, and station plus water year is unique in the annual table
- **Keys:** `unique` and `not_null` on station keys, plus `relationships` from the fact and annual tables to `dim_station`
- **Quality codes:** `accepted_values`, plus a `relationships` test to the seed
- **Ranges:** water year start month between 1 and 12, discharge of 0 or more on non-missing days, completeness between 0 and 1
- **DWER join check:** coordinates and catchment area are not null, and the coordinates fall inside WA
- **Data quality (tag `data_quality`):** three singular tests in `tests/` that fail the run on absent dates, too many recent days without a value, or a station whose latest value is more than 7 days old. See the [main README](../README.md#data-quality-checks-fail-the-run) for how each was proved to fail

Generic tests are defined in the `_*.yml` files next to each layer; the data quality checks are SQL files in `tests/`. They use [dbt_utils](https://github.com/dbt-labs/dbt-utils).

## How to run
```bash
pip install -r requirements.txt
dbt deps      # installs dbt_utils
dbt build     # seeds, models and tests in dependency order
dbt test --select tag:data_quality                                    # just the data quality checks
dbt test --select tag:data_quality --vars '{dq_as_of_date: "2027-03-01"}'   # simulate stale data (should fail)
```
You need a `wa_streamflow` profile in `~/.dbt/profiles.yml` with Snowflake key-pair authentication (not committed).

## Variables
| Variable | Default | Used in |
|---|---|---|
| `min_completeness_pct` | 0.95 | `agg_annual_flow.is_complete_year` |
| `dq_max_staleness_days` | 7 | `assert_station_data_fresh` |
| `dq_recent_window_days` | 30 | `assert_recent_missing_days` |
| `dq_max_recent_missing_days` | 3 | `assert_recent_missing_days` |
| `dq_as_of_date` | empty (today in Perth) | `assert_station_data_fresh`, via the `dq_as_of_date()` macro |

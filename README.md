# Project Meridian — Package 15: Meridian Weather Intelligence

Trainee: saptarshiabeer2004@gmail.com · Catalog: `meridian_t15` · Source theme: cross-domain correlation (samples.accuweather + samples.nycctaxi)

## What is built

| Asset | Type | What it does |
| --- | --- | --- |
| Phase 0 - Initial Setup | query | Catalog `meridian_t15`, schemas landing/bronze/silver/gold/gov/ops, volume landing.raw_files |
| Phase 1 - landing simulator | notebook | Lands the batch CSVs into `/Volumes/meridian_t15/landing/raw_files/{daily,hourly,city,taxi_daily}/batch=00N` (widget-parameterised, batches 1–3 all landed) |
| meridian_t15_pipeline | Lakeflow SDP | bronze.py (Auto Loader streams → bronze STs with _source_file/_ingested_at/_batch_id), silver.py (dedupe + quarantine to ops, SCD2 `city_scd2` via AUTO CDC), gold.py (star schema) |
| Verification & Validation | notebook | bronze→silver→quarantine balance, SCD2 history for New York, governance checks 1–3 |
| Phase 3 - Metric View | query notebook | `gold.mv_weather_impact` metric view (YAML) + reconciliation queries |
| Phase 4 - Governance | query | gov entitlement tables + row-filter/mask UDFs + `ALTER MATERIALIZED VIEW` attachments + verification |
| Phase 5 - Monthly heat days per city | visual data prep | The visual data prep question: monthly heat-day count per city (skipped — see deviations) |
| meridian_t15_bundle | DAB | Dev/prod Declarative Automation Bundle: pipeline + 5-step job (governance → landing → pipeline update → metric-view check → quality gate), dashboards, `bundle deploy` versions 5–6 (dev) and 1 (prod) |
| Meridian - KPIs by country / daily weather detail / high taxi demand days | queries | Three parameterised saved queries (text / date-range / number params; the KPI query uses MEASURE()) |
| Meridian Weather Intelligence KPI | dashboard | 4 KPI counters, country filter + date-range filter, monthly trend, country breakdown, detail table, KPI definitions; published with per-viewer credentials; refreshes daily 06:30 UTC (after the 05:00 job) |
| Meridian Operations | dashboard | Two pages, 17 widgets: run health (job runs, failures, pipeline updates, event log, quality-gate history incl. the deliberate failure, expectation outcomes) and cost & usage (project DBUs, warehouse query volume, slowest queries) |
| Meridian - quality gate failure | alert | Hourly alert: any FAIL row in ops.quality_results in the last 24 hours |
| Meridian Weather Intelligence | Genie agent | Over mv_weather_impact + dim_city + fct_weather_daily + fct_taxi_demand_daily; general instruction, 4 example SQLs, 5 sample questions, 5 benchmarks — benchmarked 5/5 correct |

## Star schema (gold)

- `gold.dim_city` — grain: one row per **city version** (SCD Type 2, 70 rows / 50 cities). Surrogate `city_version_key`, stable `city_key`, `valid_from`/`valid_to`, `is_current`.
- `gold.dim_date` — one row per calendar date (month_start, weekday, is_weekend).
- `gold.fct_weather_daily` — grain: one row per city and forecast date. Carries `is_heat_day` (max_temp_c >= the city's heat threshold **valid that day**), hourly-vs-daily reconciliation columns (`hours_available`, `hourly_max/min_temp_c`, `is_consistent` = hourly extremes within 1 °C on a complete 24-hour day) and the taxi lookup (`trip_count`, `baseline_trips`).
- `gold.fct_weather_hourly` — one row per city and local hour.
- `gold.fct_taxi_demand_daily` — New York only: trips vs weekday baseline (`baseline_trips` excludes the Presidents' Day holiday 2016-02-15), `demand_index`, `weather_band`.

Every fact joins to the city dimension **point-in-time**: the version whose `[valid_from, valid_to)` window contains the fact date (see `point_in_time()` in gold.py). City attributes changed across the three landed batches, so history has more than two versions.

## Metric view

`gold.mv_weather_impact` (YAML) defines the KPIs once for every tool: heat_days, heat_day_rate, total_precipitation_mm, avg_temperature_range_c, consistency_rate, weather_adjusted_taxi_demand, with dimensions country_code, city_name, forecast_date, forecast_month, priority_tier. Reconciliation: `MEASURE(heat_days)` = 336 and `MEASURE(consistency_rate)` = 1.0 match the raw sums over `gold.fct_weather_daily`.

### KPI definitions

* **heat_days** — `SUM(is_heat_day)`: city-days at or above that city's heat threshold *valid that day* (point-in-time to `dim_city`).
* **heat_day_rate** — heat days ÷ city-days (`SUM(is_heat_day) / NULLIF(COUNT(*), 0)`).
* **total_precipitation_mm** — liquid precipitation summed in millimetres.
* **avg_temperature_range_c** — average of (daily max − daily min) in °C.
* **consistency_rate** — share of complete 24-hour days whose hourly extremes agree with the daily values within 1 °C.
* **weather_adjusted_taxi_demand** — New York trips over the weekday baseline (illustrative; dates shifted, see caveats).

Every consumer (dashboards, saved queries, Genie agent, the job's metric-view check) reads these through `MEASURE()`, so no tool can disagree with the definition.

## Silver contract

`silver.py` is the only writer of the silver layer; the contract each bronze row passes through:

1. **Deduplication** — one surviving row per natural key per batch; the loser is not dropped but quarantined.
2. **Typed via `try_cast`** — columns are cast, never hard-failed; unparseable values null out and the row is flagged by the expectations below.
3. **Expectations (`expect_all_or_drop`)** — required keys and non-null critical fields; failing rows go to the quarantine materialized views in `ops` (visible on the Operations dashboard), keeping bronze→silver row accounting exact (verified in the Tests notebook).
4. **City history is append-only** — `city_scd2` is maintained by AUTO CDC flow: changed city attributes produce a *new version* (valid_from/valid_to), never an overwrite.
5. **Gold is derived, never hand-edited** — sha2 surrogate keys, point-in-time joins to the city version valid on the fact date.

After a full pipeline refresh, re-apply the row filter/mask attachments (`governance_setup` notebook does this) and confirm via `information_schema.row_filters` / `column_masks`.

## Governance (Phase 4)

Model: `gov.country_region` (43 countries → americas 9 / emea 19 / apac 15), `gov.entitlement` (grantee = user email or account group; `level='region'` grants every nation in the region — the country-to-city hierarchy — `level='country'` grants one nation), `gov.geo_precision` (tier per principal).

- Row filter `gov.country_row_filter(p_country_code)` — attached to all four gold MVs. Returns TRUE only when the invoker holds a country grant on that country or a region grant containing it.
- Column mask `gov.mask_coordinate(value)` — attached to `dim_city.latitude` and `.longitude`. Rounds by entitlement tier instead of nulling (advanced challenge 3): `precise` = full value, `city` = 1 decimal (~11 km), no row = 0 decimals (~111 km, fail closed but usable).

### Governed tags (classification)

Three governed tag policies were created through the tag-policies REST API (`POST /api/2.1/tag-policies`), each with a fixed allowed-value list: `sensitivity` (public / internal / sensitive), `pii_type` (none / location / date) and `layer` (landing / bronze / silver / gold / gov / ops). They are applied to all six project schemas and to every coordinate column in bronze, silver and gold (14 column tags). The classification audit in the Phase 4 query joins `column_tags` to `column_masks` and shows every sensitive column is either MASKED at gold or upstream of the governed layer — no unmasked findings.

## Verification performed

- `information_schema.row_filters` lists the filter on dim_city, fct_weather_daily, fct_weather_hourly, fct_taxi_demand_daily; `column_masks` lists both coordinate columns.
- Read-only harness functions `gov.country_visible_as` / `gov.mask_coordinate_as` evaluate the same logic per principal: americas_analysts sees `us` but not `fr`; emea_analysts sees `fr` but not `us`; india_ops sees only `in`. Mask: 40.779 → 40.779 (precise) / 40.8 (city) / 41 (no tier).
- Metric view still reconciles with the fact table after governance: both return heat_days = 336, consistency_rate = 1.0.
- Live enforcement as a *restricted* user could not be demonstrated from this account (revoking my own grants was not permitted); the harness functions stand in for that check. Sign in with `americas_analysts` group membership to see the filter bite live.

## Differences from the package / known caveats

1. **Facts are materialized views, not tables.** The pipeline publishes gold as MVs, so `ALTER TABLE ... SET ROW FILTER` fails (`EXPECT_TABLE_NOT_VIEW`); the documented `ALTER MATERIALIZED VIEW ... SET ROW FILTER` / `ALTER COLUMN ... SET MASK` form is used instead.
2. **Row filter must be re-applied after a pipeline full refresh** if a refresh rewrites the MV metadata; verify with `information_schema.row_filters`.
3. **Function-parameter shadowing gotcha (fixed):** a row-filter parameter named `country_code` collides with the join column `cr.country_code` inside the EXISTS subquery — the correlation silently drops and any holder of one region grant could read every region. Parameters are prefixed `p_`; keep it that way.
4. **Date alignment:** the NYC taxi sample covers 2016-01/02 and is shifted by 3073 days (weekday-preserving) to line up with the 2024-07-11..26 AccuWeather forecast window; `weather_adjusted_taxi_demand` and the weather/taxi join are therefore illustrative, as the package allows.
5. **New York coverage:** the forecast data does include New York (`us / new york`), so the cross-domain join is real; the taxi fact is date-grain only (no borough).
6. **Masks round, never null:** users without a `geo_precision` row still see coordinates rounded to whole degrees (fail closed but usable), per the package's numeric-masking instruction.
7. Governance is enforced on the gold layer; bronze/silver stay unfiltered so the pipeline and quarantine logic keep working.
8. **Lakeflow Designer visual data prep was skipped** (user decision recorded during planning): the Phase 5 question is answered by the metric view / SQL reference above instead of a Designer visual prep.
9. **The bundle lives in workspace files, not a Git folder** (user decision): the Git remote link is left as the user's step; bundle files are source-controlled only by DAB deployment versions.
10. **Genie cannot read the row-filtered gold tables directly** (its query executor cannot SELECT `gov.entitlement`, which the row filter reads): all KPI benchmarks pass through the metric view (which the filter does not block); a broader fix — GRANT SELECT on the gov tables to a consumer group — is written but awaits explicit confirmation.
11. **Prod target created a second pipeline** (bundle deployment binds are per-target): `meridian_t15_pipeline` id `f81c1f16-…` was created by the prod deploy alongside the dev-bound `e59595fc-…`. The intended single-pipeline layout (unbind the duplicate, delete it, rebind prod to `e59595fc-…`, then let one scheduled run fire) is prepared but awaits confirmation; until then the prod schedule is PAUSED so no run hits the wrong pipeline.
12. Scheduled-run demo method: temporarily set the prod cron a few minutes out, let one run complete, then pause and restore `0 0 5 * * ?` UTC.

## Security model

* **Consumers are granted SELECT on gold only** (and the ops quality tables for the dashboards); bronze/silver remain pipeline-internal.
* **Row filter `gov.country_row_filter`** on the four gold facts; **mask `gov.mask_coordinate`** on `dim_city` latitude/longitude; both evaluate per invoking principal.
* **Tags** classify every schema and coordinate column (sensitivity / pii_type / layer) through governed tag policies.
* **Dashboards are published with per-viewer credentials** (`embed_credentials: false`): each viewer's own entitlement applies; the KPI dashboard refresh schedule also runs as the viewer. To email other people from a schedule, republish with embedded credentials first.
* **Genie agent** answers with the user's own permissions; KPI questions are routed through the metric view.
* **Alert** runs hourly on the Serverless Starter Warehouse and emails on any quality-gate failure.
* The job's failure notification goes to the trainee email; job and pipeline run under the deployer's identity.

## Documentation used

* Declarative Automation Bundles — production targets require `workspace.root_path`: https://docs.databricks.com/en/dev-tools/bundles/settings.html
* Row filters and column masks (incl. `ALTER MATERIALIZED VIEW` forms): https://docs.databricks.com/en/unity-catalog/column-masks-and-row-filters.html
* Metric views and MEASURE(): https://docs.databricks.com/en/data-governance/unity-catalog/metric-views.html
* Governed tag policies REST API: https://docs.databricks.com/en/data-governance/unity-catalog/tags.html
* Genie Agents API — serialized_space schema, benchmarks, conversation API: https://docs.databricks.com/en/genie-agents/conversation-api/
* Genie + row filters/column masks: https://docs.databricks.com/en/genie-agents/concepts/
* System tables (job_run_timeline, pipeline_events, billing.usage, query.history): https://docs.databricks.com/en/admin/system-tables/
* Lakeview dashboards publish/schedule REST API: https://docs.databricks.com/en/dashboards/
* Jobs repair-run (rerun only failed tasks): https://docs.databricks.com/en/jobs/runs/

## Visual data prep answer (reference)

Monthly heat-day count per city (from the metric view dimensions/measures): only July 2024 exists in the forecast window. Peak cities — cairo/delhi/baghdad/karachi/riyadh/tehran/hanoi 15 heat days, madrid/kolkata/taipei 14, shanghai/singapore 13; temperate cities 0. Validate the visual data prep output against `SELECT country_code, city_name, DATE_TRUNC('MONTH', forecast_date) AS forecast_month, SUM(is_heat_day) FROM gold.fct_weather_daily GROUP BY ALL`.

## Power BI (guidance — the report build is left to you)

**Connection.** In Power BI Desktop: Get Data → *Databricks* (or *Azure Databricks*). Server: `https://dbc-d6fd8f2b-afa2.cloud.databricks.com`; HTTP path: the SQL warehouse *Serverless Starter Warehouse* (`eb7b98798d967427` — copy the exact path from the warehouse's *Connection details* tab). Authenticate with Microsoft Entra SSO (your user) or a PAT; in the Power BI service, prefer a service principal with OAuth so no PAT is stored.

**Import mode, not DirectQuery.** The Starter Warehouse is a shared 2X-Small: DirectQuery would forward every visual interaction to it (and to nothing when it auto-stops, adding cold-start latency to every click). Gold is tiny (750 daily fact rows), so Import is unambiguous: one refresh reads everything, visuals are instant, and the warehouse only pays for the refresh. Use DirectQuery only if per-viewer row filtering must be evaluated live (see below).

**Metric view / DAX reconciliation.** Import the KPI table with a native SQL query, not by recomputing KPIs in DAX: `SELECT country_code, city_name, forecast_date, MEASURE(heat_days), MEASURE(heat_day_rate), MEASURE(total_precipitation_mm), MEASURE(avg_temperature_range_c) FROM meridian_t15.gold.mv_weather_impact GROUP BY ALL`. The single definition stays in the metric view; if you must build a DAX measure, validate it against the same query (both must return heat_days = 336, consistency_rate = 1.0) and prefer passing the pre-aggregated value through rather than re-deriving `is_heat_day` logic.

**Row filters and masks under Import.** Import snapshots data as the *refreshing* identity, so the row filter and coordinate mask are applied once at refresh time, not per viewer. If the shared report must enforce per-analyst entitlement, either use DirectQuery with SSO (row filter evaluated per viewer, at the cost above) or publish one report per entitlement group. Never hand-filter in DAX as a substitute — the UC row filter is the control.

**Restricted refresh and token hygiene.** Schedule refresh in the Power BI service once daily after the 05:00 UTC job (data lands by ~05:10 UTC), so the warehouse is warm and the quality gate has passed. Scope the refresh credential to a service principal whose `gov.entitlement` row matches the intended report scope. Store credentials only in the PBI credential store — never in the .pbip, M queries, or source control; rotate PATs if used, and avoid embedding tokens in connection strings at all.

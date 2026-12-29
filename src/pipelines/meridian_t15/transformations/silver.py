# Project Meridian: Silver layer (typed, validated, deduplicated, historised)
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = spark.conf.get("meridian_t15", "meridian_t15")
LINEAGE = ["_source_file", "_ingested_at", "_batch_id"]


def cast(name, dtype, alias=None):
    return F.expr(f"try_cast(`{name}` as {dtype})").alias(alias or name)


def cast_like(source_table, renames):
    """Cast every Bronze string column to the type it has in the source system."""
    fields = spark.table(source_table).schema.fields
    return [cast(f.name, f.dataType.simpleString(), renames.get(f.name)) for f in fields]


def bronze(entity):
    return spark.read.table(f"{CATALOG}.bronze.{entity}")


DAILY_NAMES = {
    "date": "forecast_date",
    "temperature_max": "max_temp_c",
    "temperature_min": "min_temp_c",
    "temperature_avg": "avg_temp_c",
    "precipitation_lwe_total": "precipitation_mm",
}
HOURLY_NAMES = {
    "datetime_valid_local": "forecast_hour_local",
    "temperature": "temp_c",
    "precipitation_lwe": "precipitation_mm",
}


def define_fact(entity, table, typed, keys, drop_rules, warn_rules):
    # A rule that evaluates to NULL counts as a failure
    rules = {name: f"coalesce({expr}, false)" for name, expr in drop_rules.items()}

    @dp.temporary_view(name=f"stg_{entity}")
    def staged():
        return typed()

    # Invalid rows leave before deduplication, so a bad copy can't replace a good one
    @dp.temporary_view(name=f"valid_{entity}")
    @dp.expect_all_or_drop(rules)
    def valid():
        return spark.read.table(f"stg_{entity}")

    @dp.materialized_view(name=f"{CATALOG}.silver.{table}",
                          comment=f"One row per {', '.join(keys)}")
    @dp.expect_all(warn_rules)
    def deduplicated():
        latest = Window.partitionBy(*keys).orderBy(
            F.desc("_batch_id"), F.desc("_ingested_at"), F.desc("_source_file"))
        return (spark.read.table(f"valid_{entity}")
                .withColumn("_rn", F.row_number().over(latest))
                .filter("_rn = 1").drop("_rn"))

    @dp.materialized_view(name=f"{CATALOG}.ops.quarantine_{table}",
                          comment="Rows rejected from Silver, with the rules they failed")
    def quarantine():
        failed = F.array_compact(F.array(*[
            F.when(~F.expr(expr), F.lit(name)) for name, expr in rules.items()]))
        return (spark.read.table(f"stg_{entity}")
                .withColumn("_failed_rules", failed)
                .filter(F.size("_failed_rules") > 0))


define_fact(
    "daily", "weather_daily",
    lambda: bronze("daily").select(
        *cast_like("samples.accuweather.forecast_daily_calendar_metric", DAILY_NAMES), *LINEAGE),
    keys=["country_code", "city_name", "forecast_date"],
    drop_rules={
        "valid_key": "city_name IS NOT NULL AND country_code IS NOT NULL AND forecast_date IS NOT NULL",
        "temp_order": "min_temp_c <= max_temp_c",
        "temp_range": "min_temp_c >= -90 AND max_temp_c <= 60",
        "precip_non_negative": "precipitation_mm >= 0",
        "valid_coordinates": "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
    },
    warn_rules={"avg_within_extremes": "avg_temp_c BETWEEN min_temp_c AND max_temp_c"},
)

define_fact(
    "hourly", "weather_hourly",
    lambda: bronze("hourly").select(
        *cast_like("samples.accuweather.forecast_hourly_metric", HOURLY_NAMES), *LINEAGE),
    keys=["country_code", "city_name", "forecast_hour_local"],
    drop_rules={
        "valid_key": "city_name IS NOT NULL AND country_code IS NOT NULL AND forecast_hour_local IS NOT NULL",
        "temp_range": "temp_c BETWEEN -90 AND 60",
        "precip_non_negative": "precipitation_mm >= 0",
        "valid_coordinates": "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
    },
    warn_rules={"humidity_percent": "humidity_relative BETWEEN 0 AND 100"},
)

define_fact(
    "taxi_daily", "taxi_daily",
    lambda: bronze("taxi_daily").select(
        cast("trip_date", "date", "source_trip_date"),
        cast("aligned_weather_date", "date", "forecast_date"),
        cast("trip_count", "bigint"),
        cast("avg_trip_distance", "double"),
        cast("total_fare", "double", "total_fare_usd"),
        *LINEAGE),
    keys=["forecast_date"],
    drop_rules={
        "valid_key": "forecast_date IS NOT NULL",
        "positive_trips": "trip_count > 0",
        "non_negative_fare": "total_fare_usd >= 0",
    },
    warn_rules={"plausible_distance": "avg_trip_distance BETWEEN 0 AND 50"},
)


# City reference: SCD Type 2 through AUTO CDC
@dp.temporary_view(name="city_changes")
@dp.expect_or_drop("valid_key", "city_name IS NOT NULL")
@dp.expect_or_fail("valid_country_code", "coalesce(country_code RLIKE '^[A-Za-z]{2}$', false)")
def city_changes():
    return spark.readStream.table(f"{CATALOG}.bronze.city").select(
        "city_name", "country_code",
        cast("latitude", "double"), cast("longitude", "double"),
        "ops_zone", cast("heat_threshold_c", "double"), "priority_tier",
        cast("effective_date", "date"))


dp.create_streaming_table(
    name=f"{CATALOG}.silver.city_scd2",
    comment="One row per city version (SCD Type 2)")

dp.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.city_scd2",
    source="city_changes",
    keys=["country_code", "city_name"],
    sequence_by=F.col("effective_date"),
    except_column_list=["effective_date"],
    stored_as_scd_type=2,
)

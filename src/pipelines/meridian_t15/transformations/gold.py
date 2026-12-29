# Project Meridian: Gold layer (star schema)
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = spark.conf.get("meridian_t15", "meridian_t15")
CITY = ["country_code", "city_name"]


def silver(table):
    return spark.read.table(f"{CATALOG}.silver.{table}")


def note(column, comment):
    return F.col(column).alias(column, metadata={"comment": comment})


@dp.temporary_view(name="city_versions")
def city_versions():
    return silver("city_scd2").select(
        "*",
        F.sha2(F.concat_ws("|", *CITY), 256).alias("city_key"),
        F.sha2(F.concat_ws("|", *CITY, F.col("__START_AT").cast("string")), 256).alias("city_version_key"),
        F.col("__START_AT").alias("valid_from"),
        F.col("__END_AT").alias("valid_to"),
    )


def point_in_time(facts, date_column):
    """Join each fact to the city version that was valid on its date."""
    v = spark.read.table("city_versions").select(
        *CITY, "city_version_key", "heat_threshold_c", "valid_from", "valid_to")
    condition = (
        (facts.country_code == v.country_code) & (facts.city_name == v.city_name)
        & (facts[date_column] >= v.valid_from)
        & (v.valid_to.isNull() | (facts[date_column] < v.valid_to)))
    return (facts.join(v, condition, "left")
            .drop(v.country_code).drop(v.city_name).drop("valid_from", "valid_to"))


@dp.materialized_view(name=f"{CATALOG}.gold.dim_city", comment="Grain: one row per city version")
def dim_city():
    return spark.read.table("city_versions").select(
        note("city_version_key", "Surrogate key of this city version"),
        note("city_key", "Stable key of the city"),
        "country_code", "city_name", "latitude", "longitude",
        "ops_zone", "heat_threshold_c", "priority_tier",
        "valid_from", "valid_to",
        F.col("valid_to").isNull().alias("is_current"))


@dp.materialized_view(name=f"{CATALOG}.gold.dim_date", comment="Grain: one row per calendar date")
def dim_date():
    dates = (silver("weather_daily").select("forecast_date")
             .union(silver("weather_hourly").select(F.to_date("forecast_hour_local")))
             .distinct())
    return dates.select(
        note("forecast_date", "Calendar date"),
        F.trunc("forecast_date", "month").alias("month_start"),
        F.date_format("forecast_date", "EEEE").alias("weekday"),
        F.dayofweek("forecast_date").isin(1, 7).alias("is_weekend"))


@dp.materialized_view(name=f"{CATALOG}.gold.fct_weather_hourly", comment="Grain: one row per city and local hour")
def fct_weather_hourly():
    hourly = silver("weather_hourly").select(
        *CITY, F.to_date("forecast_hour_local").alias("forecast_date"),
        "forecast_hour_local", "temp_c", "precipitation_mm")
    return point_in_time(hourly, "forecast_date").drop("heat_threshold_c")


@dp.materialized_view(name=f"{CATALOG}.gold.fct_taxi_demand_daily", comment="Grain: one row per date, New York only")
def fct_taxi_demand_daily():
    weather = (silver("weather_daily")
               .filter("country_code = 'us' AND city_name = 'new york'")
               .select("forecast_date", "max_temp_c", "precipitation_mm"))
    holiday = F.col("source_trip_date") == F.lit("2016-02-15").cast("date")
    weekday = Window.partitionBy(F.dayofweek("forecast_date"))
    return (silver("taxi_daily").join(weather, "forecast_date", "left")
            .withColumn("is_holiday", holiday)
            .withColumn("baseline_trips", F.avg(F.when(~holiday, F.col("trip_count"))).over(weekday))
            .select(
                F.lit("us").alias("country_code"), F.lit("new york").alias("city_name"),
                "forecast_date", "source_trip_date", "trip_count", "baseline_trips", "is_holiday",
                (F.col("trip_count") / F.col("baseline_trips")).alias("demand_index"),
                F.when(F.col("precipitation_mm") >= 1, "wet").otherwise("dry").alias("weather_band"),
                "max_temp_c", "precipitation_mm"))


@dp.materialized_view(name=f"{CATALOG}.gold.fct_weather_daily", comment="Grain: one row per city and date")
def fct_weather_daily():
    daily = silver("weather_daily").select(
        *CITY, "forecast_date", "max_temp_c", "min_temp_c", "precipitation_mm")
    from_hourly = (silver("weather_hourly")
                   .groupBy(*CITY, F.to_date("forecast_hour_local").alias("forecast_date"))
                   .agg(F.count("*").alias("hours_available"),
                        F.max("temp_c").alias("hourly_max_temp_c"),
                        F.min("temp_c").alias("hourly_min_temp_c")))
    taxi = spark.read.table(f"{CATALOG}.gold.fct_taxi_demand_daily").select(
        *CITY, "forecast_date", "trip_count", "baseline_trips")

    within = ((F.abs(F.col("max_temp_c") - F.col("hourly_max_temp_c")) <= 1)
              & (F.abs(F.col("min_temp_c") - F.col("hourly_min_temp_c")) <= 1))

    joined = (point_in_time(daily, "forecast_date")
              .join(from_hourly, [*CITY, "forecast_date"], "left")
              .join(taxi, [*CITY, "forecast_date"], "left"))
    return joined.select(
        note("country_code", "Country code, used by the row filter"),
        note("city_name", "City, used by the row filter"),
        note("forecast_date", "Forecast date"),
        note("city_version_key", "City version valid on the forecast date"),
        "max_temp_c", "min_temp_c", "precipitation_mm",
        F.when(F.col("max_temp_c") >= F.col("heat_threshold_c"), 1).otherwise(0).alias("is_heat_day"),
        "hours_available", "hourly_max_temp_c", "hourly_min_temp_c",
        F.when(F.col("hours_available") == 24, within.cast("int")).alias("is_consistent"),
        "trip_count", "baseline_trips")

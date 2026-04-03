"""Gold: daily aggregates by trip_start_date → 03_gold.daily_ride_summary."""

from pyspark import pipelines as dp
from pyspark.sql.functions import avg, count, max, min, round


@dp.materialized_view(
    name="gold.daily_ride_summary",
    comment="Daily ride duration stats and trip counts",
)
def gold_daily_ride_summary():
    df = spark.read.table("silver.jc_citibike")
    return df.groupBy("trip_start_date").agg(
        round(max("trip_duration_mins"), 2).alias("max_trip_duration_mins"),
        round(min("trip_duration_mins"), 2).alias("min_trip_duration_mins"),
        round(avg("trip_duration_mins"), 2).alias("avg_trip_duration_mins"),
        count("ride_id").alias("total_trips"),
    )

"""Gold: daily station metrics → 03_gold.daily_station_performance."""

from pyspark import pipelines as dp
from pyspark.sql.functions import avg, count, round


@dp.materialized_view(
    name="gold.daily_station_performance",
    comment="Daily performance by start station",
)
def gold_daily_station_performance():
    df = spark.read.table("silver.jc_citibike")
    return (
        df.groupBy("trip_start_date", "start_station_name")
        .agg(
            round(avg("trip_duration_mins"), 2).alias("avg_trip_duration_mins"),
            count("ride_id").alias("total_trips"),
        )
    )

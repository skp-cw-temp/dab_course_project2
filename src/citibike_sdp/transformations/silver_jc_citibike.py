"""Silver: bronze → trip duration, start date → 02_silver.jc_citibike."""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, to_date, unix_timestamp


@dp.materialized_view(
    name="silver.jc_citibike",
    comment="Citibike silver with trip duration and trip_start_date",
)
def silver_jc_citibike():
    df = spark.read.table("bronze.jc_citibike")
    df = df.withColumn(
        "trip_duration_mins",
        (unix_timestamp(col("ended_at")) - unix_timestamp(col("started_at"))) / 60,
    )
    df = df.withColumn("trip_start_date", to_date(col("started_at")))
    return df.select(
        "ride_id",
        "trip_start_date",
        "started_at",
        "ended_at",
        "start_station_name",
        "end_station_name",
        "trip_duration_mins",
    )

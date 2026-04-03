"""Bronze: landing CSV → 01_bronze.jc_citibike."""

from pyspark import pipelines as dp
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

_BRONZE_SCHEMA = StructType(
    [
        StructField("ride_id", StringType(), True),
        StructField("rideable_type", StringType(), True),
        StructField("started_at", TimestampType(), True),
        StructField("ended_at", TimestampType(), True),
        StructField("start_station_name", StringType(), True),
        StructField("start_station_id", StringType(), True),
        StructField("end_station_name", StringType(), True),
        StructField("end_station_id", StringType(), True),
        StructField("start_lat", DecimalType(), True),
        StructField("start_lng", DecimalType(), True),
        StructField("end_lat", DecimalType(), True),
        StructField("end_lng", DecimalType(), True),
        StructField("member_casual", StringType(), True),
    ]
)


@dp.materialized_view(
    name="bronze.jc_citibike",
    comment="Citibike trips from landing zone CSV",
)
def bronze_jc_citibike():
    catalog = spark.conf.get("citibike.catalog")
    path = (
        f"/Volumes/{catalog}/00_landing/source_citibike_data/"
        "JC-202503-citibike-tripdata.csv"
    )
    return spark.read.csv(path, schema=_BRONZE_SCHEMA, header=True)

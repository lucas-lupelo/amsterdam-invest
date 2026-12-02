"""Bronze layer Lakeflow SDP definitions for Kamernet and Airbnb raw ingestion."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

RENTALS_RAW_DIR = "/Volumes/amsterdam_invest/landing/raw_files/rentals"
AIRBNB_RAW_DIR = "/Volumes/amsterdam_invest/landing/raw_files/airbnb"

AIRBNB_SCHEMA = T.StructType(
    [
        T.StructField("zipcode", T.StringType()),
        T.StructField("latitude", T.DoubleType()),
        T.StructField("longitude", T.DoubleType()),
        T.StructField("room_type", T.StringType()),
        T.StructField("accommodates", T.IntegerType()),
        T.StructField("bedrooms", T.DoubleType()),
        T.StructField("price", T.IntegerType()),
        T.StructField("review_scores_value", T.DoubleType()),
    ]
)


@dp.table(
    name="bronze_rentals",
    comment="Raw Kamernet rental listings ingested via Auto Loader.",
)
def bronze_rentals() -> DataFrame:
    """Ingest raw Kamernet JSON files incrementally from Unity Catalog Volume.

    Returns
    -------
    DataFrame
        Streaming Bronze DataFrame with ingestion metadata.
    """
    spark = SparkSession.builder.getOrCreate()
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("pathGlobFilter", "rentals.json")
        .option("multiLine", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(RENTALS_RAW_DIR)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


@dp.table(
    name="bronze_airbnb",
    comment="Raw Airbnb listings ingested via Auto Loader.",
)
def bronze_airbnb() -> DataFrame:
    """Ingest raw Airbnb CSV files incrementally from Unity Catalog Volume.

    Returns
    -------
    DataFrame
        Streaming Bronze DataFrame with ingestion metadata.
    """
    spark = SparkSession.builder.getOrCreate()
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("pathGlobFilter", "airbnb.csv")
        .option("header", "true")
        .schema(AIRBNB_SCHEMA)
        .load(AIRBNB_RAW_DIR)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

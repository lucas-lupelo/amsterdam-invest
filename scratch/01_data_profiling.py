"""Exploratory Data Profiling for Amsterdam Rental Yield Analysis (Kamernet vs. Airbnb).

This exploratory script documents the empirical data quality findings on the raw datasets
stored in Unity Catalog Volumes before designing the production Medallion pipelines:
1. Schema & structural inspection (array-wrapped fields in Kamernet JSON).
2. Geographic scope & postcode quality audit (~23% missing/dirty Airbnb zipcodes).
3. Monetary string anomalies, duplicate records, and non-investable property types.
4. Price distribution & extreme outlier check (justifying median over mean in Gold).
5. GeoJSON geometry inspection (mixed Polygon and MultiPolygon coordinate nesting).
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RENTALS_RAW_PATH = "/Volumes/amsterdam_invest/landing/raw_files/rentals/rentals.json"
AIRBNB_RAW_PATH = "/Volumes/amsterdam_invest/landing/raw_files/airbnb/airbnb.csv"
POSTCODES_GEO_PATH = "/Volumes/amsterdam_invest/landing/raw_files/geo/post_codes.geojson"
AREAS_GEO_PATH = "/Volumes/amsterdam_invest/landing/raw_files/geo/amsterdam_areas.geojson"


def run_exploratory_profiling(spark: SparkSession) -> None:
    """Execute exploratory profiling checks across raw Kamernet, Airbnb, and GeoJSON files.

    Parameters
    ----------
    spark : SparkSession
        Active SparkSession connected to Databricks.
    """
    # =========================================================================
    # 1. RAW VOLUME & SCHEMA INSPECTION
    # =========================================================================
    # Finding: rentals.json requires multiLine=True and wraps scalar fields
    # (_id, firstSeenAt, lastSeenAt, crawledAt) inside single-element arrays.
    rentals_raw = spark.read.option("multiLine", "true").json(RENTALS_RAW_PATH)
    airbnb_raw = (
        spark.read.option("header", "true").option("inferSchema", "true").csv(AIRBNB_RAW_PATH)
    )

    print(f"Raw Kamernet rows: {rentals_raw.count()}")
    print(f"Raw Airbnb rows:   {airbnb_raw.count()}")
    rentals_raw.printSchema()
    airbnb_raw.printSchema()

    # =========================================================================
    # 2. GEOGRAPHIC SCOPE & POSTCODE QUALITY AUDIT
    # =========================================================================
    # Finding A: Kamernet is national-scale (hundreds of Dutch cities), not just Amsterdam.
    print("\n--- Top 10 Cities in Raw Kamernet ---")
    rentals_raw.groupBy(F.initcap(F.trim(F.col("city"))).alias("city_clean")).count().orderBy(
        F.desc("count")
    ).show(10, truncate=False)

    # Finding B: ~23% of Airbnb listings have NULL or corrupted zipcodes ("....", "b",
    # street suffixes), while latitude/longitude are 100% populated -> justifies Spatial SQL
    # point-in-polygon backfill (ST_Contains) instead of dropping 1/5 of the dataset.
    print("\n--- Airbnb Postcode Quality Breakdown ---")
    airbnb_raw.select(
        F.count("*").alias("total_rows"),
        F.expr("count_if(zipcode IS NULL OR trim(zipcode) = '')").alias("null_or_empty_zip"),
        F.expr(
            r"count_if(regexp_extract(upper(trim(zipcode)), '^\\s*(\\d{4})(?!\\d)', 1) != '')"
        ).alias("valid_pc4_prefix"),
        F.expr("count_if(latitude IS NOT NULL AND longitude IS NOT NULL)").alias("valid_coords"),
    ).show(truncate=False)

    print("\n--- Sample Malformed Airbnb Zipcodes ---")
    airbnb_raw.filter(
        F.expr(
            r"zipcode IS NOT NULL AND regexp_extract(upper(trim(zipcode)), '^\\s*(\\d{4})(?!\\d)', 1) = ''"
        )
    ).groupBy("zipcode").count().orderBy(F.desc("count")).show(10, truncate=False)

    # =========================================================================
    # 3. MONETARY STRINGS, DUPLICATES & PROPERTY SEGMENT ALIGNMENT
    # =========================================================================
    # Finding C: Kamernet stores rent, areaSqm, and additionalCostsRaw as formatted text
    # (e.g., "€ 1590,-  Utilities incl.", "60 m2") and includes "unavailable" crawl rows
    # plus non-comparable segments ("Anti-squat", "Student residence").
    print("\n--- Kamernet Crawl Status & Property Types ---")
    rentals_raw.groupBy("crawlStatus", "propertyType").count().orderBy(F.desc("count")).show(
        15, truncate=False
    )

    print("\n--- Sample Raw Monetary Formats (Kamernet) ---")
    rentals_raw.select("rent", "additionalCostsRaw", "areaSqm").show(10, truncate=False)

    # Finding D: Duplicate check — Kamernet has repeated _id snapshots over time, whereas
    # Airbnb lacks a native primary key and requires exact deduplication + deterministic hash.
    distinct_rental_ids = rentals_raw.select(F.element_at(F.col("_id"), 1)).distinct().count()
    print(f"\nKamernet distinct _id count: {distinct_rental_ids}")
    print(f"Airbnb exact distinct rows:  {airbnb_raw.distinct().count()}")

    # =========================================================================
    # 4. PRICE DISTRIBUTION & OUTLIER ANALYSIS
    # =========================================================================
    # Finding E: Extreme Airbnb nightly rates (up to €9,000/night) heavily skew arithmetic
    # means -> Gold layer must use MEDIAN for strategy recommendations and flag outliers.
    print("\n--- Airbnb Nightly Price Quantiles & Extremes (EUR) ---")
    airbnb_raw.groupBy("room_type").agg(
        F.count("*").alias("listings"),
        F.min("price").alias("min_eur"),
        F.expr("percentile_approx(price, 0.5)").alias("median_eur"),
        F.round(F.avg("price"), 2).alias("mean_eur"),
        F.expr("percentile_approx(price, 0.99)").alias("p99_eur"),
        F.max("price").alias("max_eur"),
    ).show(truncate=False)

    # =========================================================================
    # 5. GEOJSON REFERENCE INSPECTION
    # =========================================================================
    # Finding F: Both GeoJSON files mix Polygon (3D coordinate arrays) and MultiPolygon
    # (4D coordinate arrays). Reading `features` as ARRAY<STRING> prevents Spark JSON
    # schema inference from coercing numeric coordinates into strings.
    geo_schema = "type STRING, features ARRAY<STRING>"
    postcodes_raw = (
        spark.read.option("multiLine", "true").schema(geo_schema).json(POSTCODES_GEO_PATH)
    )
    areas_raw = spark.read.option("multiLine", "true").schema(geo_schema).json(AREAS_GEO_PATH)

    print("\n--- Postcodes GeoJSON Geometry Types & Municipality Coverage ---")
    postcodes_exploded = postcodes_raw.select(F.explode("features").alias("f"))
    postcodes_exploded.select(
        F.get_json_object("f", "$.properties.gem_name").alias("municipality"),
        F.get_json_object("f", "$.geometry.type").alias("geom_type"),
    ).groupBy("geom_type").count().show(truncate=False)

    amsterdam_pc4_count = postcodes_exploded.filter(
        F.get_json_object("f", "$.properties.gem_name") == "Amsterdam"
    ).count()
    total_areas_count = areas_raw.select(F.explode("features")).count()
    print(f"Amsterdam PC4 polygons in reference: {amsterdam_pc4_count}")
    print(f"Amsterdam district polygons:         {total_areas_count}")


if __name__ == "__main__":
    session = SparkSession.builder.getOrCreate()
    run_exploratory_profiling(session)

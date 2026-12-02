"""Silver layer Lakeflow SDP definitions with cleaning and spatial backfill."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from amsterdam_invest.cleaning import clean_airbnb, clean_rentals
from amsterdam_invest.geo_backfill import (
    GEOJSON_COLLECTION_SCHEMA,
    enrich_with_amsterdam_areas,
    enrich_with_postcodes,
    parse_amsterdam_areas_geojson,
    parse_postcodes_geojson,
)

POSTCODES_GEOJSON_PATH = "/Volumes/amsterdam_invest/landing/raw_files/geo/post_codes.geojson"
AMSTERDAM_AREAS_GEOJSON_PATH = (
    "/Volumes/amsterdam_invest/landing/raw_files/geo/amsterdam_areas.geojson"
)


@dp.materialized_view(
    name="ref_postcodes_pc4",
    comment="Parsed Noord-Holland PC4 GeoJSON polygons for spatial SQL enrichment.",
)
def ref_postcodes_pc4() -> DataFrame:
    """Load and normalize PC4 GeoJSON reference polygons.

    Returns
    -------
    DataFrame
        Normalized postcode reference polygons.
    """
    spark = SparkSession.builder.getOrCreate()
    raw_geo = (
        spark.read.option("multiLine", "true")
        .schema(GEOJSON_COLLECTION_SCHEMA)
        .json(POSTCODES_GEOJSON_PATH)
    )
    return parse_postcodes_geojson(raw_geo)


@dp.materialized_view(
    name="ref_amsterdam_areas",
    comment="Parsed Amsterdam area GeoJSON polygons for boundary and district validation.",
)
def ref_amsterdam_areas() -> DataFrame:
    """Load and normalize Amsterdam area GeoJSON reference polygons.

    Returns
    -------
    DataFrame
        Normalized Amsterdam district polygons.
    """
    spark = SparkSession.builder.getOrCreate()
    raw_areas = (
        spark.read.option("multiLine", "true")
        .schema(GEOJSON_COLLECTION_SCHEMA)
        .json(AMSTERDAM_AREAS_GEOJSON_PATH)
    )
    return parse_amsterdam_areas_geojson(raw_areas)


@dp.materialized_view(
    name="silver_rentals",
    comment="Cleaned, deduplicated, and spatially enriched Kamernet listings.",
)
@dp.expect_or_drop("valid_listing_id", "listing_id IS NOT NULL")
@dp.expect_or_drop("valid_rental_record", "is_valid_record = true")
def silver_rentals() -> DataFrame:
    """Transform and spatially enrich Kamernet Silver listings.

    Returns
    -------
    DataFrame
        Cleaned and spatially enriched Kamernet listings.
    """
    spark = SparkSession.builder.getOrCreate()
    cleaned = clean_rentals(spark.read.table("amsterdam_invest.bronze.bronze_rentals"))
    postcodes = dp.read("ref_postcodes_pc4")
    areas = dp.read("ref_amsterdam_areas")
    enriched_pc4 = enrich_with_postcodes(cleaned, postcodes)
    return enrich_with_amsterdam_areas(enriched_pc4, areas)


@dp.materialized_view(
    name="silver_airbnb",
    comment="Cleaned, deduplicated, and spatially enriched Airbnb listings.",
)
@dp.expect_or_drop("valid_airbnb_record", "is_valid_record = true")
def silver_airbnb() -> DataFrame:
    """Transform and spatially enrich Airbnb Silver listings.

    Returns
    -------
    DataFrame
        Cleaned and spatially enriched Airbnb listings.
    """
    spark = SparkSession.builder.getOrCreate()
    cleaned = clean_airbnb(spark.read.table("amsterdam_invest.bronze.bronze_airbnb"))
    postcodes = dp.read("ref_postcodes_pc4")
    areas = dp.read("ref_amsterdam_areas")
    enriched_pc4 = enrich_with_postcodes(cleaned, postcodes)
    return enrich_with_amsterdam_areas(enriched_pc4, areas)

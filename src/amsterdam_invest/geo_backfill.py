"""Spatial SQL postcode and Amsterdam area enrichment transformations."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

AMSTERDAM_MUNICIPALITY = "Amsterdam"
GEOJSON_COLLECTION_SCHEMA = "type STRING, features ARRAY<STRING>"

VALID_WGS84_EXPR = (
    "latitude IS NOT NULL AND longitude IS NOT NULL "
    "AND NOT isnan(latitude) AND NOT isnan(longitude) "
    "AND latitude BETWEEN -90.0 AND 90.0 "
    "AND longitude BETWEEN -180.0 AND 180.0"
)


def parse_postcodes_geojson(raw_geojson_df: DataFrame) -> DataFrame:
    """Flatten a raw PC4 GeoJSON DataFrame into one row per polygon.

    Parameters
    ----------
    raw_geojson_df : DataFrame
        Raw DataFrame read from ``post_codes.geojson`` using ``GEOJSON_COLLECTION_SCHEMA``.

    Returns
    -------
    DataFrame
        Normalized postcode reference table with ``pc4_code``, ``gem_name``,
        ``prov_name``, and ``geometry_json``.
    """
    exploded = raw_geojson_df.select(F.explode(F.col("features")).alias("feature_json"))
    return (
        exploded.select(
            F.coalesce(
                F.get_json_object(F.col("feature_json"), "$.properties.pc4_code"),
                F.get_json_object(F.col("feature_json"), "$.properties.pc4"),
                F.get_json_object(F.col("feature_json"), "$.properties.postcode"),
            ).alias("pc4_code"),
            F.trim(
                F.coalesce(
                    F.get_json_object(F.col("feature_json"), "$.properties.gem_name"),
                    F.get_json_object(F.col("feature_json"), "$.properties.gemeente"),
                )
            ).alias("gem_name"),
            F.trim(
                F.coalesce(
                    F.get_json_object(F.col("feature_json"), "$.properties.prov_name"),
                    F.get_json_object(F.col("feature_json"), "$.properties.provincie"),
                )
            ).alias("prov_name"),
            F.get_json_object(F.col("feature_json"), "$.geometry").alias("geometry_json"),
        )
        .filter(
            F.expr("pc4_code IS NOT NULL AND geometry_json IS NOT NULL AND geometry_json != 'null'")
        )
        .dropDuplicates(["pc4_code"])
    )


def parse_amsterdam_areas_geojson(raw_areas_df: DataFrame) -> DataFrame:
    """Flatten raw ``amsterdam_areas.geojson`` into area polygons with a fallback name.

    Parameters
    ----------
    raw_areas_df : DataFrame
        Raw DataFrame read from ``amsterdam_areas.geojson`` using ``GEOJSON_COLLECTION_SCHEMA``.

    Returns
    -------
    DataFrame
        Normalized Amsterdam area reference table with ``area_name`` and ``geometry_json``.
    """
    exploded = raw_areas_df.selectExpr("posexplode(features) as (pos, feature_json)")
    return (
        exploded.select(
            F.coalesce(
                F.get_json_object(F.col("feature_json"), "$.properties.naam"),
                F.get_json_object(F.col("feature_json"), "$.properties.gebiedsnaam"),
                F.get_json_object(F.col("feature_json"), "$.properties.stadsdeel"),
                F.get_json_object(F.col("feature_json"), "$.properties.area_name"),
                F.get_json_object(F.col("feature_json"), "$.properties.name"),
                F.get_json_object(F.col("feature_json"), "$.properties.buurtnaam"),
                F.concat(F.lit("area_"), F.col("pos").cast("string")),
            ).alias("area_name"),
            F.get_json_object(F.col("feature_json"), "$.geometry").alias("geometry_json"),
        )
        .filter(F.expr("geometry_json IS NOT NULL AND geometry_json != 'null'"))
        .dropDuplicates(["area_name", "geometry_json"])
    )


def enrich_with_postcodes(listings_df: DataFrame, postcodes_df: DataFrame) -> DataFrame:
    """Resolve PC4 postcodes using a hybrid source-first and spatial-backfill strategy.

    Parameters
    ----------
    listings_df : DataFrame
        Cleaned listings DataFrame containing ``listing_id``, ``pc4_raw_clean``,
        ``latitude``, and ``longitude``.
    postcodes_df : DataFrame
        Parsed postcode reference DataFrame containing ``pc4_code``, ``gem_name``,
        and ``geometry_json``.

    Returns
    -------
    DataFrame
        Enriched DataFrame with ``pc4_resolved``, ``municipality_name``, ``is_amsterdam``,
        ``postcode_enrichment_source``, and ``has_geo_postcode_mismatch``.
    """
    geo_ref = F.broadcast(
        postcodes_df.select(
            F.col("pc4_code").cast("string").alias("_ref_pc4"),
            F.col("gem_name").alias("_ref_gem_name"),
            F.expr("ST_SetSRID(ST_GeomFromGeoJSON(geometry_json), 4326)").alias("_ref_geom"),
        )
    )

    listings_with_point = listings_df.withColumn(
        "_listing_point",
        F.when(
            F.expr(VALID_WGS84_EXPR),
            F.expr("ST_SetSRID(ST_Point(longitude, latitude), 4326)"),
        ),
    )

    spatial_matched = listings_with_point.join(
        geo_ref,
        on=F.expr("_listing_point IS NOT NULL AND ST_Contains(_ref_geom, _listing_point)"),
        how="left",
    )

    border_window = Window.partitionBy("listing_id").orderBy(F.asc_nulls_last("_ref_pc4"))
    spatial_dedup = (
        spatial_matched.withColumn("_geo_rn", F.row_number().over(border_window))
        .filter(F.col("_geo_rn") == 1)
        .withColumnRenamed("_ref_pc4", "pc4_spatial")
        .withColumnRenamed("_ref_gem_name", "_spatial_gem_name")
        .drop("_geo_rn", "_ref_geom", "_listing_point")
    )

    source_lookup = F.broadcast(
        postcodes_df.select(
            F.col("pc4_code").cast("string").alias("_src_pc4"),
            F.col("gem_name").alias("_src_gem_name"),
        )
    )

    joined = spatial_dedup.join(
        source_lookup,
        on=spatial_dedup["pc4_raw_clean"] == source_lookup["_src_pc4"],
        how="left",
    )

    use_source_pc4 = F.expr(
        "pc4_raw_clean IS NOT NULL AND (_src_gem_name IS NOT NULL OR pc4_spatial IS NULL)"
    )

    return (
        joined.withColumn(
            "pc4_resolved",
            F.when(use_source_pc4, F.col("pc4_raw_clean")).otherwise(F.col("pc4_spatial")),
        )
        .withColumn(
            "municipality_name",
            F.when(use_source_pc4, F.col("_src_gem_name")).otherwise(F.col("_spatial_gem_name")),
        )
        .withColumn(
            "postcode_enrichment_source",
            F.when(use_source_pc4, F.lit("source"))
            .when(F.expr("pc4_spatial IS NOT NULL"), F.lit("spatial_backfill"))
            .otherwise(F.lit("unresolved")),
        )
        .withColumn(
            "has_geo_postcode_mismatch",
            F.expr(
                "pc4_raw_clean IS NOT NULL "
                "AND pc4_spatial IS NOT NULL "
                "AND pc4_raw_clean != pc4_spatial"
            ),
        )
        .withColumn(
            "is_amsterdam",
            F.coalesce(F.col("municipality_name") == F.lit(AMSTERDAM_MUNICIPALITY), F.lit(False)),
        )
        .drop("_src_pc4", "_src_gem_name", "_spatial_gem_name")
    )


def enrich_with_amsterdam_areas(listings_df: DataFrame, areas_df: DataFrame) -> DataFrame:
    """Enrich listings with official Amsterdam area polygons when available.

    Parameters
    ----------
    listings_df : DataFrame
        Listings DataFrame containing ``listing_id``, ``latitude``, ``longitude``,
        and ``is_amsterdam``.
    areas_df : DataFrame
        Parsed Amsterdam areas reference DataFrame with ``area_name`` and ``geometry_json``.

    Returns
    -------
    DataFrame
        DataFrame with ``amsterdam_area`` and refined ``is_amsterdam`` flag.
    """
    areas_ref = F.broadcast(
        areas_df.select(
            F.col("area_name").alias("_area_name"),
            F.expr("ST_SetSRID(ST_GeomFromGeoJSON(geometry_json), 4326)").alias("_area_geom"),
        )
    )

    with_point = listings_df.withColumn(
        "_pt",
        F.when(
            F.expr(VALID_WGS84_EXPR),
            F.expr("ST_SetSRID(ST_Point(longitude, latitude), 4326)"),
        ),
    )

    matched = with_point.join(
        areas_ref,
        on=F.expr("_pt IS NOT NULL AND ST_Contains(_area_geom, _pt)"),
        how="left",
    )

    area_window = Window.partitionBy("listing_id").orderBy(F.asc_nulls_last("_area_name"))

    return (
        matched.withColumn("_area_rn", F.row_number().over(area_window))
        .filter(F.col("_area_rn") == 1)
        .withColumn("amsterdam_area", F.col("_area_name"))
        .withColumn(
            "is_amsterdam",
            F.expr("coalesce(is_amsterdam, false) OR (amsterdam_area IS NOT NULL)"),
        )
        .drop("_area_rn", "_area_name", "_area_geom", "_pt")
    )

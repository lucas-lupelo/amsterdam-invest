"""Unit tests for spatial postcode enrichment and backfill logic."""

import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from amsterdam_invest.geo_backfill import (
    GEOJSON_COLLECTION_SCHEMA,
    enrich_with_amsterdam_areas,
    enrich_with_postcodes,
    parse_amsterdam_areas_geojson,
)


def _square_polygon(lon_min: float, lat_min: float, lon_max: float, lat_max: float) -> str:
    """Create a closed GeoJSON Polygon string for testing."""
    return json.dumps(
        {
            "type": "Polygon",
            "coordinates": [
                [
                    [lon_min, lat_min],
                    [lon_max, lat_min],
                    [lon_max, lat_max],
                    [lon_min, lat_max],
                    [lon_min, lat_min],
                ]
            ],
        }
    )


def test_enrich_with_postcodes_handles_source_backfill_mismatch_and_outside(
    spark: SparkSession,
) -> None:
    """Verify hybrid PC4 resolution, spatial backfill, mismatch audit, and Amsterdam scope."""
    postcodes_schema = T.StructType(
        [
            T.StructField("pc4_code", T.StringType()),
            T.StructField("gem_name", T.StringType()),
            T.StructField("geometry_json", T.StringType()),
        ]
    )
    postcodes_rows = [
        ("1012", "Amsterdam", _square_polygon(4.88, 52.36, 4.91, 52.38)),
        ("1015", "Amsterdam", _square_polygon(4.86, 52.36, 4.88, 52.38)),
        ("1121", "Landsmeer", _square_polygon(4.92, 52.43, 4.95, 52.46)),
    ]
    postcodes_df = spark.createDataFrame(postcodes_rows, postcodes_schema)

    listings_schema = T.StructType(
        [
            T.StructField("listing_id", T.StringType()),
            T.StructField("pc4_raw_clean", T.StringType()),
            T.StructField("latitude", T.DoubleType()),
            T.StructField("longitude", T.DoubleType()),
        ]
    )
    listings_rows = [
        ("valid-src", "1012", 52.37, 4.895),
        ("missing-pc", None, 52.37, 4.895),
        ("jitter-case", "1015", 52.37, 4.895),
        ("rotterdam", "3074", 51.90, 4.49),
        ("unresolved", None, 51.90, 4.49),
    ]
    listings_df = spark.createDataFrame(listings_rows, listings_schema)

    result = {
        r["listing_id"]: r for r in enrich_with_postcodes(listings_df, postcodes_df).collect()
    }

    assert result["valid-src"]["pc4_resolved"] == "1012"
    assert result["valid-src"]["postcode_enrichment_source"] == "source"
    assert result["valid-src"]["has_geo_postcode_mismatch"] is False
    assert result["valid-src"]["is_amsterdam"] is True

    assert result["missing-pc"]["pc4_resolved"] == "1012"
    assert result["missing-pc"]["postcode_enrichment_source"] == "spatial_backfill"
    assert result["missing-pc"]["is_amsterdam"] is True

    assert result["jitter-case"]["pc4_resolved"] == "1015"
    assert result["jitter-case"]["postcode_enrichment_source"] == "source"
    assert result["jitter-case"]["has_geo_postcode_mismatch"] is True
    assert result["jitter-case"]["is_amsterdam"] is True

    assert result["rotterdam"]["pc4_resolved"] == "3074"
    assert result["rotterdam"]["postcode_enrichment_source"] == "source"
    assert result["rotterdam"]["is_amsterdam"] is False

    assert result["unresolved"]["pc4_resolved"] is None
    assert result["unresolved"]["postcode_enrichment_source"] == "unresolved"
    assert result["unresolved"]["is_amsterdam"] is False


def test_parse_mixed_polygon_and_multipolygon_geojson(spark: SparkSession) -> None:
    """Verify mixed Polygon and MultiPolygon GeoJSON parses into ST_GeomFromGeoJSON."""
    raw_json = json.dumps(
        {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"stadsdeel": "Centrum"},
                    "geometry": json.loads(_square_polygon(4.88, 52.36, 4.91, 52.38)),
                },
                {
                    "type": "Feature",
                    "properties": {"other_key": 123},
                    "geometry": {
                        "type": "MultiPolygon",
                        "coordinates": [
                            [
                                [
                                    [4.85, 52.35],
                                    [4.88, 52.35],
                                    [4.88, 52.36],
                                    [4.85, 52.36],
                                    [4.85, 52.35],
                                ]
                            ]
                        ],
                    },
                },
            ],
        }
    )
    raw_df = (
        spark.createDataFrame([(raw_json,)], ["raw"])
        .select(F.from_json(F.col("raw"), GEOJSON_COLLECTION_SCHEMA).alias("parsed"))
        .select("parsed.*")
    )

    areas_df = parse_amsterdam_areas_geojson(raw_df)
    listings_df = spark.createDataFrame(
        [("l-1", 52.355, 4.86, False)],
        ["listing_id", "latitude", "longitude", "is_amsterdam"],
    )
    enriched = enrich_with_amsterdam_areas(listings_df, areas_df).collect()[0]

    assert enriched["amsterdam_area"] == "area_1"
    assert enriched["is_amsterdam"] is True

"""Unit tests for Kamernet and Airbnb cleaning transformations."""

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from amsterdam_invest.cleaning import clean_airbnb, clean_rentals


def test_clean_rentals_parses_dirty_fields_and_deduplicates(spark: SparkSession) -> None:
    """Verify monetary parsing, segment mapping, crawlStatus flagging, and deduplication."""
    schema = T.StructType(
        [
            T.StructField("_id", T.ArrayType(T.StringType())),
            T.StructField("city", T.StringType()),
            T.StructField("postalCode", T.StringType()),
            T.StructField("propertyType", T.StringType()),
            T.StructField("rent", T.StringType()),
            T.StructField("additionalCostsRaw", T.StringType()),
            T.StructField("areaSqm", T.StringType()),
            T.StructField("crawlStatus", T.StringType()),
            T.StructField("isRoomActive", T.StringType()),
            T.StructField("latitude", T.StringType()),
            T.StructField("longitude", T.StringType()),
            T.StructField("furnish", T.StringType()),
            T.StructField("energyLabel", T.StringType()),
            T.StructField("firstSeenAt", T.ArrayType(T.StringType())),
            T.StructField("lastSeenAt", T.ArrayType(T.StringType())),
            T.StructField("crawledAt", T.ArrayType(T.StringType())),
        ]
    )

    rows = [
        (
            ["id-1"],
            "amsterdam",
            "1018AS",
            "Apartment",
            "€ 1590,-  Utilities incl.",
            "\n    € 50   \n",
            "60 m2",
            "done",
            "true",
            "52.3676",
            "4.9041",
            "Furnished",
            "A",
            ["2025-01-01T10:00:00Z"],
            ["2025-01-10T10:00:00Z"],
            ["2025-01-10T10:00:00Z"],
        ),
        # Older duplicate of id-1 that should be dropped
        (
            ["id-1"],
            "amsterdam",
            "1018AS",
            "Apartment",
            "€ 1400,-",
            "-",
            "60 m2",
            "done",
            "true",
            "52.3676",
            "4.9041",
            "Furnished",
            "A",
            ["2025-01-01T10:00:00Z"],
            ["2025-01-02T10:00:00Z"],
            ["2025-01-02T10:00:00Z"],
        ),
        # Unavailable scrape row
        (
            ["id-2"],
            "Amsterdam",
            "1075 SB",
            "Anti-squat",
            "€ 500,-",
            "  -  ",
            "14 m2",
            "unavailable",
            None,
            "52.35",
            "4.85",
            None,
            None,
            ["2025-01-01T10:00:00Z"],
            ["2025-01-01T10:00:00Z"],
            ["2025-01-01T10:00:00Z"],
        ),
    ]

    result = {
        r["listing_id"]: r for r in clean_rentals(spark.createDataFrame(rows, schema)).collect()
    }

    assert len(result) == 2
    assert result["id-1"]["monthly_rent_eur"] == 1590.0
    assert result["id-1"]["utilities_included"] is True
    assert result["id-1"]["additional_costs_eur"] == 50.0
    assert result["id-1"]["area_sqm"] == 60.0
    assert result["id-1"]["pc4_raw_clean"] == "1018"
    assert result["id-1"]["pc6_clean"] == "1018AS"
    assert result["id-1"]["property_segment"] == "entire_unit"
    assert result["id-1"]["is_valid_record"] is True

    assert result["id-2"]["additional_costs_eur"] == 0.0
    assert result["id-2"]["property_segment"] == "non_investable"
    assert result["id-2"]["is_valid_record"] is False


def test_clean_airbnb_deduplicates_sanitizes_zipcode_and_flags_outliers(
    spark: SparkSession,
) -> None:
    """Verify exact deduplication, malformed zipcode handling, and outlier detection."""
    schema = T.StructType(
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

    rows = [
        ("1016 BL Amsterdam", 52.37, 4.88, "Entire home/apt", 4, 2.0, 180, 9.5),
        ("1016 BL Amsterdam", 52.37, 4.88, "Entire home/apt", 4, 2.0, 180, 9.5),  # exact duplicate
        ("....", 52.36, 4.89, "Private room", 2, 1.0, 9000, None),  # malformed zipcode + outlier
        ("b", 52.35, 4.90, "Shared room", 1, 1.0, 45, 8.0),
    ]

    result = clean_airbnb(spark.createDataFrame(rows, schema)).collect()
    by_price = {r["nightly_price_eur"]: r for r in result}

    assert len(result) == 3
    assert by_price[180.0]["pc4_raw_clean"] == "1016"
    assert by_price[180.0]["pc6_clean"] == "1016BL"
    assert by_price[180.0]["property_segment"] == "entire_unit"
    assert by_price[180.0]["is_price_outlier"] is False

    assert by_price[9000.0]["pc4_raw_clean"] is None
    assert by_price[9000.0]["is_price_outlier"] is True
    assert by_price[9000.0]["property_segment"] == "private_room"

    assert by_price[45.0]["pc4_raw_clean"] is None
    assert by_price[45.0]["property_segment"] == "non_investable"

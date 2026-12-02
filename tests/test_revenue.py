"""Unit tests for Gold revenue modeling and PC4 investment summaries."""

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from amsterdam_invest.revenue import build_property_revenue, summarize_postcode_investment


def test_revenue_models_commercial_vs_regulated_and_resists_outliers(spark: SparkSession) -> None:
    """Verify property revenue filtering, central/outer caps, and median outlier resilience."""
    rentals_schema = T.StructType(
        [
            T.StructField("listing_id", T.StringType()),
            T.StructField("pc4_resolved", T.StringType()),
            T.StructField("property_segment", T.StringType()),
            T.StructField("postcode_enrichment_source", T.StringType()),
            T.StructField("monthly_rent_eur", T.DoubleType()),
            T.StructField("is_amsterdam", T.BooleanType()),
            T.StructField("is_valid_record", T.BooleanType()),
            T.StructField("is_room_active", T.BooleanType()),
        ]
    )
    rentals_rows = [
        ("k-1", "1012", "entire_unit", "source", 2000.0, True, True, True),
        ("k-2", "1012", "entire_unit", "source", 2200.0, True, True, True),
        ("k-inactive", "1012", "entire_unit", "source", 5000.0, True, True, False),
        ("k-rotterdam", "3074", "entire_unit", "source", 1200.0, False, True, True),
        ("k-non-inv", "1012", "non_investable", "source", 400.0, True, True, True),
    ]

    airbnb_schema = T.StructType(
        [
            T.StructField("listing_id", T.StringType()),
            T.StructField("pc4_resolved", T.StringType()),
            T.StructField("property_segment", T.StringType()),
            T.StructField("postcode_enrichment_source", T.StringType()),
            T.StructField("nightly_price_eur", T.DoubleType()),
            T.StructField("is_amsterdam", T.BooleanType()),
            T.StructField("is_valid_record", T.BooleanType()),
            T.StructField("is_price_outlier", T.BooleanType()),
        ]
    )
    airbnb_rows = [
        ("a-1", "1012", "entire_unit", "source", 150.0, True, True, False),
        ("a-2", "1012", "entire_unit", "spatial_backfill", 200.0, True, True, False),
        ("a-outlier", "1012", "entire_unit", "source", 9000.0, True, True, True),
        ("a-outer", "1098", "entire_unit", "source", 100.0, True, True, False),
    ]

    prop_df = build_property_revenue(
        spark.createDataFrame(rentals_rows, rentals_schema),
        spark.createDataFrame(airbnb_rows, airbnb_schema),
        airbnb_occupancy_rate=0.70,
    )
    props = {r["listing_id"]: r for r in prop_df.collect()}

    # Inactive, non-Amsterdam, and non-investable listings must be excluded
    assert set(props.keys()) == {"k-1", "k-2", "a-1", "a-2", "a-outlier", "a-outer"}
    assert props["k-1"]["annual_revenue_commercial_eur"] == 24000.0
    # 1012 is central -> 15 nights regulated cap (200 * 15 = 3000)
    assert props["a-2"]["annual_revenue_regulated_eur"] == 3000.0
    # 1098 is outer Amsterdam -> 30 nights regulated cap (100 * 30 = 3000)
    assert props["a-outer"]["annual_revenue_regulated_eur"] == 3000.0

    summary_df = summarize_postcode_investment(prop_df, min_sample_size=2)
    summary = {(r["pc4"], r["property_segment"]): r for r in summary_df.collect()}

    pc1012 = summary[("1012", "entire_unit")]
    assert pc1012["kamernet_listing_count"] == 2
    assert pc1012["airbnb_listing_count"] == 3
    # Median Airbnb commercial (200 * 255.5 = 51,100) beats median Kamernet (25,200)
    assert pc1012["airbnb_median_annual_commercial_eur"] == 51100.0
    assert pc1012["recommended_strategy_commercial"] == "airbnb"
    # Under regulated 15-night cap (median 3,000), Kamernet clearly wins
    assert pc1012["recommended_strategy_regulated"] == "kamernet"
    # Mean is heavily skewed by the €9,000 outlier while median stays grounded
    assert (
        pc1012["airbnb_mean_annual_commercial_eur"] > pc1012["airbnb_median_annual_commercial_eur"]
    )

    # 1098 has 0 Kamernet listings -> insufficient_data
    pc1098 = summary[("1098", "entire_unit")]
    assert pc1098["recommended_strategy_commercial"] == "insufficient_data"
    assert pc1098["sample_confidence"] == "low"

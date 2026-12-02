"""Gold-layer revenue modeling and postcode investment comparison transformations."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MONTHS_PER_YEAR = 12.0
DAYS_PER_YEAR = 365.0
DEFAULT_AIRBNB_OCCUPANCY = 0.70
AMSTERDAM_REGULATED_NIGHTS_DEFAULT = 30.0
AMSTERDAM_REGULATED_NIGHTS_CENTRAL = 15.0

# Central Amsterdam PC4s subject to stricter short-term rental caps (Centrum & De Pijp)
CENTRAL_AMSTERDAM_PC4S = (
    "1011",
    "1012",
    "1013",
    "1015",
    "1016",
    "1017",
    "1018",
    "1072",
    "1073",
    "1074",
)

INVESTABLE_SEGMENTS = ("entire_unit", "private_room")


def build_property_revenue(
    rentals_silver_df: DataFrame,
    airbnb_silver_df: DataFrame,
    airbnb_occupancy_rate: float = DEFAULT_AIRBNB_OCCUPANCY,
) -> DataFrame:
    """Compute unified annual potential revenue per investable Amsterdam property.

    Filters both Silver sources to valid, active Amsterdam listings in comparable
    segments (``entire_unit`` and ``private_room``) and projects annual revenue under
    commercial and Amsterdam-regulated scenarios.

    Parameters
    ----------
    rentals_silver_df : DataFrame
        Enriched Kamernet Silver DataFrame.
    airbnb_silver_df : DataFrame
        Enriched Airbnb Silver DataFrame.
    airbnb_occupancy_rate : float
        Expected annual occupancy rate for the commercial Airbnb scenario.

    Returns
    -------
    DataFrame
        Unified property-level Gold DataFrame with commercial and regulated annual revenue.
    """
    kamernet_gold = (
        rentals_silver_df.filter(
            F.expr(
                "is_amsterdam = true "
                "AND is_valid_record = true "
                "AND coalesce(is_room_active, false) = true "
                "AND pc4_resolved IS NOT NULL"
            )
        )
        .filter(F.col("property_segment").isin(*INVESTABLE_SEGMENTS))
        .select(
            F.lit("kamernet").alias("platform"),
            F.col("listing_id"),
            F.col("pc4_resolved").alias("pc4"),
            F.col("property_segment"),
            F.col("postcode_enrichment_source"),
            F.col("monthly_rent_eur").alias("base_rate_eur"),
            F.lit("monthly").alias("rate_unit"),
            F.round(F.col("monthly_rent_eur") * F.lit(MONTHS_PER_YEAR), 2).alias(
                "annual_revenue_commercial_eur"
            ),
            F.round(F.col("monthly_rent_eur") * F.lit(MONTHS_PER_YEAR), 2).alias(
                "annual_revenue_regulated_eur"
            ),
            F.lit(False).alias("is_price_outlier"),
        )
    )

    regulated_nights = F.when(
        F.col("pc4_resolved").isin(*CENTRAL_AMSTERDAM_PC4S),
        F.lit(AMSTERDAM_REGULATED_NIGHTS_CENTRAL),
    ).otherwise(F.lit(AMSTERDAM_REGULATED_NIGHTS_DEFAULT))

    airbnb_gold = (
        airbnb_silver_df.filter(
            F.expr("is_amsterdam = true AND is_valid_record = true AND pc4_resolved IS NOT NULL")
        )
        .filter(F.col("property_segment").isin(*INVESTABLE_SEGMENTS))
        .select(
            F.lit("airbnb").alias("platform"),
            F.col("listing_id"),
            F.col("pc4_resolved").alias("pc4"),
            F.col("property_segment"),
            F.col("postcode_enrichment_source"),
            F.col("nightly_price_eur").alias("base_rate_eur"),
            F.lit("nightly").alias("rate_unit"),
            F.round(
                F.col("nightly_price_eur") * F.lit(DAYS_PER_YEAR * airbnb_occupancy_rate), 2
            ).alias("annual_revenue_commercial_eur"),
            F.round(F.col("nightly_price_eur") * regulated_nights, 2).alias(
                "annual_revenue_regulated_eur"
            ),
            F.col("is_price_outlier"),
        )
    )

    return kamernet_gold.unionByName(airbnb_gold)


def summarize_postcode_investment(
    property_revenue_df: DataFrame,
    min_sample_size: int = 5,
) -> DataFrame:
    """Aggregate potential annual revenue per PC4 and segment to compare Kamernet vs. Airbnb.

    Uses the median as the primary decision metric to prevent extreme price outliers from
    skewing investment recommendations, while retaining mean and sample counts for auditability.

    Parameters
    ----------
    property_revenue_df : DataFrame
        Unified property-level Gold DataFrame produced by ``build_property_revenue``.
    min_sample_size : int
        Minimum listings required per platform to emit a strategy recommendation.

    Returns
    -------
    DataFrame
        PC4-level investment comparison table with recommended strategies under both
        commercial and Amsterdam-regulated scenarios.
    """
    kamernet_agg = (
        property_revenue_df.filter(F.col("platform") == "kamernet")
        .groupBy("pc4", "property_segment")
        .agg(
            F.count("*").alias("kamernet_listing_count"),
            F.round(F.expr("median(annual_revenue_commercial_eur)"), 2).alias(
                "kamernet_median_annual_eur"
            ),
            F.round(F.avg("annual_revenue_commercial_eur"), 2).alias("kamernet_mean_annual_eur"),
        )
    )

    airbnb_agg = (
        property_revenue_df.filter(F.col("platform") == "airbnb")
        .groupBy("pc4", "property_segment")
        .agg(
            F.count("*").alias("airbnb_listing_count"),
            F.round(F.expr("median(annual_revenue_commercial_eur)"), 2).alias(
                "airbnb_median_annual_commercial_eur"
            ),
            F.round(F.avg("annual_revenue_commercial_eur"), 2).alias(
                "airbnb_mean_annual_commercial_eur"
            ),
            F.round(F.expr("median(annual_revenue_regulated_eur)"), 2).alias(
                "airbnb_median_annual_regulated_eur"
            ),
        )
    )

    combined = kamernet_agg.join(airbnb_agg, on=["pc4", "property_segment"], how="full_outer")

    k_cnt = F.coalesce(F.col("kamernet_listing_count"), F.lit(0))
    a_cnt = F.coalesce(F.col("airbnb_listing_count"), F.lit(0))
    has_min_sample = (k_cnt >= F.lit(min_sample_size)) & (a_cnt >= F.lit(min_sample_size))

    return (
        combined.withColumn("kamernet_listing_count", k_cnt)
        .withColumn("airbnb_listing_count", a_cnt)
        .withColumn(
            "commercial_airbnb_premium_eur",
            F.round(
                F.col("airbnb_median_annual_commercial_eur") - F.col("kamernet_median_annual_eur"),
                2,
            ),
        )
        .withColumn(
            "regulated_airbnb_premium_eur",
            F.round(
                F.col("airbnb_median_annual_regulated_eur") - F.col("kamernet_median_annual_eur"),
                2,
            ),
        )
        .withColumn(
            "recommended_strategy_commercial",
            F.when(~has_min_sample, F.lit("insufficient_data"))
            .when(
                F.col("airbnb_median_annual_commercial_eur") > F.col("kamernet_median_annual_eur"),
                F.lit("airbnb"),
            )
            .otherwise(F.lit("kamernet")),
        )
        .withColumn(
            "recommended_strategy_regulated",
            F.when(~has_min_sample, F.lit("insufficient_data"))
            .when(
                F.col("airbnb_median_annual_regulated_eur") > F.col("kamernet_median_annual_eur"),
                F.lit("airbnb"),
            )
            .otherwise(F.lit("kamernet")),
        )
        .withColumn(
            "sample_confidence",
            F.when((k_cnt >= F.lit(10)) & (a_cnt >= F.lit(10)), F.lit("high"))
            .when(has_min_sample, F.lit("medium"))
            .otherwise(F.lit("low")),
        )
        .orderBy("pc4", "property_segment")
    )

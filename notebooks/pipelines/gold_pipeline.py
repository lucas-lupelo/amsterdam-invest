"""Gold layer Lakeflow SDP materialized views for investment yield analysis."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from amsterdam_invest.revenue import build_property_revenue, summarize_postcode_investment


@dp.materialized_view(
    name="gold_property_revenue",
    comment="Investable Amsterdam listings with commercial and regulated annual revenue.",
)
def gold_property_revenue() -> DataFrame:
    """Compute annual potential revenue per investable Amsterdam property.

    Returns
    -------
    DataFrame
        Property-level annual revenue projections across platforms.
    """
    spark = SparkSession.builder.getOrCreate()
    return build_property_revenue(
        spark.read.table("amsterdam_invest.silver.silver_rentals"),
        spark.read.table("amsterdam_invest.silver.silver_airbnb"),
    )


@dp.materialized_view(
    name="gold_postcode_investment_summary",
    comment="PC4-level comparison of Kamernet vs. Airbnb yields in Amsterdam.",
)
def gold_postcode_investment_summary() -> DataFrame:
    """Aggregate property revenue by PC4 and property segment.

    Returns
    -------
    DataFrame
        PC4-level investment comparison and strategy recommendations.
    """
    return summarize_postcode_investment(dp.read("gold_property_revenue"))

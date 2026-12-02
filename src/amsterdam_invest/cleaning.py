"""Pure PySpark cleaning and standardization transformations for Kamernet and Airbnb."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

VALID_PC4_PATTERN = r"^\s*(\d{4})(?!\d)"
VALID_PC6_PATTERN = r"^\s*(\d{4})\s*([A-Za-z]{2})\b"

# Upper threshold to flag extreme nightly prices without silently dropping rows
AIRBNB_OUTLIER_PRICE_EUR = 2000.0


def clean_rentals(df: DataFrame) -> DataFrame:
    """Clean, type-cast, standardize, and deduplicate raw Kamernet rental listings.

    Parameters
    ----------
    df : DataFrame
        Raw Kamernet rentals DataFrame from Bronze layer.

    Returns
    -------
    DataFrame
        Cleaned Kamernet DataFrame with standardized schema, parsed monetary fields,
        canonical property segments, and deduplicated listings.
    """
    extracted = (
        df.select(
            F.trim(F.element_at(F.col("_id"), 1)).alias("listing_id"),
            F.trim(F.col("city")).alias("city_raw"),
            F.initcap(F.trim(F.col("city"))).alias("city"),
            F.upper(F.trim(F.col("postalCode"))).alias("postal_code_raw"),
            F.trim(F.col("propertyType")).alias("property_type_raw"),
            F.col("rent").alias("rent_raw"),
            F.col("additionalCostsRaw").alias("additional_costs_raw"),
            F.col("areaSqm").alias("area_sqm_raw"),
            F.lower(F.trim(F.col("crawlStatus"))).alias("crawl_status"),
            F.expr("try_cast(lower(trim(cast(isRoomActive as string))) as boolean)").alias(
                "is_room_active"
            ),
            F.expr("try_cast(latitude as double)").alias("latitude"),
            F.expr("try_cast(longitude as double)").alias("longitude"),
            F.trim(F.col("furnish")).alias("furnish"),
            F.trim(F.col("energyLabel")).alias("energy_label"),
            F.to_timestamp(F.element_at(F.col("firstSeenAt"), 1)).alias("first_seen_at"),
            F.to_timestamp(F.element_at(F.col("lastSeenAt"), 1)).alias("last_seen_at"),
            F.to_timestamp(F.element_at(F.col("crawledAt"), 1)).alias("crawled_at"),
        )
        .withColumn(
            "monthly_rent_eur",
            F.expr(r"try_cast(regexp_extract(rent_raw, '([0-9]+(?:[.,][0-9]+)?)', 1) as double)"),
        )
        .withColumn(
            "utilities_included",
            F.coalesce(
                F.contains(F.lower(F.col("rent_raw")), F.lit("utilities incl")),
                F.lit(False),
            ),
        )
        .withColumn(
            "additional_costs_eur",
            F.coalesce(
                F.expr(
                    r"try_cast(regexp_extract(additional_costs_raw, '([0-9]+(?:[.,][0-9]+)?)', 1) as double)"
                ),
                F.lit(0.0),
            ),
        )
        .withColumn(
            "area_sqm",
            F.expr(
                r"try_cast(regexp_extract(area_sqm_raw, '([0-9]+(?:[.,][0-9]+)?)', 1) as double)"
            ),
        )
        .withColumn(
            "pc4_raw_clean",
            F.nullif(F.regexp_extract(F.col("postal_code_raw"), VALID_PC4_PATTERN, 1), F.lit("")),
        )
        .withColumn(
            "pc6_clean",
            F.when(
                F.regexp_extract(F.col("postal_code_raw"), VALID_PC6_PATTERN, 1) != "",
                F.concat(
                    F.regexp_extract(F.col("postal_code_raw"), VALID_PC6_PATTERN, 1),
                    F.regexp_extract(F.col("postal_code_raw"), VALID_PC6_PATTERN, 2),
                ),
            ),
        )
        .withColumn(
            "property_segment",
            F.when(F.col("property_type_raw").isin("Apartment", "Studio"), F.lit("entire_unit"))
            .when(F.col("property_type_raw") == "Room", F.lit("private_room"))
            .otherwise(F.lit("non_investable")),
        )
        .withColumn(
            "is_valid_record",
            F.expr(
                "coalesce(crawl_status != 'unavailable', false) "
                "AND listing_id IS NOT NULL "
                "AND coalesce(monthly_rent_eur > 0, false)"
            ),
        )
    )

    dedup_window = Window.partitionBy("listing_id").orderBy(
        F.desc_nulls_last("last_seen_at"),
        F.desc_nulls_last("crawled_at"),
    )

    return (
        extracted.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "rent_raw", "additional_costs_raw", "area_sqm_raw")
    )


def clean_airbnb(df: DataFrame) -> DataFrame:
    """Clean, standardize, and deduplicate raw Airbnb listings.

    Parameters
    ----------
    df : DataFrame
        Raw Airbnb DataFrame from Bronze layer.

    Returns
    -------
    DataFrame
        Cleaned Airbnb DataFrame with deterministic listing_id, sanitized pc4,
        canonical property_segment, and outlier/validity flags.
    """
    deduplicated = df.dropDuplicates()

    natural_key = F.concat_ws(
        "|",
        F.coalesce(F.col("zipcode").cast("string"), F.lit("")),
        F.coalesce(F.col("latitude").cast("string"), F.lit("")),
        F.coalesce(F.col("longitude").cast("string"), F.lit("")),
        F.coalesce(F.col("room_type").cast("string"), F.lit("")),
        F.coalesce(F.col("accommodates").cast("string"), F.lit("")),
        F.coalesce(F.col("bedrooms").cast("string"), F.lit("")),
        F.coalesce(F.col("price").cast("string"), F.lit("")),
        F.coalesce(F.col("review_scores_value").cast("string"), F.lit("")),
    )

    return (
        deduplicated.select(
            F.sha2(natural_key, 256).alias("listing_id"),
            F.upper(F.trim(F.col("zipcode"))).alias("zipcode_raw"),
            F.col("latitude").cast("double").alias("latitude"),
            F.col("longitude").cast("double").alias("longitude"),
            F.trim(F.col("room_type")).alias("room_type_raw"),
            F.col("accommodates").cast("int").alias("accommodates"),
            F.col("bedrooms").cast("int").alias("bedrooms"),
            F.col("price").cast("double").alias("nightly_price_eur"),
            F.col("review_scores_value").cast("double").alias("review_scores_value"),
        )
        .withColumn(
            "pc4_raw_clean",
            F.nullif(F.regexp_extract(F.col("zipcode_raw"), VALID_PC4_PATTERN, 1), F.lit("")),
        )
        .withColumn(
            "pc6_clean",
            F.when(
                F.regexp_extract(F.col("zipcode_raw"), VALID_PC6_PATTERN, 1) != "",
                F.concat(
                    F.regexp_extract(F.col("zipcode_raw"), VALID_PC6_PATTERN, 1),
                    F.regexp_extract(F.col("zipcode_raw"), VALID_PC6_PATTERN, 2),
                ),
            ),
        )
        .withColumn(
            "property_segment",
            F.when(F.col("room_type_raw") == "Entire home/apt", F.lit("entire_unit"))
            .when(F.col("room_type_raw") == "Private room", F.lit("private_room"))
            .otherwise(F.lit("non_investable")),
        )
        .withColumn(
            "is_price_outlier",
            F.col("nightly_price_eur") > F.lit(AIRBNB_OUTLIER_PRICE_EUR),
        )
        .withColumn(
            "is_valid_record",
            F.expr(
                "coalesce(nightly_price_eur > 0, false) "
                "AND latitude IS NOT NULL "
                "AND longitude IS NOT NULL"
            ),
        )
    )

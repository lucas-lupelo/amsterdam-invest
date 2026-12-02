"""Export Gold tables to Parquet format."""

import argparse

from pyspark.sql import SparkSession


def export_gold_tables(catalog: str, schema: str, output_dir: str) -> None:
    """Read Gold tables from Unity Catalog and write Parquet files.

    Parameters
    ----------
    catalog : str
        Target Unity Catalog catalog name.
    schema : str
        Target schema name containing Gold tables.
    output_dir : str
        Destination directory path for exported Parquet outputs.
    """
    spark = SparkSession.builder.getOrCreate()
    base_dir = output_dir.rstrip("/")

    for table_name in ("gold_property_revenue", "gold_postcode_investment_summary"):
        fqn = f"{catalog}.{schema}.{table_name}"
        target_file = f"{base_dir}/{table_name}.parquet"
        spark.table(fqn).coalesce(1).write.mode("overwrite").parquet(target_file)


def main() -> None:
    """Parse CLI arguments and run Gold Parquet export."""
    parser = argparse.ArgumentParser(description="Export Gold tables to Parquet.")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument(
        "--output-dir",
        default="/Volumes/amsterdam_invest/landing/raw_files/output",
    )
    args = parser.parse_args()
    export_gold_tables(args.catalog, args.schema, args.output_dir)


if __name__ == "__main__":
    main()

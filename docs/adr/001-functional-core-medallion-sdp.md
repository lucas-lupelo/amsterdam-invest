# ADR 001: Functional Core with 3-Layer Lakeflow Declarative Shell

## Status
Accepted

## Context
Databricks notebooks coupled with transformation logic are difficult to unit-test, lint, and type-check in CI/CD. At the same time, the platform requires serverless execution, incremental ingestion, data quality expectations, and clear Medallion schema separation (`bronze`, `silver`, `gold`) in Unity Catalog.

## Decision
1. **Pure Functional Core (`src/amsterdam_invest/`):** Implement all parsing, deduplication, spatial enrichment, and financial calculations as stateless `DataFrame -> DataFrame` functions with zero notebook state or Python UDFs, validated via `pytest` on Databricks Serverless (`DatabricksSession`), `ruff`, `ty`, and `pydoclint`.
2. **Thin Declarative Shell (`notebooks/pipelines/`):** Split orchestration into three Lakeflow Spark Declarative Pipelines (`bronze_pipeline.py`, `silver_pipeline.py`, `gold_pipeline.py`) managed by Databricks Asset Bundles (`resources/amsterdam_invest_pipeline.yml`).
3. **Streaming Bronze + Materialized Silver/Gold:** Use Auto Loader (`cloudFiles`) streaming tables in Bronze (`46,722` Kamernet rows; `9,913` Airbnb rows) and Materialized Views in Silver/Gold to support deterministic window deduplication (`row_number()`) and broadcast spatial joins cleanly.

## Consequences
* Business logic achieves fast unit test feedback (~11s on Serverless) without deploying pipelines.
* Full lineage, `@dp.expect_or_drop` data quality enforcement, and schema isolation across `amsterdam_invest.{bronze,silver,gold}`.

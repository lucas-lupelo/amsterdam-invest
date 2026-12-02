# Amsterdam Real Estate Rental Yield Pipeline (Kamernet vs. Airbnb)

Production-grade Lakehouse data engineering solution built on **Databricks Serverless**, **Lakeflow Spark Declarative Pipelines (SDP)**, **Databricks Spatial SQL**, and **Databricks Asset Bundles (DABs)** to evaluate residential real estate investment strategies across **Amsterdam PC4 postcodes**: long-term rentals (**Kamernet**) vs. short-term rentals (**Airbnb**).

---

## 1. Architecture Overview

The repository follows a **Functional Core / Thin Declarative Shell** architecture (see `docs/adr/`):
* **Pure PySpark Transformation Library (`src/amsterdam_invest/`):** Stateless, 100% Catalyst-native transformations (`cleaning.py`, `geo_backfill.py`, `revenue.py`) with zero Python UDFs.
* **3-Layer Medallion SDP (`notebooks/pipelines/`):** Dedicated Bronze, Silver, and Gold pipelines orchestrated sequentially by a serverless Databricks Workflow (`resources/amsterdam_invest_pipeline.yml`), followed by automated Parquet export.

```mermaid
flowchart LR
    subgraph Vol["UC Volume: amsterdam_invest.landing.raw_files"]
        R["rentals.json (46.7k)"]
        A["airbnb.csv (9.9k)"]
        G1["post_codes.geojson (474 PC4)"]
        G2["amsterdam_areas.geojson (99 areas)"]
    end

    subgraph Bronze["Schema: bronze (Auto Loader)"]
        BR["bronze_rentals (46,722)"]
        BA["bronze_airbnb (9,913)"]
    end

    subgraph Silver["Schema: silver (Clean + Spatial SQL)"]
        GP["ref_postcodes_pc4"]
        GA["ref_amsterdam_areas"]
        SR["silver_rentals (46,622)"]
        SA["silver_airbnb (9,531)"]
    end

    subgraph Gold["Schema: gold (Yield Models)"]
        GPR["gold_property_revenue (17,288)"]
        GPS["gold_postcode_investment_summary (154)"]
    end

    Out["./data/output/*.parquet"]

    R --> BR --> SR
    A --> BA --> SA
    G1 --> GP --> SR & SA
    G2 --> GA --> SR & SA
    SR & SA --> GPR --> GPS --> Out

# ADR 002: Source-First Hybrid Spatial SQL Postcode Backfill

## Status
Accepted

## Context
Exploratory profiling revealed ~23% missing or malformed `zipcode` values in Airbnb (`....`, single characters, street suffixes) alongside valid coordinates, while Kamernet spanned hundreds of Dutch cities beyond Amsterdam. Additionally, Airbnb applies coordinate jitter (up to ~150m), which can push canal-border listings into adjacent PC4 polygons if spatial joins blindly overwrite valid source postcodes.

## Decision
1. **Source-First Preservation:** Retain sanitized 4-digit source postcodes (`pc4_raw_clean`) whenever validated against the Noord-Holland reference polygons (`474` PC4 polygons) or located outside the reference province.
2. **Native Spatial Backfill (`ST_Contains`):** Backfill missing/corrupted postcodes using Databricks Spatial SQL (`ST_SetSRID(ST_Point(longitude, latitude), 4326)` against `ST_GeomFromGeoJSON`) without external geocoding APIs or Python UDFs.
3. **Mixed Geometry & Boundary Safety:** Parse raw GeoJSON features as JSON strings (`ARRAY<STRING>`) to preserve numeric coordinates across mixed `Polygon` and `MultiPolygon` geometries, applying deterministic window deduplication on polygon boundaries and cross-checking official districts (`amsterdam_areas.geojson`, `99` areas).

## Consequences
* **100% PC4 resolution** across all `9,531` valid Silver Airbnb listings (`7,632` from source, `1,899` recovered via `spatial_backfill`, `0` unresolved).
* Full auditability via `postcode_enrichment_source` and `has_geo_postcode_mismatch` flags.

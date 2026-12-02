# ADR 003: Segment-Aligned Median Revenue Modeling Under Dual Regulatory Regimes

## Status
Accepted

## Context
Comparing raw platform averages across all listings introduces three severe analytical distortions:
1. **Asset Mismatch:** Mixing whole apartments with student rooms, anti-squat units, or houseboats/hotels.
2. **Extreme Outliers:** Luxury/erroneous Airbnb listings up to €9,000/night heavily skew mean projections (e.g., in PC4 `1033`, mean commercial Airbnb revenue reaches €185,485/yr while the median is €38,325/yr).
3. **Regulatory Reality:** Uncapped commercial short-term occupancy (~70%, or 255.5 nights/yr) requires a commercial permit, whereas standard residential properties in Amsterdam face strict municipal caps (30 nights/yr citywide; 15 nights/yr in central PC4s `1011–1018` and `1072–1074`).

## Decision
1. **Canonical Segment Alignment:** Normalize property types into `entire_unit` (`Apartment`/`Studio` vs. `Entire home/apt`) and `private_room` (`Room` vs. `Private room`), excluding `non_investable` segments and inactive/unavailable listings.
2. **Dual Revenue Scenarios:** Compute both `annual_revenue_commercial_eur` (70% occupancy) and `annual_revenue_regulated_eur` (15/30-night cap) vs. annualized long-term rent (`monthly_rent_eur * 12`).
3. **Median Decision Rule + Sample Confidence:** Drive `recommended_strategy_*` using the **median** annual yield per `(pc4, property_segment)` with minimum sample thresholds (`min_sample_size = 5`) and confidence tiers (`high`, `medium`, `low`).

## Consequences
* Investment recommendations remain resilient to extreme nightly price outliers while still exposing `mean` metrics and `is_price_outlier` flags for transparency.
* Investors immediately see whether returns depend on obtaining a commercial short-term permit or hold under residential caps.

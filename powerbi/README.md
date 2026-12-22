# Power BI report guide

Connect to the four Gold tables in `adb_second_orbit_electronics.gold`.
Use Import for the small portfolio dataset. Create each expression in `measures.dax` as a separate measure.
Format Repairable Rate and Inspection Coverage as percentages.

## Suggested pages

1. Overview: cards for devices, repairable devices, recovered weight and work orders. Add devices by type, condition distribution and recovered weight by material.
2. Device processing: use `device_summary` for inspection details and diagnosis counts.
3. Metal prices: use `material_price_trend` with date, metal and price. Filter to one currency and unit. A single snapshot appears as a point.

The Gold daily metrics group by intake date. Their recovery figures reflect the latest known outcomes for those intake cohorts. Slicers on one table do not automatically filter unrelated tables. Use appropriate shared dimensions if cross-table filtering is needed.

The actual report screenshot is included at `docs/recovery-operations-dashboard.jpg`. The SVG is a concept preview. No Power BI report file is included.

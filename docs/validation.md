# Portfolio validation

## Checks completed locally

- All 15 JSON files and both SVG files parsed successfully.
- Both Databricks Python files passed Python syntax parsing.
- Markdown links to local files resolved.
- The synthetic CSVs contain 60 intake records, 60 inspections, 55 work orders and 33 recovered-part records.
- All inspection, work-order and recovered-part device IDs match intake records. All recovered-part work orders match their device IDs.
- The SQL seed rows match the corresponding CSV rows after normalizing timestamps, numeric values and booleans. Repeating the seed in a locally adapted SQLite check retained the same row counts.
- The CSVs yield 60 devices, 33 repairable devices and 47.146 kg of recovered weight, which rounds to the dashboard screenshot's 47.15 kg. Material totals are 22.549 kg aluminum, 22.417 kg copper and 2.180 kg gold.

## Limits

The SQL check used an adapted SQLite representation. Azure SQL execution remains unverified. Python syntax parsing does not execute Spark or Delta operations. ADF definitions are reconstructed templates with linked-service references and placeholders. The API snapshots are synthetic. DAX measures and the report have not been executed or refreshed during this validation. The dashboard screenshot was supplied by the project owner. No Power BI report file or cloud run evidence is included.

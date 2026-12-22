# Runbook

## Inputs

- Event ingestion copies intake CSV files from Landing to Bronze.
- The daily ADF pipeline copies three SQL tables and the Metals.Dev response into dated Bronze folders.
- The Databricks job runs Bronze to Silver, followed by Silver to Gold.
- Power BI reads the Gold tables.

## Notebook assumptions

The reconstructed notebooks use the catalog `adb_second_orbit_electronics` and storage account `adls2orbitelec`. Update those names for your workspace. They read all retained Bronze files. SQL records are deduplicated by ID and latest `updated_at`. Conflicting records at the same timestamp stop processing. Source deletions are not propagated. Prices retain their source timestamp, currency and unit.

Run `NB_01_Bronze_To_Silver` before `NB_02_Silver_To_Gold`. Existing registered tables are fully replaced with the current result from retained Bronze history. Missing Bronze files can therefore cause missing output rows. New tables require unused output paths. If a previous external table was dropped but its data remains, review that location before recreating the table. No reset notebook is included in the scheduled flow.

## Portfolio evidence

Export the published ADF pipeline, dataset and trigger definitions from your workspace and replace the templates. Add screenshots of successful ADF and Databricks runs and ADLS containers. The Power BI screenshot is at `docs/recovery-operations-dashboard.jpg`. The templates and concept image do not establish that a cloud deployment ran.

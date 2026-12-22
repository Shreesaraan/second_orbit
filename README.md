# Second Orbit Electronics

An electronics recovery analytics portfolio project using Azure Data Factory, ADLS Gen2, Azure Databricks and Power BI.

![Recovery Operations Dashboard](docs/recovery-operations-dashboard.jpg)

Power BI Recovery Operations Dashboard screenshot. The repository includes synthetic sample data for demonstration.

## Architecture

![Logical architecture](architecture/architecture.svg)

Intake files arrive through an event trigger. SQL and Metals.Dev ingestion run daily. ADF coordinates the Databricks job, which builds Silver and Gold Delta tables for reporting.

## Repository contents

- `adf/` contains reconstructed pipeline, dataset and trigger templates.
- `databricks/` contains Python notebook source for Bronze to Silver and Silver to Gold.
- `sql/` contains a reconstructed SQL schema and synthetic seed data.
- `sample-data/` contains the original synthetic CSV practice files.
- `sample-api/` contains synthetic JSON snapshots shaped like Metals.Dev responses.
- `powerbi/` contains DAX measures and report building notes.
- `architecture/` and `docs/` contain the architecture diagram, concept preview and runbook.

## Evidence and limitations

These files were reconstructed from the project discussion and local synthetic CSVs. They are not exports from a live Azure workspace. ADF templates contain placeholders and are not ready for deployment. The notebooks have not been run in your Databricks workspace. No live API calls were made to prepare this bundle.

For a portfolio, replace ADF templates with actual published JSON exports, include your actual notebook exports, and add screenshots of successful ADF and Databricks runs and the Power BI report. Do not publish credentials or secret values.

## Getting started

1. Review `adf/README.md` and replace templates with your workspace definitions.
2. For a fresh SQL practice database, run `sql/01_schema.sql` and then `sql/02_seed_synthetic.sql`. The seed script preserves existing IDs.
3. Import the Python source files into Databricks and update the catalog and storage names to match your environment.
4. Follow `docs/runbook.md` for the notebook order and full snapshot behavior.
5. Build the report using `powerbi/README.md`.

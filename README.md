# Second Orbit Electronics

An electronics recovery analytics portfolio project using Azure Data Factory, ADLS Gen2, Azure Databricks and Power BI.

![Recovery Operations Dashboard](dashboard/report.jpeg)

Power BI Recovery Operations Dashboard screenshot. The repository includes synthetic sample data for demonstration.

## Architecture

![Logical architecture](architecture/architecture.svg)

Intake files arrive through an event trigger. SQL and Metals.Dev ingestion run daily. ADF coordinates the Databricks job, which builds Silver and Gold Delta tables for reporting.

## Repository contents

- `adf/` contains reconstructed pipeline, dataset and trigger templates.
- `databricks/` contains Python notebook source for Bronze to Silver and Silver to Gold.
- `sql/` contains a reconstructed SQL schema.
- `sample-data/` contains the original synthetic CSV practice files.
- `sample-api/` contains synthetic JSON snapshots shaped like Metals.Dev responses.
- `architecture/` contain the architecture diagram.

# Coastal Explorer

Coastal Explorer is a beach-level marine life discovery and trip-planning data
project. It combines public iNaturalist observations and NOAA tide data into a
Snowflake/dbt data model for a Streamlit dashboard.

## Current status

Phase 1 data discovery and validation is documented in
[`docs/data_feasibility_report.md`](docs/data_feasibility_report.md). The current
seven-beach selection and station configuration live in
[`configs/beaches.csv`](configs/beaches.csv). The project plan and unchanged
dashboard requirements are in [`COASTAL_EXPLORER_PLAN.md`](COASTAL_EXPLORER_PLAN.md).

## Local development environment

Use Python 3.11. Create and activate a virtual environment from the repository
root:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
cp .env.example .env
```

Edit `.env` only on your machine and supply credentials once the relevant
Snowflake resources are provisioned. The iNaturalist and NOAA public API
endpoints do not require credentials for the planned requests.

Never commit `.env`, private keys, Snowflake credentials, Fivetran secrets, or
Airflow secrets. `.gitignore` excludes local environment and credential files.
Use a secrets manager or platform-managed connections for deployed workloads.

## Dependencies and optional orchestration

`requirements.txt` contains the initial project stack for API work, Streamlit,
Snowflake, dbt-snowflake, and the Fivetran Connector SDK.

Apache Airflow is installed separately because its installation must use the
official constraints file matching the chosen Airflow and Python versions. See
the [Apache Airflow installation guide](https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html);
install `requirements-airflow.txt` together with the matching constraints file.

## Configuration

`configs/beaches.csv` is the canonical beach configuration. Keep beach IDs,
coordinates, search radius, timezone, habitat, station mapping, datum, and
dashboard thresholds there rather than duplicating beach settings in code.

## Scope and next steps

The current deliverable is the validation phase. Do not treat successful
endpoint probes as proof of production ingestion, Snowflake setup, or a
deployed dashboard. Follow the phase gates and acceptance criteria in
`COASTAL_EXPLORER_PLAN.md`.

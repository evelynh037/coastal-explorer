# Coastal Explorer

Coastal Explorer combines public iNaturalist species observations and NOAA
tide data in Snowflake, transforms the data with dbt, and presents beach-level
observations and tide information in a Streamlit app. It is a trip-planning
and data-exploration tool, not a safety rating or a prediction of wildlife
encounters.

Once configured, the Airflow DAG runs daily at 09:00 UTC. It triggers and waits
for each Fivetran connector in sequence, then runs dbt source freshness checks
and builds the models. iNaturalist syncs incrementally, checking for
new and recently updated observations with an overlap for late updates. NOAA
refreshes recent measured water levels and the rolling seven-day forecast.
Initial Fivetran syncs load the historical data window.

## Setup

Requirements: Python 3.11, Fivetran and Snowflake accounts, Docker Desktop, and
Astro CLI for Airflow.

From the repository root, create the Python environment and configure local
settings:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
cp -n .env.example .env
```

Add your Snowflake settings to `.env`. Keep credentials private and never
commit `.env`.

## Data ingestion with Fivetran

Generate connector configurations from the beach list:

```bash
python -m ingestion.generate_connector_config inaturalist
python -m ingestion.generate_connector_config noaa
```

Set `FIVETRAN_API_KEY` in your shell. Replace `YOUR_DESTINATION_NAME` below
with the exact Snowflake destination name in your Fivetran account:

```bash
cd ingestion/inaturalist
fivetran deploy --destination "YOUR_DESTINATION_NAME" --connection coastal-explorer-inaturalist
cd ../noaa
fivetran deploy --destination "YOUR_DESTINATION_NAME" --connection coastal-explorer-noaa
cd ../..
```

Complete each connection's setup in Fivetran and run its initial sync. The
first sync loads the historical window; later scheduled syncs use incremental
updates and overlaps. For local connector checks, run `fivetran debug` from
each connector directory; these checks do not load data into Snowflake.

## Transform data with dbt

Create dbt's profile and load the Snowflake settings from `.env`. Configure
key-pair authentication with an absolute host path to the RSA private key and,
if encrypted, its passphrase:

```bash
mkdir -p ~/.dbt
cp transformation/coastal_dbt/profiles.yml.example ~/.dbt/profiles.yml
set -a
source .env
set +a
export DBT_DEFAULT_SCHEMA=DBT_DEV
cd transformation/coastal_dbt
dbt debug
dbt source freshness
dbt build
cd ../..
```

Set `DBT_DEFAULT_SCHEMA` to a schema where your Snowflake role can create
objects. `dbt build` creates the staging, intermediate, and mart models and
runs their data tests.

## Run the Streamlit app

With the project environment active and Snowflake settings configured in
`.env`, run from the repository root:

```bash
set -a
source .env
set +a
streamlit run app/streamlit_app.py
```

Open the local URL printed by Streamlit, usually http://localhost:8501. Run
`dbt build` first so the app's tables are up to date.

## Run Airflow

Start Docker Desktop. From the repository root, start the Astro Airflow
environment and load the Snowflake settings from the root `.env`:

```bash
cd orchestration
set -a
source ../.env
set +a
astro dev start --env ../.env
```

The Astro image installs dbt-core and dbt-snowflake. The project is mounted at
`/usr/local/airflow/transformation/coastal_dbt`; the RSA key is mounted
read-only at `/usr/local/airflow/keys/snowflake_key.p8`. The dbt profile uses
Snowflake JWT authentication and reads account, username, key passphrase, and
other settings from environment variables. Keep `SNOWFLAKE_PRIVATE_KEY_PATH`
and `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` in the ignored root `.env` file. The
private key remains on the host and is not copied into the image.

Open the Airflow UI address printed by Astro. Configure the `fivetran_api`
connection with the API key as Login and API secret as Password. Add Airflow
Variables `FIVETRAN_INATURALIST_CONNECTION_ID` and
`FIVETRAN_NOAA_CONNECTION_ID` with the corresponding Fivetran connection IDs.
Make sure both connections are active (not paused), and disable their
independent schedules so Airflow is the sole daily scheduler. The sensor waits
for a successful sync newer than the trigger baseline; it fails with the
connector state and timestamps if a connection is paused or the latest sync
fails.

Stop the local Airflow environment with:

```bash
astro dev stop
```

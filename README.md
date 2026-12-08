# Coastal Explorer

Coastal Explorer is a beach-level marine life discovery and trip-planning data
project. It brings together public marine-species observations from iNaturalist
and tide data from NOAA, loads the source data into Snowflake through custom
Fivetran Connector SDK connections, and provides curated data through dbt and a
Streamlit dashboard.

The dashboard lets a user select a beach and visit date, review tide
conditions, and explore recent species observations and locally uncommon
sightings. This is a data exploration and trip-planning project, not a safety
rating or a prediction of wildlife encounters.

## Project status

- Phase 1 API and station validation is summarized in
  [`docs/data_feasibility_report.md`](docs/data_feasibility_report.md).
- [`configs/beaches.csv`](configs/beaches.csv) is the canonical configuration
  for seven beach search centers and their candidate NOAA station mappings.
- Fivetran SDK connectors for iNaturalist and NOAA are implemented and have
  passed local `fivetran debug` runs.
- The iNaturalist connector now reads coordinates from the API's public
  `location` field. Existing iNaturalist rows need a one-time Fivetran
  re-sync after deploying this fix to populate their coordinates and beach
  matches.
- The project owner reports that the iNaturalist and NOAA connectors are now
  syncing to their expected Snowflake tables.
- An initial dbt project is implemented under
  [`transformation/coastal_dbt/`](transformation/coastal_dbt/), including
  staging, beach-level intermediate models, daily marts, and tests. The
  project has been built successfully against the configured Snowflake
  destination, including rolling species metrics and optional tide matching.
- The Streamlit dashboard is implemented under [`app/`](app/); the optional
  Airflow orchestration remains future work.

Local debug run counts are validation results, not guaranteed destination
table row counts. Local `fivetran debug` writes to a local DuckDB file; only a
deployed Fivetran connection syncs data to Snowflake.

## Data flow and tables

```text
iNaturalist API ──> Fivetran iNaturalist connector ──┐
                                                     ├──> Snowflake / RAW
NOAA tides API ───> Fivetran NOAA connector ─────────┘
  Snowflake / RAW ──> dbt staging/intermediate/marts ──> Streamlit app
```

The connectors produce these source tables:

| Snowflake table | Contents | Primary key |
|---|---|---|
| `RAW_SPECIES_OBSERVATIONS` | iNaturalist observations, taxon and observer metadata, public coordinates, photo license/attribution, source URL and beach-radius matches | `observation_id` |
| `RAW_TIDE_PREDICTIONS` | Hourly NOAA tide predictions, with station, UTC timestamp, datum, units and retrieval time | `station_id`, `timestamp_utc` |
| `RAW_WATER_LEVELS` | Historical measured water levels and available quality fields, separate from predictions | `station_id`, `timestamp_utc` |

The connectors assign the source schema `RAW`; the exact Snowflake database
and destination schema depend on the Fivetran destination and connection
configuration.

The iNaturalist API returns public coordinates in its `location` field (a
latitude/longitude string), not top-level `latitude` and `longitude` fields.
The connector parses that public field for beach matching and output
coordinates. It does not use private coordinates or reconstruct obscured
locations. If you synced with a connector version that looked for top-level
coordinates, the existing rows will keep empty `matched_beach_ids` until the
corrected connector is deployed and the connection is re-synced.

## Requirements and local setup

Use Python 3.11 for the project environment. From the repository root:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

This installs the Python dependencies, including the Fivetran Connector SDK
CLI, dbt-snowflake, the Snowflake connector, and the planned Streamlit stack.
The individual connector `requirements.txt` files declare the `urllib3`
dependency used by the SDK deployment for HTTP retry support.

For local Streamlit/dbt work, copy `.env.example` to `.env` and fill in only
the values needed by your local app or dbt profile:

```bash
cp -n .env.example .env
```

If `.env` already exists, keep it and add only any missing settings instead.

The public iNaturalist and NOAA APIs do not need credentials. Never commit
`.env`, Snowflake credentials, Fivetran API keys, private keys, or other
secrets. Use Fivetran-managed destination credentials and a secrets manager
for deployed workloads.

## Configure and deploy Fivetran

You need a Fivetran account, a Snowflake destination already connected in that
account, and a Fivetran API key for the SDK `deploy` command. If the
Snowflake destination already exists and has the required permissions, you do
not need to run the optional SQL setup scripts below.

### 1. Generate connector configuration

From the repository root, generate each connector's local config from the
canonical beach CSV:

```bash
python -m ingestion.generate_connector_config inaturalist
python -m ingestion.generate_connector_config noaa
```

This creates `ingestion/inaturalist/configuration.json` and
`ingestion/noaa/configuration.json`. These files are local and git-ignored.
Review the candidate iNaturalist taxon list before production use.

### 2. Test connectors locally

From the repository root, test iNaturalist:

```bash
cd ingestion/inaturalist
fivetran debug
```

Then test NOAA:

```bash
cd ../noaa
fivetran debug
```

`fivetran debug` calls the source APIs and stores test results locally in the
connector's `files/warehouse.db` DuckDB database. It does not write to the
Snowflake destination.

### 3. Deploy both connectors

Set `FIVETRAN_API_KEY` in your local environment without adding the key to
source code or committing it. Replace `YOUR_DESTINATION_NAME` below with the
exact destination name in your Fivetran account. Use a distinct connection
name for each connector.

From the repository root, deploy iNaturalist:

```bash
cd ingestion/inaturalist
fivetran deploy --destination "YOUR_DESTINATION_NAME" --connection coastal-explorer-inaturalist
```

Then deploy NOAA:

```bash
cd ../noaa
fivetran deploy --destination "YOUR_DESTINATION_NAME" --connection coastal-explorer-noaa
```

Follow Fivetran's prompts to finish configuring each connection and map it to
the intended Snowflake destination. Start/monitor a sync in Fivetran. After
successful syncs, verify the three raw tables in the configured Snowflake
database and schema. For example:

```sql
SHOW TABLES IN SCHEMA COASTAL_EXPLORER_DB.RAW;
```

If Fivetran maps the `RAW` source schema to a different Snowflake schema, use
that configured schema in the query.

## Daily incremental sync behavior

Set the sync frequency for both deployed connections to **Daily** in the
Fivetran dashboard. The connector code does not schedule syncs; Fivetran
persists each deployed connection's state between syncs.

- **First iNaturalist sync:** fetches the preceding 365 days of research-grade
  observations for the configured beaches.
- **Later iNaturalist syncs:** request observations updated since the last
  successful sync, with a 48-hour overlap to catch late changes. They do not
  re-fetch the full 365-day window each day.
- **First NOAA sync:** fetches the preceding 365 days of measured water levels
  in 30-day request chunks, plus the next seven days of hourly predictions.
- **Later NOAA syncs:** fetch new measured water-level dates plus a two-day
  overlap. The connector deliberately re-fetches the rolling seven-day
  prediction window each sync because NOAA forecasts can change.

Upserts use stable keys, so records in the overlap and refreshed forecast
window update existing rows instead of creating duplicates. Local debug state
is separate from the state of deployed Fivetran connections. The iNaturalist
API does not provide a deletion feed to this connector.

After deploying a connector code fix that changes previously synced columns,
an ordinary incremental sync may not revisit old source records. Use the
Fivetran connection's re-sync action once to rebuild the historical iNaturalist
rows and populate the corrected public coordinates and beach matches. Review
Fivetran's re-sync confirmation and expected table impact before starting it;
the re-sync is separate from the regular daily incremental schedule.

## Optional Snowflake provisioning

If the Snowflake destination has not already been set up, an authorized
Snowflake administrator can provision the baseline warehouse/database/schemas
using [`snowflake/setup_database.sql`](snowflake/setup_database.sql), then
create the connector role using
[`snowflake/setup_fivetran_role.sql`](snowflake/setup_fivetran_role.sql).
Grant the role to the Snowflake user configured in Fivetran. Review these
privileges and match them to your organization's security requirements before
running the scripts.

## Test connector logic

From the repository root:

```bash
python -m unittest discover -s tests -v
```

## Run dbt transformations

The dbt project reads from the two Fivetran source schemas and writes tables
to `STAGING`, `INTERMEDIATE`, and `MARTS` schemas in the database selected by
the dbt profile. The default Fivetran source database is `FIVETRAN`; the
default source schema names match the current Fivetran connection names. If
your source database/schema names differ, set
`INATURALIST_SOURCE_DATABASE`, `INATURALIST_SOURCE_SCHEMA`,
`NOAA_SOURCE_DATABASE`, and `NOAA_SOURCE_SCHEMA` in your environment. The
source defaults can also be inspected in
[`models/sources.yml`](transformation/coastal_dbt/models/sources.yml).

The beach seed is generated from the canonical `configs/beaches.csv` whenever
you run either connector config-generation command shown above. If you edit
the beach configuration, run a config-generation command again before dbt so
the seed stays in sync.

1. Copy the example profile into dbt's standard profile directory:

   ```bash
   cd transformation/coastal_dbt
   mkdir -p ~/.dbt
   cp profiles.yml.example ~/.dbt/profiles.yml
   ```

2. Set `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`,
   `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, and `SNOWFLAKE_DATABASE` in your
   local environment. For dbt, set `DBT_DEFAULT_SCHEMA` to a scratch schema
   where your role can create objects; model-specific schema names are
   configured by the project.

3. Check connectivity and source freshness, then build models and run tests:

   ```bash
   dbt debug
   dbt source freshness
   dbt build
   ```

`dbt build` runs the beaches seed, staging/intermediate/mart table models, and
the declared data tests. The daily species mart is based on public,
un-obscured observations with a matched beach. Tide prediction and measured
water-level marts remain separate and convert UTC timestamps to each beach's
local date. The observation bridge carries the beach's configured NOAA station
mapping, while the two tide bridges map station records to beaches; daily
species and daily tide facts can then be joined by `beach_id` and local date.
Additional models include 7/14/30/365-day species counts and distinct observer
counts by beach, recent sightings of locally uncommon candidate taxa, and an
optional observation-to-measured-water-level match. Local uncommon status is
a frequency heuristic (at least 3 sightings per taxon, at least 10 eligible
taxa per beach, and the bottom 10% by 365-day count with deterministic
taxon-ID tie-breaking); it is not an endangered-species classification.
Observation-to-tide matching uses the closest measured MLLW sample within
30 minutes and leaves observations without a nearby measurement unmatched.
These marts do not calculate a suitability score; the required business rules
and thresholds have not yet been validated.

## Next project steps

1. Add daily orchestration with Airflow if required.

## Run the Streamlit dashboard

The app reads the dbt `DIM_BEACHES`, `INT_BEACH_TIDE_PREDICTIONS`,
`INT_BEACH_WATER_LEVELS`, `FCT_SPECIES_ROLLING`, and
`FCT_RARE_SPECIES_SIGHTINGS` models directly from Snowflake. Run `dbt build`
first, then configure the same Snowflake account and target database in `.env`.
Use an application role with `SELECT` access to the dbt `INTERMEDIATE` and
`MARTS` schemas; set `APP_SNOWFLAKE_ROLE` to override `SNOWFLAKE_ROLE`. Database
and schema overrides are documented in `.env.example`.

From the repository root:

```bash
cp -n .env.example .env
# Fill the Snowflake settings in .env; never commit this file.
streamlit run app/streamlit_app.py
```

The selected visit date is limited to the preceding 365 days and the next
seven days. Past dates display NOAA measured levels; today and future dates
display NOAA predictions. For a future visit date, the app suggests a
two-hour window centered on the day's lowest predicted tide only when at least
18 forecast points span 17 hours. For today, it instead considers only
upcoming forecast points and requires at least three readings spanning two
hours, so a low tide earlier today does not hide a later opportunity. This is
a tidepool-planning heuristic, not a safety assessment or a beach-specific
suitability score. Past dates show the lowest measured window for reference,
explicitly labeled as not a recommendation.
The species ranking and locally uncommon sightings are based on recent
observations, independently of the visit date. Dashboard queries are
parameterized and cached for five minutes.

The detailed requirements and acceptance criteria are in
[`COASTAL_EXPLORER_PLAN.md`](COASTAL_EXPLORER_PLAN.md). Airflow is optional at
this stage; install it separately with the official constraints file that
matches the selected Airflow and Python versions, as described in
[`requirements-airflow.txt`](requirements-airflow.txt).

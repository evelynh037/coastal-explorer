# Coastal Explorer — Codex implementation handoff

## Instructions for Codex
Start with Phase 1 (data validation). Business alignment is complete; do not redo it. Inspect the existing repository and environment before creating files. Preserve existing work. Implement one phase at a time, run tests, report actual results and blockers, and wait for approval before moving beyond validation. Never fabricate API responses, counts, station coverage, or successful runs. Use English for code and documentation. Keep credentials in environment variables or managed secrets; never commit them.

## Project scope and architecture
A beach-level marine life discovery and trip planning app. Users select a specific beach and visit date. The top of Streamlit shows tide statistics, a tide-based suitability percentage and best visiting window; the bottom shows recently observed marine species and an interactive map of locally uncommon sightings with observation date/time, photos and source links.

Target stack: iNaturalist + NOAA APIs → Fivetran Connector SDK → Snowflake RAW → dbt staging/intermediate/marts → Streamlit. Airflow orchestrates daily ingestion and dbt builds. Batch ELT is sufficient; no Kafka, Spark or ML required. Python API ingestion is a fallback if SDK access is blocked. Course requirements: API or Fivetran extraction, Snowflake, at least two dbt models materialized as tables, Streamlit or Tableau with at least two meaningful components, GitHub documentation and a 2–3 minute demo; Airflow is extra credit.

## Phase 1 — Data discovery and validation (START HERE)

### 1.1 Candidate beaches
All coordinates below are approximate search centers, not validated boundaries. Start with 1 km radius; test alternatives (0.5, 2 km) and avoid silently expanding to city-level coverage. The active candidate list below contains seven beaches; the final validated shortlist should contain 3–5 beaches with sufficient data, ideally including Hawaii. Shark's Cove was evaluated but excluded because no representative NOAA station was identified.

| Beach | State | Lat | Lon | Habitat | Candidate NOAA station (unverified) |
|---|---|---:|---:|---|---|
| La Jolla Cove | CA | 32.850 | -117.272 | Rocky coast | 9410230 |
| False Point | CA | 32.813 | -117.272 | Tide pools | 9410230 |
| Asilomar State Beach | CA | 36.621 | -121.942 | Rocky coast | 9413450 |
| Hanauma Bay | HI | 21.269 | -157.694 | Coral reef | 1612340 |
| Waikiki Beach | HI | 21.276 | -157.826 | Sandy beach/reef | 1612340 |
| La Jolla Shores | CA | 32.857 | -117.257 | Sandy beach | 9410230 |
| Whalers Cove, Point Lobos | CA | 36.520 | -121.940 | Rocky cove | 9413450 |

Verify coordinates, habitat and station metadata before use; nearest station is not necessarily representative. Time zones: America/Los_Angeles and Pacific/Honolulu.

### 1.2 iNaturalist API validation
Docs: https://api.inaturalist.org/v1/docs/ ; endpoint https://api.inaturalist.org/v1/observations . Use Python requests with timeout, retry/backoff, conservative rate limiting and pagination. Verify documented limits and parameters before bulk requests.

- Test one request per beach using lat, lng, radius, per_page and observed-date filters d1/d2. Inspect response schema and total_results.
- Resolve marine taxon IDs using /v1/taxa; verify actual taxon identities. Candidate groups: sea stars, sea urchins, anemones, marine gastropods, crabs, marine fish, octopuses. Broad taxa may include freshwater/terrestrial species; establish a documented marine inclusion rule and manually audit samples. Do not count all nearby organisms as marine.
- Compare research-grade and other usable observations; report the chosen quality policy. Use distinct observation IDs and avoid double counting overlapping taxa or geographic queries.
- Count actual marine observations and unique species/observers for trailing 7, 14, 30 and 365 days. Use local observation dates and record the as-of date. Inspect seasonal coverage and daily counts; recent records may arrive late.
- Inspect missing/obscured coordinates, positional accuracy, observed_on, time_observed_at, updated_at, taxon ID/rank, common/scientific names, photo URL/license/attribution, source URL. Never reconstruct hidden locations or invent missing times. Use public coordinates only; suppress sensitive locations from map.
- Verify incremental extraction options (updated timestamp filters, ordering, pagination and checkpoint behavior) and record limitations including deletions or records changing eligibility.
- Candidate projects for comparison only: explore-california-tidepools, marine-organisms-near-la-jolla, intertidal-biodiversity-survey-at-false-point, rls-marine-bio. Verify slugs and coverage; project data can overlap and may not be comprehensive.

### 1.3 NOAA API validation
Docs: https://api.tidesandcurrents.noaa.gov/api/prod/ ; data endpoint https://api.tidesandcurrents.noaa.gov/api/prod/datagetter ; station metadata https://api.tidesandcurrents.noaa.gov/mdapi/prod/webapi/stations.json .

- Verify candidate station IDs, names, coordinates, available products and prediction/measurement coverage. Find better stations where necessary, especially Hanauma Bay and Whalers Cove.
- Test `predictions` (hourly and high/low where supported), `water_level` or `hourly_height` for historical actual water levels, and optional `water_temperature`.
- Use UTC/GMT, explicit units (feet for display, consistent storage), MLLW datum where supported, JSON format, and documented request-window limits. Chunk historical requests appropriately. Inspect error payloads even on HTTP success.
- Test historical coverage for 365 days and forecast coverage for the next 7 days; quantify missing timestamps, duplicates, cadence, quality flags and station-to-beach distance/representativeness. Do not substitute predictions for measured historical levels without labeling.
- Example request parameters to verify: station=9410230, product=predictions, datum=MLLW, time_zone=gmt, units=english, interval=h, format=json, begin_date/end_date, application=coastal_explorer.

### 1.4 EDA and selection gate
Produce a real comparison table per beach: marine observations 7/14/30/365d, unique species, unique observers, timestamp/coordinate completeness, photo coverage, NOAA station/product availability, historical and forecast completeness, decision and reason. Plot daily counts and tide coverage; inspect sample records and historical time-join feasibility.

Initial screening targets (heuristics, not hard statistical requirements): 30 observations/7d, 60/14d, 100/30d, 1000/365d, 30 unique species, 95% valid dates, 80% usable times if hourly matching is needed. If sparse, consider longer lookback or alternate beaches rather than claiming reliable predictions. Preserve beach-level specificity. Report actual metrics, query parameters and failures; do not fabricate results. If API/network access is blocked, provide runnable validation code and mark results pending.

Deliverables:
- `notebooks/01_inaturalist_api_validation.ipynb`
- `notebooks/02_noaa_api_validation.ipynb`
- `notebooks/03_data_quality_eda.ipynb`
- reusable API helpers and small permitted sample fixtures
- `docs/data_feasibility_report.md` and final proposed beach/station configuration

Acceptance: validated marine filtering, real coverage counts, verified station mapping, documented limitations, and justified beach shortlist. Stop here for review before implementing ingestion.

## Phase 2 — Environment and architecture
Set up GitHub, Python virtual environment, dependency files, `.gitignore`, `.env.example`, Snowflake database `COASTAL_EXPLORER_DB`, XS warehouse with auto-suspend, RAW/STAGING/INTERMEDIATE/MARTS schemas (adapt to Fivetran destination naming). Separate ingestion, transformation and read-only app permissions where practical. Use one canonical beach configuration (dbt seed or shared config with documented synchronization), with beach_id, name, city, state, coordinates, radius, timezone, habitat, station mapping, tide threshold and datum. Verify Fivetran SDK deployment/access and Snowflake credentials without exposing secrets.

## Phase 3 — Ingestion (Fivetran Connector SDK)
Create separate iNaturalist and NOAA connectors. Implement schema definitions, primary keys, upserts, checkpoint/state management, pagination, timeouts, retries, rate limiting, structured logs and safe reruns. Verify current SDK API against official docs. Backfill 365 days, then daily incremental sync. Use overlap windows for late updates; checkpoint only after successful processing. Refresh overlapping future tide predictions daily for the next 7 days. Reconcile corrections and document deletion handling. Optional temperature only where available.

| Raw table | Grain/key |
|---|---|
| raw_species_observations | observation_id |
| raw_tide_predictions | station_id + timestamp_utc (latest forecast version) |
| raw_water_levels | station_id + timestamp_utc |
| raw_water_temperature | station_id + timestamp_utc |

Retain source identifiers, source update time, ingestion metadata, units/datum and relevant quality fields. If keeping forecast history, include forecast retrieval/version time in key. Assign beach membership downstream using validated spatial rules, allowing explicit many-to-many membership where appropriate. Test reruns and partial failure recovery. Acceptance: raw tables populated, repeat sync does not duplicate records, incremental updates work.

## Phase 4 — dbt transformation and modeling
Use dbt-snowflake; define sources, model documentation and lineage via ref/source. Materialize course-required models as tables; for simplicity use tables for staging and marts initially. Use UTC timestamps internally and local beach dates for daily metrics. Avoid mixing measured and predicted tides. Keep business logic out of Streamlit.

| Model | Grain / purpose |
|---|---|
| stg_species_observations | observation; type casting, deduplication, marine and privacy flags |
| stg_tide_predictions | station × timestamp; units/datum standardized |
| stg_water_levels | station × timestamp; quality checks |
| stg_water_temperature | station × timestamp; optional |
| dim_beach | beach_id; metadata, habitat, station and threshold |
| dim_species | species_id; taxonomy and licensed photo reference |
| int_beach_species_observations | beach × observation; spatial membership |
| int_beach_tide_conditions | beach × timestamp; station mapping |
| int_species_daily_counts | beach × species × local date |
| int_species_tide_matched | beach × observation; optional nearest measured tide with documented tolerance |
| fct_beach_hourly | beach × UTC hour; tide forecast and suitable-window flags |
| fct_beach_daily | beach × local date; tide stats, recommendation, best window |
| fct_species_rolling | beach × species × as-of date; rolling counts/rank |
| fct_rare_species_sightings | beach × observation × as-of date if historical snapshots retained; otherwise beach × observation |

Tests: unique/not_null keys (composite where needed), relationships, accepted values, coordinate bounds, score 0–100, valid timestamps, expected forecast coverage, source freshness using ingestion metadata (not future prediction timestamp). Use dbt build and dbt source freshness. Missing inputs must not silently become zero. Acceptance: documented tables and successful builds/tests.

## Phase 5 — Business logic and analytics
### Tide-based suitability
Initial tide-pool heuristic: score = 100 × (0.5T + 0.3W + 0.2D), each factor normalized 0–1. T = low tide suitability; W = duration of suitable window; D = daylight overlap. Define exact normalization and site-specific thresholds after validation; calculate daylight locally or use a documented source. Proposed bands: 80–100 highly recommended, 60–79 recommended, 40–59 moderate, below 40 not recommended. These weights are illustrative, not validated. Missing critical data → unavailable score. Coral reef/sandy beach rules require separate justification; if only tide data is available and no defensible rule exists, show tide stats and N/A score rather than mislead. Not a safety rating or encounter probability. Water temperature is optional, not required in score.

### Recent marine species
Calculate counts over 7/14/30/365 days, distinct observers, latest observation time, recent versus previous period trend, rank per beach. Rank by recent observation frequency, with transparent counts and sample size. No future leakage for historical as-of dates. For future visit dates use latest available observations, not future data. Presence-only citizen science records reflect reporting effort, not abundance or encounter probability.

### Locally uncommon sightings
Initial heuristic: bottom 10% of local species observation frequency over 365 days, with documented tie handling, baseline size and minimum evidence; validate usefulness and avoid treating sparse data as proof of rarity. Show recent sightings (configurable 30 days), observed date/local time if known, species name, public location, positional accuracy, historical count, licensed photo and original observation URL. Suppress sensitive or obscured locations as appropriate; distinguish locally uncommon from endangered. Optional: historical observed tide at sighting time.

## Phase 6 — Streamlit app
Top: beach selector, visit date, last refresh, recommendation percentage, current/lowest tide, low tide time, optional temperature, hourly tide forecast with suitable window. Label predicted versus measured values. Bottom: recent species cards/ranking with 7/14/30-day selector, counts, last seen and licensed photos; interactive rare-sighting map (PyDeck or Folium) with clickable markers and observation date/time, source link and details. Provide empty states, missing-data warnings, local timezone labels, data attribution and score limitations. Query Snowflake marts using parameterized queries, read-only role and bounded cache TTL. No direct API calls on page load. Test CA/Hawaii timezone changes and all selected beaches.

## Phase 7 — Airflow orchestration and reliability
Daily DAG: trigger both Fivetran syncs in parallel → wait for successful completion of the specific triggered runs → source freshness checks → dbt build → final validation → log success. Avoid competing schedules and overlapping runs; set retries, timeouts, concurrency limits and failure notifications. Store secrets in Airflow connections/secrets. Streamlit runs independently. Test repeat runs, API failure, stale source, missing forecast, empty sightings, invalid coordinates, failed dbt tests and adding a beach through config. Use local Astro or hosted Airflow; local scheduling requires runtime to remain running.

## Phase 8 — Deployment and documentation
Deploy Fivetran connectors, Snowflake, dbt execution, Airflow and Streamlit as access permits. Document setup, architecture, data dictionary/grain, API limitations, business logic, lineage, data privacy/photo licensing, costs, troubleshooting and runbook. Include real screenshots/results and a 2–3 minute demo: problem, architecture, pipeline, app, automation and limitations. Never claim deployment or tests succeeded without evidence.

## Suggested repository structure
```text
coastal-explorer/
  README.md
  .gitignore
  .env.example
  requirements.txt
  configs/beaches.csv
  notebooks/01_inaturalist_api_validation.ipynb
  notebooks/02_noaa_api_validation.ipynb
  notebooks/03_data_quality_eda.ipynb
  ingestion/inaturalist/connector.py
  ingestion/noaa/connector.py
  snowflake/setup_database.sql
  snowflake/setup_roles.sql
  transformation/coastal_dbt/
    dbt_project.yml
    models/staging/
    models/intermediate/
    models/marts/
    seeds/
    macros/
    tests/
  app/streamlit_app.py
  app/components/
  app/utils/
  orchestration/dags/coastal_daily_pipeline.py
  tests/
  docs/data_feasibility_report.md
  docs/architecture.md
  docs/data_dictionary.md
  docs/runbook.md
```
Adapt to existing repository rather than duplicating files. Keep one source of truth for beach configuration.

## Estimated sequence
Day 1–2 validation; day 2–3 environment; day 3–4 ingestion; day 4–6 dbt; day 6–7 analytics; day 7–8 app; day 9 orchestration/testing; day 10 documentation. Estimates assume 4–6 hours/day and may change with API or account blockers.

## Immediate Codex task
Read this file, inspect repository, then implement only Phase 1. Run validation if network access permits. Return actual per-beach metrics, sample schema, verified station mapping, recommended beach shortlist, unresolved issues and files created. Do not proceed to Fivetran until the validation gate is reviewed.

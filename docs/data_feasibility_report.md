# Coastal Explorer Data Feasibility Report

**Status:** Phase 1 live validation

**As-of date:** 2026-12-03

**Scope:** Seven selected beach locations, 1 km iNaturalist search radius, and candidate NOAA tide stations.

## Conclusion

The project remains feasible. The selected set contains seven beaches:

- La Jolla Cove
- False Point
- Asilomar State Beach
- Hanauma Bay
- Waikiki Beach
- La Jolla Shores
- Whalers Cove

Treasure Island Beach and Shark's Cove are excluded. NOAA mappings are validated for the seven selected beaches, with station representativeness still worth monitoring for Hanauma Bay and Whalers Cove due to station distance.

## iNaturalist marine-observation validation

All counts use research-grade iNaturalist observations and a preliminary marine taxon set: Echinodermata, Crustacea, Mollusca, Cephalopoda, sea anemones, ray-finned fishes, and turtles. This set is not a complete marine-only rule. The final inclusion policy must still be manually audited.

The 365-day species, observer, and active-day totals below cover the first 1,000 returned rows, except Waikiki where all 993 results were retrieved. The validation run was capped at five pages of 200 records. Observation counts in the 7/14/30/365-day columns are API totals, not the capped sample.

| Beach | 7d | 14d | 30d | 365d | Species sample | Observer sample | Active days sample | Photo/date/time/coordinate completeness |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| La Jolla Cove | 37 | 67 | 82 | 1,357 | 189 | 212 | 174 | 100% / 100% / 99.6% / 100% |
| False Point | 37 | 111 | 164 | 2,613 | 172 | 130 | 83 | 100% / 100% / 99.6% / 100% |
| Asilomar State Beach | 11 | 50 | 88 | 2,464 | 135 | 170 | 112 | 100% / 100% / 98.0% / 100% |
| Hanauma Bay | 13 | 19 | 62 | 1,101 | 143 | 43 | 40 | 100% / 100% / 100% / 100% |
| Waikiki Beach | 0 | 20 | 39 | 993 | 209 | 107 | 132 | 100% / 100% / 100% / 100% |
| La Jolla Shores | 57 | 170 | 270 | 2,058 | 166 | 106 | 93 | 100% / 100% / 99.9% / 100% |
| Whalers Cove | 0 | 17 | 48 | 1,276 | 168 | 177 | 137 | 100% / 100% / 98.9% / 100% |

### Initial selection interpretation

- La Jolla Shores passes the recent-coverage heuristic strongly: 57 observations in 7 days and 270 in 30 days.
- False Point and La Jolla Cove pass the proposed 30-day and 7-day targets.
- Hanauma Bay and Asilomar State Beach meet the 30-day target but are below the 7-day target.
- Whalers Cove meets the 30-day threshold but currently has zero marine observations in the 7-day window.
- Waikiki Beach meets 30-day coverage only and has zero observations in the 7-day window.
- The 365-day species, observer, and active-day figures are real API-derived metrics, but five-page sampling means some species/observer values are sample lower bounds.

## NOAA station validation

| Beach | Mapping | Station name | Catalog coordinates | Distance | 7-day hourly predictions | Historical water levels |
|---|---:|---|---|---:|---|---|
| La Jolla Cove / False Point / La Jolla Shores | 9410230 | La Jolla | 32.86689, -117.25714 | ~3 km from Cove, ~9 km from False Point, ~2 km from Shores | 192 rows, no error | Available; 365-day requests require 31-day chunking |
| Asilomar State Beach / Whalers Cove | 9413450 | Monterey | 36.60889, -121.89139 | ~7 km / ~13 km | 192 rows, no error | Available; 365-day requests require 31-day chunking |
| Hanauma Bay | 1612340 | Honolulu | 21.30333, -157.86453 | ~26 km | 192 rows, no error | Available |
| Waikiki Beach | 1612340 | Honolulu | 21.30333, -157.86453 | ~7 km | 192 rows, no error | Available |

The prior Treasure Island candidate `9410580` was removed and is not present in the NOAA station catalog.

### 365-day NOAA checks

- Hourly predictions for 9410230, 9413450, 1612340, and 1612480 returned 8784 timestamped rows for the live 365-day window, with no duplicates.
- Historical `water_level` requests are limited to 31 days. Chunking with 30-day windows successfully returned data for the selected beach stations.
- NOAA returns HTTP 200 with an `error` object for unsupported products or stations; final extraction must validate both status and JSON error fields.

### Excluded location

Shark's Cove was evaluated but is not part of the selected project set. It had 0/69/69/863 marine observations in the 7/14/30/365-day windows. The nearest catalog tidal station is about 47 km away, and the available nearby stations do not establish a representative exposed North Shore beach measurement. Its iNaturalist and NOAA discovery results are not included in the seven-beach configuration.

## Spatial overlap

La Jolla Cove and La Jolla Shores are about 2.267 km apart. Their 1 km iNaturalist search circles do not geometrically overlap. Because separate beach-level boundaries would be preferable to fixed city-sized searches, both retain their own 1 km validation radius rather than merging them.

## Data requirements assessment

| Required data | Availability | Assessment |
|---|---|---|
| Beach-level marine observations | Available | iNaturalist supplies observations, species, observers, dates/times, photos, and public coordinates |
| Recent marine counts | Available | 7/14/30/365-day API counts validated for all seven selected beaches |
| Species and observer coverage | Available | Live unique counts sampled; 365-day totals need uncapped pagination for exact values |
| Tide predictions | Available | Verified 7-day hourly predictions for California stations and Hawaii candidates |
| Historical water levels | Available | Tested for 365 days by 30-day chunks under NOAA's 31-day retrieval limit |
| Beach-to-station mapping | Available for selected set | Validated for La Jolla, Monterey, and Honolulu mappings; station distance should be considered when interpreting conditions |

## Updated configuration

The centralized beach configuration is in [configs/beaches.csv](../configs/beaches.csv). It contains only the seven selected beaches; NOAA station `9410580` is absent.

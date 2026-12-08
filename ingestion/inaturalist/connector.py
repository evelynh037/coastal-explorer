"""Fivetran Connector SDK source for public iNaturalist observations."""

from __future__ import annotations

import json
import math
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from fivetran_connector_sdk import Connector
from fivetran_connector_sdk import Logging as log
from fivetran_connector_sdk import Operations as op

TABLE = "raw_species_observations"
DESTINATION_SCHEMA = "RAW"
DEFAULT_API_BASE_URL = "https://api.inaturalist.org/v1"
MAX_PAGE_SIZE = 200
REQUEST_TIMEOUT_SECONDS = 30
REQUEST_INTERVAL_SECONDS = 1.0
DEFAULT_TAXON_IDS = "47549,85493,47115,47533,47178,39532"


def schema(configuration: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {
            "schema": DESTINATION_SCHEMA,
            "table": TABLE,
            "primary_key": ["observation_id"],
        }
    ]


def parse_beaches(configuration: dict[str, Any]) -> list[dict[str, Any]]:
    try:
        beaches = json.loads(configuration["beaches_json"])
    except (KeyError, json.JSONDecodeError) as error:
        raise ValueError("Configuration must include valid 'beaches_json'.") from error

    if not isinstance(beaches, list) or not beaches:
        raise ValueError("'beaches_json' must be a non-empty JSON array.")

    for beach in beaches:
        required = ("beach_id", "lat", "lon", "radius_km")
        if not isinstance(beach, dict) or any(key not in beach for key in required):
            raise ValueError(
                "Each beach must include beach_id, lat, lon, and radius_km."
            )
        if not -90 <= float(beach["lat"]) <= 90:
            raise ValueError(f"Invalid latitude for beach {beach['beach_id']}.")
        if not -180 <= float(beach["lon"]) <= 180:
            raise ValueError(f"Invalid longitude for beach {beach['beach_id']}.")
        if float(beach["radius_km"]) <= 0:
            raise ValueError(f"Invalid radius for beach {beach['beach_id']}.")
    return beaches


def parse_taxon_ids(configuration: dict[str, Any]) -> list[int]:
    raw_ids = str(configuration.get("taxon_ids", DEFAULT_TAXON_IDS))
    try:
        taxon_ids = sorted(
            {int(value.strip()) for value in raw_ids.split(",") if value.strip()}
        )
    except ValueError as error:
        raise ValueError("'taxon_ids' must be comma-separated positive integers.") from error
    if not taxon_ids or any(taxon_id <= 0 for taxon_id in taxon_ids):
        raise ValueError("'taxon_ids' must contain at least one positive taxon ID.")
    return taxon_ids


def make_session() -> requests.Session:
    retry = Retry(
        total=5,
        connect=5,
        read=5,
        status=5,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update(
        {
            "Accept": "application/json",
            "User-Agent": "CoastalExplorer/1.0 (public research data connector)",
        }
    )
    return session


def fetch_json(
    session: requests.Session, url: str, params: dict[str, Any]
) -> dict[str, Any]:
    response = session.get(url, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict) or payload.get("error"):
        raise RuntimeError(f"iNaturalist API returned an error: {payload!r}")
    return payload


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radius_km = 6371.0088
    lat1_rad, lat2_rad = math.radians(lat1), math.radians(lat2)
    delta_lat = math.radians(lat2 - lat1)
    delta_lon = math.radians(lon2 - lon1)
    value = (
        math.sin(delta_lat / 2) ** 2
        + math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(delta_lon / 2) ** 2
    )
    return 2 * radius_km * math.asin(math.sqrt(value))


def public_coordinates(observation: dict[str, Any]) -> tuple[float, float] | None:
    location = observation.get("location")
    if not isinstance(location, str):
        return None

    coordinates = location.split(",")
    if len(coordinates) != 2:
        return None
    try:
        latitude, longitude = (float(value) for value in coordinates)
    except ValueError:
        return None
    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        return None
    return latitude, longitude


def matched_beach_ids(
    observation: dict[str, Any], beaches: list[dict[str, Any]]
) -> list[str]:
    coordinates = public_coordinates(observation)
    if coordinates is None:
        return []

    latitude, longitude = coordinates

    return [
        beach["beach_id"]
        for beach in beaches
        if haversine_km(
            latitude,
            longitude,
            float(beach["lat"]),
            float(beach["lon"]),
        )
        <= float(beach["radius_km"])
    ]


def normalize_observation(
    observation: dict[str, Any], beaches: list[dict[str, Any]], retrieved_at: str
) -> dict[str, Any]:
    taxon = observation.get("taxon") or {}
    user = observation.get("user") or {}
    photos = observation.get("photos") or []
    first_photo = photos[0] if photos and isinstance(photos[0], dict) else {}
    observation_id = observation.get("id")
    if observation_id is None:
        raise ValueError("iNaturalist observation is missing its ID.")
    coordinates = public_coordinates(observation)

    return {
        "observation_id": str(observation_id),
        "observed_on": observation.get("observed_on"),
        "time_observed_at": observation.get("time_observed_at"),
        "updated_at": observation.get("updated_at"),
        "latitude": coordinates[0] if coordinates else None,
        "longitude": coordinates[1] if coordinates else None,
        "positional_accuracy_m": observation.get("positional_accuracy"),
        "geoprivacy": observation.get("geoprivacy"),
        "obscured": observation.get("obscured"),
        "quality_grade": observation.get("quality_grade"),
        "captive_cultivated": observation.get("captive_cultivated"),
        "user_id": str(user["id"]) if user.get("id") is not None else None,
        "user_login": user.get("login"),
        "taxon_id": str(taxon["id"]) if taxon.get("id") is not None else None,
        "taxon_name": taxon.get("name"),
        "taxon_common_name": taxon.get("preferred_common_name"),
        "taxon_rank": taxon.get("rank"),
        "taxon_ancestor_ids": json.dumps(
            taxon.get("ancestor_ids") or [], separators=(",", ":")
        ),
        "taxon_json": json.dumps(taxon, separators=(",", ":"), default=str),
        "photo_url": first_photo.get("url"),
        "photo_license": first_photo.get("license_code"),
        "photo_attribution": first_photo.get("attribution"),
        "photos_json": json.dumps(photos, separators=(",", ":"), default=str),
        "place_guess": observation.get("place_guess"),
        "matched_beach_ids": json.dumps(
            matched_beach_ids(observation, beaches), separators=(",", ":")
        ),
        "source_url": (
            f"https://www.inaturalist.org/observations/{observation_id}"
        ),
        "retrieved_at": retrieved_at,
    }


def update(configuration: dict[str, Any], state: dict[str, Any]) -> None:
    beaches = parse_beaches(configuration)
    taxon_ids = parse_taxon_ids(configuration)
    page_size = int(configuration.get("page_size", MAX_PAGE_SIZE))
    if not 1 <= page_size <= MAX_PAGE_SIZE:
        raise ValueError(f"'page_size' must be between 1 and {MAX_PAGE_SIZE}.")
    lookback_days = int(configuration.get("initial_lookback_days", 365))
    overlap_hours = int(configuration.get("overlap_hours", 48))
    if lookback_days < 1 or overlap_hours < 0:
        raise ValueError("Lookback days must be positive and overlap hours non-negative.")

    api_base_url = str(configuration.get("api_base_url", DEFAULT_API_BASE_URL)).rstrip("/")
    last_successful_sync = state.get("last_successful_sync")
    sync_started_at = datetime.now(timezone.utc)
    if last_successful_sync:
        updated_since = datetime.fromisoformat(
            last_successful_sync.replace("Z", "+00:00")
        ) - timedelta(hours=overlap_hours)
        updated_since = updated_since.astimezone(timezone.utc)
    else:
        updated_since = None

    retrieved_at = sync_started_at.isoformat()
    session = make_session()
    total_upserts = 0

    for beach in beaches:
        params: dict[str, Any] = {
            "lat": beach["lat"],
            "lng": beach["lon"],
            "radius": beach["radius_km"],
            "taxon_id": ",".join(str(taxon_id) for taxon_id in taxon_ids),
            "quality_grade": configuration.get("quality_grade", "research"),
            "order_by": "updated_at",
            "order": "asc",
            "per_page": page_size,
        }
        if updated_since is None:
            params["d1"] = (
                sync_started_at.date() - timedelta(days=lookback_days)
            ).isoformat()
            params["d2"] = sync_started_at.date().isoformat()
        else:
            params["updated_since"] = updated_since.strftime("%Y-%m-%dT%H:%M:%SZ")

        page = 1
        while True:
            params["page"] = page
            payload = fetch_json(
                session,
                f"{api_base_url}/observations",
                params,
            )
            time.sleep(REQUEST_INTERVAL_SECONDS)
            results = payload.get("results")
            if not isinstance(results, list):
                raise RuntimeError(
                    "iNaturalist API response did not contain a results array."
                )

            for observation in results:
                record = normalize_observation(observation, beaches, retrieved_at)
                op.upsert(
                    table=TABLE,
                    schema=DESTINATION_SCHEMA,
                    data=record,
                )
                total_upserts += 1

            op.checkpoint(state=state)
            total_results = int(payload.get("total_results", len(results)))
            if not results and page * page_size < total_results:
                raise RuntimeError(
                    "iNaturalist returned an empty page before all reported "
                    "results were retrieved."
                )
            if not results or page * page_size >= total_results:
                break

            page += 1

    new_state = {"last_successful_sync": sync_started_at.isoformat()}
    op.checkpoint(state=new_state)
    log.info(
        f"iNaturalist sync completed: {total_upserts} observation rows upserted "
        f"across {len(beaches)} beaches."
    )


connector = Connector(update=update, schema=schema)

if __name__ == "__main__":
    connector.run()

"""Fivetran Connector SDK source for NOAA tides and water levels."""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from fivetran_connector_sdk import Connector
from fivetran_connector_sdk import Logging as log
from fivetran_connector_sdk import Operations as op

PREDICTIONS_TABLE = "raw_tide_predictions"
WATER_LEVELS_TABLE = "raw_water_levels"
DESTINATION_SCHEMA = "RAW"
DEFAULT_API_BASE_URL = "https://api.tidesandcurrents.noaa.gov/api/prod"
DEFAULT_APPLICATION = "coastal_explorer"
REQUEST_TIMEOUT_SECONDS = 30
REQUEST_INTERVAL_SECONDS = 0.2
MAX_WATER_LEVEL_CHUNK_DAYS = 30


def schema(configuration: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {
            "schema": DESTINATION_SCHEMA,
            "table": PREDICTIONS_TABLE,
            "primary_key": ["station_id", "timestamp_utc"],
        },
        {
            "schema": DESTINATION_SCHEMA,
            "table": WATER_LEVELS_TABLE,
            "primary_key": ["station_id", "timestamp_utc"],
        },
    ]


def parse_station_ids(configuration: dict[str, Any]) -> list[str]:
    raw_ids = configuration.get("station_ids", "")
    station_ids = sorted(
        {value.strip() for value in str(raw_ids).split(",") if value.strip()}
    )
    if not station_ids:
        raise ValueError("Configuration must include comma-separated 'station_ids'.")
    if any(not station_id.isdigit() for station_id in station_ids):
        raise ValueError("'station_ids' must contain only numeric NOAA station IDs.")
    return station_ids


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


def parse_noaa_timestamp(value: str) -> str:
    parsed = datetime.strptime(value, "%Y-%m-%d %H:%M").replace(
        tzinfo=timezone.utc
    )
    return parsed.isoformat()


def fetch_product(
    session: requests.Session,
    api_base_url: str,
    params: dict[str, Any],
) -> dict[str, Any]:
    response = session.get(
        f"{api_base_url.rstrip('/')}/datagetter",
        params=params,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise RuntimeError("NOAA API returned a non-object JSON response.")
    if payload.get("error"):
        raise RuntimeError(
            f"NOAA API error for station {params.get('station')}: "
            f"{payload['error']!r}"
        )
    return payload


def prediction_record(
    station_id: str, row: dict[str, Any], datum: str, retrieved_at: str
) -> dict[str, Any]:
    return {
        "station_id": station_id,
        "timestamp_utc": parse_noaa_timestamp(row["t"]),
        "tide_height_ft": float(row["v"]),
        "prediction_type": row.get("type"),
        "datum": datum,
        "units": "feet",
        "source": "prediction",
        "retrieved_at": retrieved_at,
    }


def water_level_record(
    station_id: str, row: dict[str, Any], datum: str, retrieved_at: str
) -> dict[str, Any]:
    return {
        "station_id": station_id,
        "timestamp_utc": parse_noaa_timestamp(row["t"]),
        "water_level_ft": float(row["v"]),
        "sigma_ft": float(row["s"]) if row.get("s") not in (None, "") else None,
        "flags": row.get("f"),
        "quality": row.get("q"),
        "datum": datum,
        "units": "feet",
        "source": "measurement",
        "retrieved_at": retrieved_at,
    }


def date_chunks(start: date, end: date) -> Iterator[tuple[date, date]]:
    current = start
    while current <= end:
        chunk_end = min(
            current + timedelta(days=MAX_WATER_LEVEL_CHUNK_DAYS - 1),
            end,
        )
        yield current, chunk_end
        current = chunk_end + timedelta(days=1)


def update(configuration: dict[str, Any], state: dict[str, Any]) -> None:
    station_ids = parse_station_ids(configuration)
    datum = str(configuration.get("datum", "MLLW")).upper()
    if datum not in {"MLLW", "MLW", "MHW", "MHHW", "NAVD", "STND"}:
        raise ValueError(f"Unsupported configured NOAA datum: {datum}")

    lookback_days = int(configuration.get("initial_lookback_days", 365))
    overlap_days = int(configuration.get("overlap_days", 2))
    if lookback_days < 1 or overlap_days < 0:
        raise ValueError(
            "Lookback days must be positive and overlap days non-negative."
        )

    api_base_url = str(
        configuration.get("api_base_url", DEFAULT_API_BASE_URL)
    ).rstrip("/")
    application = str(configuration.get("application", DEFAULT_APPLICATION))
    sync_date = datetime.now(timezone.utc).date()
    retrieved_at = datetime.now(timezone.utc).isoformat()
    prediction_end_date = sync_date + timedelta(
        days=int(configuration.get("prediction_days", 7))
    )
    if prediction_end_date < sync_date:
        raise ValueError("'prediction_days' must be zero or greater.")
    session = make_session()

    for station_id in station_ids:
        prediction_payload = fetch_product(
            session,
            api_base_url,
            {
                "station": station_id,
                "product": "predictions",
                "begin_date": sync_date.strftime("%Y%m%d"),
                "end_date": prediction_end_date.strftime("%Y%m%d"),
                "datum": datum,
                "time_zone": "gmt",
                "units": "english",
                "interval": "h",
                "format": "json",
                "application": application,
            },
        )
        time.sleep(REQUEST_INTERVAL_SECONDS)
        predictions = prediction_payload.get("predictions")
        if not isinstance(predictions, list):
            raise RuntimeError(
                f"NOAA predictions response for station {station_id} "
                "did not contain a predictions array."
            )
        if not predictions:
            raise RuntimeError(
                f"NOAA returned no hourly predictions for station {station_id}."
            )
        for row in predictions:
            op.upsert(
                table=PREDICTIONS_TABLE,
                schema=DESTINATION_SCHEMA,
                data=prediction_record(station_id, row, datum, retrieved_at),
            )
        op.checkpoint(state=state)

        state_key = f"water_levels_through_{station_id}"
        previous_end = state.get(state_key)
        if previous_end:
            start_date = max(
                date.fromisoformat(previous_end) - timedelta(days=overlap_days),
                sync_date - timedelta(days=lookback_days),
            )
        else:
            start_date = sync_date - timedelta(days=lookback_days)

        for chunk_start, chunk_end in date_chunks(start_date, sync_date):
            payload = fetch_product(
                session,
                api_base_url,
                {
                    "station": station_id,
                    "product": "water_level",
                    "begin_date": chunk_start.strftime("%Y%m%d"),
                    "end_date": chunk_end.strftime("%Y%m%d"),
                    "datum": datum,
                    "time_zone": "gmt",
                    "units": "english",
                    "format": "json",
                    "application": application,
                },
            )
            time.sleep(REQUEST_INTERVAL_SECONDS)
            rows = payload.get("data")
            if not isinstance(rows, list):
                raise RuntimeError(
                    f"NOAA water-level response for station {station_id} "
                    "did not contain a data array."
                )
            if not rows:
                log.warning(
                    f"NOAA returned no water-level observations for station "
                    f"{station_id} from {chunk_start.isoformat()} through "
                    f"{chunk_end.isoformat()}."
                )
            for row in rows:
                op.upsert(
                    table=WATER_LEVELS_TABLE,
                    schema=DESTINATION_SCHEMA,
                    data=water_level_record(
                        station_id, row, datum, retrieved_at
                    ),
                )

            updated_state = dict(state)
            updated_state[state_key] = chunk_end.isoformat()
            op.checkpoint(state=updated_state)
            state = updated_state

    log.info(
        f"NOAA sync completed for {len(station_ids)} stations through "
        f"{sync_date.isoformat()}."
    )


connector = Connector(update=update, schema=schema)

if __name__ == "__main__":
    connector.run()

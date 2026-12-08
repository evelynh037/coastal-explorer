import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd


_IDENTIFIER_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


@dataclass(frozen=True)
class LowTideWindow:
    starts_at: datetime
    low_tide_at: datetime
    ends_at: datetime
    low_tide_height_ft: float


def build_low_tide_window(
    tide: pd.DataFrame,
    visit_date: date,
    window_duration: timedelta = timedelta(hours=2),
    not_before: datetime | None = None,
) -> LowTideWindow | None:
    if window_duration <= timedelta(0):
        raise ValueError("window_duration must be greater than zero.")
    if tide.empty or not {"local_timestamp", "water_level_ft"} <= set(tide.columns):
        return None

    usable = tide[["local_timestamp", "water_level_ft"]].copy()
    usable["local_timestamp"] = pd.to_datetime(
        usable["local_timestamp"], errors="coerce"
    )
    usable["water_level_ft"] = pd.to_numeric(
        usable["water_level_ft"], errors="coerce"
    )
    usable = usable.dropna()
    usable = usable[
        usable["local_timestamp"].dt.date == visit_date
    ]
    if not_before is not None:
        if not_before.tzinfo is not None:
            not_before = not_before.replace(tzinfo=None)
        usable = usable[
            usable["local_timestamp"] >= pd.Timestamp(not_before)
        ]
    if usable.empty:
        return None

    lowest = usable.loc[usable["water_level_ft"].idxmin()]
    low_tide_at = lowest["local_timestamp"].to_pydatetime()
    half_window = window_duration / 2
    day_start = datetime.combine(visit_date, time.min)
    day_end = day_start + timedelta(days=1)
    window_start = max(day_start, low_tide_at - half_window)
    if not_before is not None:
        window_start = max(window_start, not_before)
    return LowTideWindow(
        starts_at=window_start,
        low_tide_at=low_tide_at,
        ends_at=min(day_end, low_tide_at + half_window),
        low_tide_height_ft=float(lowest["water_level_ft"]),
    )


def has_adequate_hourly_forecast_coverage(
    tide: pd.DataFrame,
    minimum_points: int = 18,
    minimum_span: timedelta = timedelta(hours=17),
    not_before: datetime | None = None,
) -> bool:
    if not {"local_timestamp", "water_level_ft"} <= set(tide.columns):
        return False
    usable = tide[["local_timestamp", "water_level_ft"]].copy()
    usable["local_timestamp"] = pd.to_datetime(
        usable["local_timestamp"], errors="coerce"
    )
    usable["water_level_ft"] = pd.to_numeric(
        usable["water_level_ft"], errors="coerce"
    )
    usable = usable.dropna().drop_duplicates(subset=["local_timestamp"])
    if not_before is not None:
        if not_before.tzinfo is not None:
            not_before = not_before.replace(tzinfo=None)
        usable = usable[
            usable["local_timestamp"] >= pd.Timestamp(not_before)
        ]
    if len(usable) < minimum_points:
        return False
    return (
        usable["local_timestamp"].max() - usable["local_timestamp"].min()
        >= minimum_span
    )


def local_current_date(
    timezone_name: str, instant: datetime | None = None
) -> date:
    current = instant or datetime.now(timezone.utc)
    if current.tzinfo is None:
        raise ValueError("instant must include a timezone.")
    return current.astimezone(ZoneInfo(timezone_name)).date()


def quote_identifier(value: str) -> str:
    if not _IDENTIFIER_PATTERN.fullmatch(value):
        raise ValueError(f"Invalid Snowflake identifier: {value!r}")
    return f'"{value.upper()}"'


def qualified_table(database: str, schema: str, table: str) -> str:
    return ".".join(
        quote_identifier(part) for part in (database, schema, table)
    )


def connection_options(environ: Mapping[str, str]) -> dict[str, str]:
    database = environ.get("APP_SNOWFLAKE_DATABASE") or environ.get(
        "SNOWFLAKE_DATABASE"
    )
    required = {
        "SNOWFLAKE_ACCOUNT": environ.get("SNOWFLAKE_ACCOUNT"),
        "SNOWFLAKE_USER": environ.get("SNOWFLAKE_USER"),
        "SNOWFLAKE_WAREHOUSE": environ.get("SNOWFLAKE_WAREHOUSE"),
        "APP_SNOWFLAKE_DATABASE or SNOWFLAKE_DATABASE": database,
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        raise ValueError(
            "Missing required Snowflake settings: " + ", ".join(missing)
        )

    options = {
        "account": environ["SNOWFLAKE_ACCOUNT"],
        "user": environ["SNOWFLAKE_USER"],
        "warehouse": environ["SNOWFLAKE_WAREHOUSE"],
        "database": database,
        "schema": environ.get("APP_SNOWFLAKE_MARTS_SCHEMA", "MARTS"),
        "application": "COASTAL_EXPLORER_STREAMLIT",
    }
    role = environ.get("APP_SNOWFLAKE_ROLE") or environ.get("SNOWFLAKE_ROLE")
    if role:
        options["role"] = role

    private_key_path = environ.get("SNOWFLAKE_PRIVATE_KEY_PATH")
    password = environ.get("SNOWFLAKE_PASSWORD")
    if private_key_path:
        options["private_key_file"] = private_key_path
        passphrase = environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
        if passphrase:
            options["private_key_file_pwd"] = passphrase
    elif password:
        options["password"] = password
    else:
        raise ValueError(
            "Set SNOWFLAKE_PASSWORD or SNOWFLAKE_PRIVATE_KEY_PATH for authentication."
        )
    return options


def fetch_dataframe(
    connection: Any, query: str, parameters: Sequence[Any] = ()
) -> pd.DataFrame:
    cursor = connection.cursor()
    try:
        cursor.execute(query, tuple(parameters))
        column_names = [description[0].lower() for description in cursor.description]
        return pd.DataFrame.from_records(
            cursor.fetchall(), columns=column_names
        )
    finally:
        cursor.close()

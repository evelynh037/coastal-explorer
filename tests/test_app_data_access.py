import unittest
from datetime import date, datetime, timedelta, timezone

import pandas as pd

from app.data_access import (
    build_low_tide_window,
    connection_options,
    fetch_dataframe,
    has_adequate_hourly_forecast_coverage,
    local_current_date,
    qualified_table,
)


class FakeCursor:
    description = [("BEACH_ID",), ("NAME",)]

    def __init__(self) -> None:
        self.executed_query = None
        self.executed_parameters = None
        self.closed = False

    def execute(self, query, parameters):
        self.executed_query = query
        self.executed_parameters = parameters

    def fetchall(self):
        return [("la-jolla-cove", "La Jolla Cove")]

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self) -> None:
        self.fake_cursor = FakeCursor()

    def cursor(self):
        return self.fake_cursor


class DataAccessTests(unittest.TestCase):
    def test_build_low_tide_window_centers_two_hours_on_low(self):
        visit_date = date(2026, 12, 8)
        tide = pd.DataFrame(
            {
                "local_timestamp": [
                    datetime(2026, 12, 8, 8),
                    datetime(2026, 12, 8, 9),
                    datetime(2026, 12, 8, 10),
                ],
                "water_level_ft": [0.4, 0.1, 0.5],
            }
        )
        window = build_low_tide_window(tide, visit_date)
        self.assertIsNotNone(window)
        self.assertEqual(window.starts_at, datetime(2026, 12, 8, 8))
        self.assertEqual(window.low_tide_at, datetime(2026, 12, 8, 9))
        self.assertEqual(window.ends_at, datetime(2026, 12, 8, 10))
        self.assertEqual(window.low_tide_height_ft, 0.1)

    def test_build_low_tide_window_stays_within_selected_date(self):
        visit_date = date(2026, 12, 8)
        tide = pd.DataFrame(
            {
                "local_timestamp": [datetime(2026, 12, 8, 0)],
                "water_level_ft": [0.1],
            }
        )
        window = build_low_tide_window(
            tide, visit_date, timedelta(hours=2)
        )
        self.assertEqual(window.starts_at, datetime(2026, 12, 8, 0))
        self.assertEqual(window.ends_at, datetime(2026, 12, 8, 1))

    def test_build_low_tide_window_uses_next_low_after_current_time(self):
        visit_date = date(2026, 12, 8)
        tide = pd.DataFrame(
            {
                "local_timestamp": [
                    datetime(2026, 12, 8, 8),
                    datetime(2026, 12, 8, 9),
                    datetime(2026, 12, 8, 12),
                    datetime(2026, 12, 8, 13),
                    datetime(2026, 12, 8, 14),
                ],
                "water_level_ft": [0.1, 0.2, 0.5, 0.05, 0.2],
            }
        )
        now = datetime(2026, 12, 8, 11, 30)
        window = build_low_tide_window(
            tide, visit_date, not_before=now
        )
        self.assertEqual(window.low_tide_at, datetime(2026, 12, 8, 13))
        self.assertEqual(window.starts_at, datetime(2026, 12, 8, 12))

    def test_forecast_coverage_requires_enough_points_across_the_day(self):
        timestamps = pd.date_range(
            "2026-12-08 00:00", periods=24, freq="h"
        )
        full_day = pd.DataFrame(
            {"local_timestamp": timestamps, "water_level_ft": 0.5}
        )
        short_forecast = full_day.iloc[:12]
        self.assertTrue(has_adequate_hourly_forecast_coverage(full_day))
        self.assertFalse(has_adequate_hourly_forecast_coverage(short_forecast))

    def test_forecast_coverage_can_validate_upcoming_hours_today(self):
        today = pd.DataFrame(
            {
                "local_timestamp": pd.date_range(
                    "2026-12-08 12:00", periods=4, freq="h"
                ),
                "water_level_ft": [0.4, 0.2, 0.1, 0.3],
            }
        )
        now = datetime(2026, 12, 8, 11, 30)
        self.assertTrue(
            has_adequate_hourly_forecast_coverage(
                today,
                minimum_points=3,
                minimum_span=timedelta(hours=2),
                not_before=now,
            )
        )
        self.assertFalse(
            has_adequate_hourly_forecast_coverage(
                today.iloc[:2],
                minimum_points=3,
                minimum_span=timedelta(hours=2),
                not_before=now,
            )
        )

    def test_local_date_respects_california_and_hawaii_timezones(self):
        instant = datetime(2026, 1, 1, 9, tzinfo=timezone.utc)
        self.assertEqual(
            local_current_date("America/Los_Angeles", instant).isoformat(),
            "2026-01-01",
        )
        self.assertEqual(
            local_current_date("Pacific/Honolulu", instant).isoformat(),
            "2025-12-31",
        )

    def test_qualified_table_quotes_valid_identifiers(self):
        self.assertEqual(
            qualified_table("dbt_db", "marts", "fct_species_rolling"),
            '"DBT_DB"."MARTS"."FCT_SPECIES_ROLLING"',
        )

    def test_qualified_table_rejects_sql_fragments(self):
        with self.assertRaises(ValueError):
            qualified_table("DBT_DB", "MARTS", 'x"; DROP TABLE users; --')

    def test_connection_options_supports_password_auth(self):
        options = connection_options(
            {
                "SNOWFLAKE_ACCOUNT": "account",
                "SNOWFLAKE_USER": "reader",
                "SNOWFLAKE_PASSWORD": "do-not-log",
                "SNOWFLAKE_WAREHOUSE": "COMPUTE_WH",
                "SNOWFLAKE_DATABASE": "DBT_DB",
                "APP_SNOWFLAKE_ROLE": "COASTAL_READER",
            }
        )
        self.assertEqual(options["database"], "DBT_DB")
        self.assertEqual(options["role"], "COASTAL_READER")
        self.assertEqual(options["password"], "do-not-log")
        self.assertEqual(options["schema"], "MARTS")

    def test_connection_options_supports_key_pair_auth(self):
        options = connection_options(
            {
                "SNOWFLAKE_ACCOUNT": "account",
                "SNOWFLAKE_USER": "reader",
                "SNOWFLAKE_PRIVATE_KEY_PATH": "/keys/reader.p8",
                "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE": "passphrase",
                "SNOWFLAKE_WAREHOUSE": "COMPUTE_WH",
                "APP_SNOWFLAKE_DATABASE": "DBT_DB",
            }
        )
        self.assertEqual(options["private_key_file"], "/keys/reader.p8")
        self.assertEqual(options["private_key_file_pwd"], "passphrase")
        self.assertNotIn("password", options)

    def test_connection_options_reports_missing_settings(self):
        with self.assertRaisesRegex(ValueError, "SNOWFLAKE_ACCOUNT"):
            connection_options({})

    def test_fetch_dataframe_binds_parameters_and_closes_cursor(self):
        connection = FakeConnection()
        result = fetch_dataframe(connection, "SELECT %s", ("beach-1",))
        self.assertTrue(
            result.equals(
                pd.DataFrame(
                    [("la-jolla-cove", "La Jolla Cove")],
                    columns=["beach_id", "name"],
                )
            )
        )
        self.assertEqual(connection.fake_cursor.executed_parameters, ("beach-1",))
        self.assertTrue(connection.fake_cursor.closed)


if __name__ == "__main__":
    unittest.main()

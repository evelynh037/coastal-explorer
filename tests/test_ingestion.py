from __future__ import annotations

import json
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

from ingestion.generate_connector_config import build_configuration
from ingestion.inaturalist import connector as inaturalist_connector
from ingestion.inaturalist.connector import (
    matched_beach_ids,
    normalize_observation,
    parse_beaches,
    parse_taxon_ids,
    public_coordinates,
)
from ingestion.noaa import connector as noaa_connector
from ingestion.noaa.connector import (
    date_chunks,
    parse_noaa_timestamp,
    parse_station_ids,
    prediction_record,
    water_level_record,
)


class InaturalistConnectorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.beaches = [
            {
                "beach_id": "test-beach",
                "lat": 32.85,
                "lon": -117.272,
                "radius_km": 1,
            }
        ]

    def test_configuration_contains_canonical_beach_centers(self) -> None:
        configuration = build_configuration("inaturalist")
        beaches = json.loads(configuration["beaches_json"])
        self.assertEqual(len(beaches), 7)
        self.assertEqual(beaches[0]["beach_id"], "la-jolla-cove")
        self.assertTrue(all(isinstance(value, str) for value in configuration.values()))

    def test_parse_beaches_rejects_empty_configuration(self) -> None:
        with self.assertRaises(ValueError):
            parse_beaches({"beaches_json": "[]"})

    def test_parse_taxon_ids_deduplicates_and_sorts(self) -> None:
        self.assertEqual(parse_taxon_ids({"taxon_ids": "2,1,2"}), [1, 2])

    def test_matches_only_public_coordinates_inside_radius(self) -> None:
        self.assertEqual(
            matched_beach_ids(
                {"location": "32.85,-117.272"}, self.beaches
            ),
            ["test-beach"],
        )
        self.assertEqual(
            matched_beach_ids({"location": None}, self.beaches),
            [],
        )

    def test_reads_only_public_location_coordinates(self) -> None:
        self.assertEqual(
            public_coordinates(
                {
                    "location": "32.85,-117.272",
                    "private_location": "32.80,-117.30",
                }
            ),
            (32.85, -117.272),
        )
        self.assertIsNone(public_coordinates({"private_location": "32.85,-117.272"}))

    def test_normalizes_observation_and_keeps_source_attribution(self) -> None:
        record = normalize_observation(
            {
                "id": 42,
                "observed_on": "2026-12-01",
                "time_observed_at": None,
                "location": "32.85,-117.272",
                "obscured": False,
                "taxon": {"id": 9, "name": "Example species"},
                "photos": [
                    {
                        "url": "https://example.test/photo.jpg",
                        "license_code": "cc-by",
                        "attribution": "Observer",
                    }
                ],
            },
            self.beaches,
            "2026-12-07T00:00:00+00:00",
        )
        self.assertEqual(record["observation_id"], "42")
        self.assertIsNone(record["time_observed_at"])
        self.assertEqual(record["photo_license"], "cc-by")
        self.assertEqual(record["latitude"], 32.85)
        self.assertEqual(record["longitude"], -117.272)
        self.assertFalse(record["obscured"])
        self.assertEqual(json.loads(record["matched_beach_ids"]), ["test-beach"])

    def test_update_upserts_results_and_checkpoints_after_processing(self) -> None:
        class FakeResponse:
            def raise_for_status(self) -> None:
                pass

            def json(self) -> dict[str, object]:
                return {
                    "total_results": 1,
                    "results": [
                        {
                            "id": 42,
                            "location": "32.85,-117.272",
                            "taxon": {"id": 9, "name": "Example species"},
                        }
                    ],
                }

        configuration = {
            "beaches_json": json.dumps(self.beaches),
            "taxon_ids": "9",
            "page_size": 10,
        }
        with (
            patch.object(inaturalist_connector, "make_session") as make_session,
            patch.object(inaturalist_connector.op, "upsert") as upsert,
            patch.object(inaturalist_connector.op, "checkpoint") as checkpoint,
            patch.object(inaturalist_connector.log, "info"),
            patch.object(inaturalist_connector.time, "sleep"),
        ):
            make_session.return_value.get.return_value = FakeResponse()
            inaturalist_connector.update(configuration, {})

        self.assertEqual(upsert.call_count, 1)
        self.assertEqual(upsert.call_args.kwargs["table"], "raw_species_observations")
        self.assertEqual(checkpoint.call_count, 2)
        self.assertIn(
            "last_successful_sync",
            checkpoint.call_args.kwargs["state"],
        )

    def test_update_uses_updated_since_with_overlap_after_initial_sync(self) -> None:
        class FakeResponse:
            def raise_for_status(self) -> None:
                pass

            def json(self) -> dict[str, object]:
                return {"total_results": 0, "results": []}

        last_sync = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)
        configuration = {
            "beaches_json": json.dumps(self.beaches),
            "taxon_ids": "9",
            "page_size": "10",
            "overlap_hours": "48",
        }
        with (
            patch.object(inaturalist_connector, "make_session") as make_session,
            patch.object(inaturalist_connector.op, "upsert"),
            patch.object(inaturalist_connector.op, "checkpoint"),
            patch.object(inaturalist_connector.log, "info"),
            patch.object(inaturalist_connector.time, "sleep"),
        ):
            make_session.return_value.get.return_value = FakeResponse()
            inaturalist_connector.update(
                configuration,
                {"last_successful_sync": last_sync.isoformat()},
            )

        params = make_session.return_value.get.call_args.kwargs["params"]
        expected_since = (last_sync - timedelta(hours=48)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        self.assertEqual(params["updated_since"], expected_since)
        self.assertNotIn("d1", params)


class NoaaConnectorTests(unittest.TestCase):
    def test_configuration_uses_unique_stations_from_beach_csv(self) -> None:
        configuration = build_configuration("noaa")
        self.assertEqual(
            configuration["station_ids"], "1612340,9410230,9413450"
        )
        self.assertTrue(all(isinstance(value, str) for value in configuration.values()))

    def test_parse_station_ids_deduplicates_and_validates(self) -> None:
        self.assertEqual(
            parse_station_ids({"station_ids": "9410230,9410230"}),
            ["9410230"],
        )
        with self.assertRaises(ValueError):
            parse_station_ids({"station_ids": "not-a-station"})

    def test_noaa_timestamp_is_explicitly_utc(self) -> None:
        self.assertEqual(
            parse_noaa_timestamp("2026-12-07 12:00"),
            "2026-12-07T12:00:00+00:00",
        )

    def test_builds_distinct_prediction_and_measurement_records(self) -> None:
        prediction = prediction_record(
            "9410230",
            {"t": "2026-12-07 12:00", "v": "1.25"},
            "MLLW",
            "2026-12-07T12:00:00+00:00",
        )
        measurement = water_level_record(
            "9410230",
            {"t": "2026-12-07 12:00", "v": "1.10", "s": "0.02", "f": "0"},
            "MLLW",
            "2026-12-07T12:00:00+00:00",
        )
        self.assertEqual(prediction["source"], "prediction")
        self.assertEqual(prediction["tide_height_ft"], 1.25)
        self.assertEqual(measurement["source"], "measurement")
        self.assertEqual(measurement["water_level_ft"], 1.1)

    def test_chunks_water_level_requests_to_thirty_days(self) -> None:
        chunks = list(date_chunks(date(2026, 1, 1), date(2026, 2, 1)))
        self.assertEqual(chunks[0], (date(2026, 1, 1), date(2026, 1, 30)))
        self.assertEqual(chunks[1], (date(2026, 1, 31), date(2026, 2, 1)))

    def test_update_upserts_predictions_and_measurements(self) -> None:
        station_id = "9410230"
        through_tomorrow = (
            datetime.now(timezone.utc).date() + timedelta(days=1)
        ).isoformat()
        configuration = {"station_ids": station_id, "datum": "MLLW"}
        state = {f"water_levels_through_{station_id}": through_tomorrow}
        responses = [
            {
                "predictions": [
                    {"t": "2026-12-07 12:00", "v": "1.25"}
                ]
            },
            {"data": [{"t": "2026-12-07 12:00", "v": "1.10", "s": "0.02"}]},
        ]
        with (
            patch.object(noaa_connector, "fetch_product", side_effect=responses),
            patch.object(noaa_connector.op, "upsert") as upsert,
            patch.object(noaa_connector.op, "checkpoint") as checkpoint,
            patch.object(noaa_connector.log, "info"),
            patch.object(noaa_connector.time, "sleep"),
        ):
            noaa_connector.update(configuration, state)

        self.assertEqual(upsert.call_count, 2)
        self.assertEqual(
            upsert.call_args_list[0].kwargs["table"],
            "raw_tide_predictions",
        )
        self.assertEqual(
            upsert.call_args_list[1].kwargs["table"],
            "raw_water_levels",
        )
        self.assertEqual(checkpoint.call_count, 2)

    def test_update_limits_historical_pull_to_checkpoint_overlap(self) -> None:
        station_id = "9410230"
        previous_sync_date = datetime.now(timezone.utc).date() - timedelta(days=1)
        configuration = {
            "station_ids": station_id,
            "datum": "MLLW",
            "overlap_days": "2",
        }
        state = {
            f"water_levels_through_{station_id}": previous_sync_date.isoformat()
        }
        with (
            patch.object(noaa_connector, "fetch_product") as fetch_product,
            patch.object(noaa_connector.op, "upsert"),
            patch.object(noaa_connector.op, "checkpoint"),
            patch.object(noaa_connector.log, "info"),
            patch.object(noaa_connector.time, "sleep"),
        ):
            fetch_product.side_effect = [
                {"predictions": [{"t": "2026-12-07 12:00", "v": "1.25"}]},
                {"data": [{"t": "2026-12-07 12:00", "v": "1.10"}]},
            ]
            noaa_connector.update(configuration, state)

        water_level_params = fetch_product.call_args_list[1].args[2]
        expected_start = previous_sync_date - timedelta(days=2)
        self.assertEqual(
            water_level_params["begin_date"], expected_start.strftime("%Y%m%d")
        )
        self.assertNotEqual(
            water_level_params["begin_date"],
            (datetime.now(timezone.utc).date() - timedelta(days=365)).strftime(
                "%Y%m%d"
            ),
        )


if __name__ == "__main__":
    unittest.main()

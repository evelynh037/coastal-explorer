from datetime import datetime, timezone
import unittest

from orchestration.dags.fivetran_api import (
    _parse_timestamp,
    inspect_sync,
    sync_succeeded,
    trigger_sync,
)


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, get_responses=(), post_response=None):
        self.get_responses = list(get_responses)
        self.post_response = post_response or FakeResponse(
            {"code": "Success", "message": "Sync triggered", "data": {}}
        )
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append(("GET", url, kwargs))
        return self.get_responses.pop(0)

    def post(self, url, **kwargs):
        self.calls.append(("POST", url, kwargs))
        return self.post_response


def connection(succeeded_at, failed_at, sync_state="scheduled"):
    return {
        "code": "Success",
        "data": {
            "succeeded_at": succeeded_at,
            "failed_at": failed_at,
            "status": {"sync_state": sync_state},
        },
    }


class FivetranApiTests(unittest.TestCase):
    def test_trigger_sync_captures_baseline_and_forces_sync(self):
        session = FakeSession(
            get_responses=[
                FakeResponse(connection("2026-12-06T09:00:00Z", None))
            ]
        )
        baseline = trigger_sync(
            "conn-id",
            ("api-key", "api-secret"),
            session=session,
        )
        self.assertEqual(baseline["connection_id"], "conn-id")
        self.assertEqual(baseline["succeeded_at"], "2026-12-06T09:00:00Z")
        self.assertIsNone(baseline["failed_at"])
        self.assertEqual(baseline["sync_state"], "scheduled")
        self.assertIsNotNone(_parse_timestamp(baseline["trigger_requested_at"]))
        self.assertIsNotNone(_parse_timestamp(baseline["trigger_response_at"]))
        self.assertEqual(baseline["pre_trigger_http_status"], 200)
        self.assertEqual(baseline["pre_trigger_api_code"], "Success")
        self.assertEqual(baseline["trigger_http_status"], 200)
        self.assertEqual(baseline["trigger_api_code"], "Success")
        method, url, kwargs = session.calls[1]
        self.assertEqual(method, "POST")
        self.assertTrue(url.endswith("/connections/conn-id/sync"))
        self.assertEqual(kwargs["json"], {"force": True})
        self.assertEqual(kwargs["auth"], ("api-key", "api-secret"))

    def test_trigger_sync_refuses_an_already_running_connection(self):
        session = FakeSession(
            get_responses=[
                FakeResponse(
                    connection(None, None, sync_state="syncing")
                )
            ]
        )
        with self.assertRaisesRegex(RuntimeError, "already syncing"):
            trigger_sync("conn-id", ("key", "secret"), session=session)
        self.assertEqual(len(session.calls), 1)

    def test_trigger_sync_refuses_a_paused_connection(self):
        session = FakeSession(
            get_responses=[
                FakeResponse(connection(None, None, sync_state="paused"))
            ]
        )
        with self.assertRaisesRegex(RuntimeError, "is paused"):
            trigger_sync("conn-id", ("key", "secret"), session=session)
        self.assertEqual(len(session.calls), 1)

    def test_trigger_sync_rejects_unsuccessful_connection_api_response(self):
        session = FakeSession(
            get_responses=[
                FakeResponse(
                    {
                        "code": "InvalidInput",
                        "message": "Connection unavailable",
                        "data": connection(None, None)["data"],
                    }
                )
            ]
        )
        with self.assertRaisesRegex(RuntimeError, "Connection unavailable"):
            trigger_sync("conn-id", ("key", "secret"), session=session)
        self.assertEqual(len(session.calls), 1)

    def test_sync_succeeded_requires_a_newer_success_timestamp(self):
        baseline = {
            "succeeded_at": "2026-12-06T09:00:00Z",
            "failed_at": None,
        }
        old_sync = FakeSession(
            get_responses=[
                FakeResponse(connection("2026-12-06T09:00:00Z", None))
            ]
        )
        self.assertFalse(
            sync_succeeded("conn-id", baseline, ("key", "secret"), session=old_sync)
        )

        completed_sync = FakeSession(
            get_responses=[
                FakeResponse(connection("2026-12-07T09:10:00Z", None))
            ]
        )
        self.assertTrue(
            sync_succeeded(
                "conn-id", baseline, ("key", "secret"), session=completed_sync
            )
        )

    def test_sync_succeeded_raises_for_new_failed_sync(self):
        baseline = {
            "succeeded_at": "2026-12-06T09:00:00Z",
            "failed_at": None,
        }
        session = FakeSession(
            get_responses=[
                FakeResponse(
                    connection(
                        "2026-12-06T09:00:00Z",
                        "2026-12-07T09:10:00Z",
                        sync_state="failed",
                    )
                )
            ]
        )
        with self.assertRaisesRegex(RuntimeError, "sync.*failed"):
            sync_succeeded(
                "conn-id", baseline, ("key", "secret"), session=session
            )

    def test_sync_succeeded_raises_for_broken_connection(self):
        session = FakeSession(
            get_responses=[
                FakeResponse(connection(None, None, sync_state="broken"))
            ]
        )
        with self.assertRaisesRegex(RuntimeError, "sync_state='broken'"):
            sync_succeeded(
                "conn-id", {}, ("key", "secret"), session=session
            )

    def test_sync_succeeded_fails_instead_of_waiting_when_paused(self):
        session = FakeSession(
            get_responses=[
                FakeResponse(connection("2026-12-06T09:00:00Z", None, "paused"))
            ]
        )
        with self.assertRaisesRegex(RuntimeError, "paused"):
            sync_succeeded(
                "conn-id",
                {"succeeded_at": "2026-12-06T09:00:00Z", "failed_at": None},
                ("key", "secret"),
                session=session,
            )

    def test_new_success_is_accepted_when_connector_is_paused_after_completion(self):
        session = FakeSession(
            get_responses=[
                FakeResponse(connection("2026-12-07T09:10:00Z", None, "paused"))
            ]
        )
        result = inspect_sync(
            "conn-id",
            {"succeeded_at": "2026-12-06T09:00:00Z", "failed_at": None},
            ("key", "secret"),
            session=session,
        )
        self.assertTrue(result["completed"])
        self.assertFalse(result["failed"])

    def test_waits_if_a_new_success_timestamp_is_seen_while_still_syncing(self):
        session = FakeSession(
            get_responses=[
                FakeResponse(connection("2026-12-07T09:10:00Z", None, "syncing"))
            ]
        )
        result = inspect_sync(
            "conn-id",
            {"succeeded_at": "2026-12-06T09:00:00Z", "failed_at": None},
            ("key", "secret"),
            session=session,
        )
        self.assertFalse(result["completed"])
        self.assertFalse(result["failed"])
        self.assertEqual(result["reason"], "The connector is still syncing.")

    def test_timestamp_offsets_are_normalized_to_utc(self):
        self.assertEqual(
            _parse_timestamp("2026-12-07T10:00:00-05:00"),
            datetime(2026, 12, 7, 15, 0, tzinfo=timezone.utc),
        )


if __name__ == "__main__":
    unittest.main()

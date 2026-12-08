from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import requests


DEFAULT_API_BASE_URL = "https://api.fivetran.com/v1"
REQUEST_TIMEOUT_SECONDS = 30


def _parse_timestamp(value: str | None) -> datetime | None:
    if not value:
        return None
    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if timestamp.tzinfo is None:
        return timestamp.replace(tzinfo=timezone.utc)
    return timestamp.astimezone(timezone.utc)


def _get_connection(
    session: Any,
    api_base_url: str,
    auth: tuple[str, str],
    connection_id: str,
) -> dict[str, Any]:
    response = session.get(
        f"{api_base_url.rstrip('/')}/connections/{connection_id}",
        auth=auth,
        headers={"Accept": "application/json"},
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    payload = response.json()
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(payload, dict) or payload.get("code") != "Success":
        message = payload.get("message", "Unknown API response") if isinstance(
            payload, dict
        ) else "Invalid API response"
        raise RuntimeError(
            f"Fivetran connection request for {connection_id} failed: {message}"
        )
    if not isinstance(data, dict):
        raise RuntimeError(
            f"Fivetran returned an invalid connection response for {connection_id}."
        )
    data["_http_status"] = response.status_code
    data["_api_code"] = payload.get("code")
    data["_api_message"] = payload.get("message")
    return data


def trigger_sync(
    connection_id: str,
    auth: tuple[str, str],
    api_base_url: str = DEFAULT_API_BASE_URL,
    session: Any = requests,
) -> dict[str, Any]:
    connection = _get_connection(
        session, api_base_url, auth, connection_id
    )
    status = connection.get("status")
    if not isinstance(status, dict):
        raise RuntimeError(
            f"Fivetran connection {connection_id} did not return a sync status."
        )
    if status.get("sync_state") == "syncing":
        raise RuntimeError(
            f"Fivetran connection {connection_id} is already syncing. "
            "Disable its independent schedule or wait for that sync to finish."
        )
    if status.get("sync_state") == "paused":
        raise RuntimeError(
            f"Fivetran connection {connection_id} is paused and cannot start "
            "a sync. Resume it in Fivetran, then trigger a new Airflow run."
        )
    if status.get("sync_state") == "broken":
        raise RuntimeError(
            f"Fivetran connection {connection_id} is broken; inspect and "
            "repair it in Fivetran before retrying."
        )

    trigger_requested_at = datetime.now(timezone.utc).isoformat()
    baseline = {
        "connection_id": connection_id,
        "succeeded_at": connection.get("succeeded_at"),
        "failed_at": connection.get("failed_at"),
        "trigger_requested_at": trigger_requested_at,
        "sync_state": status.get("sync_state"),
        "pre_trigger_http_status": connection.get("_http_status"),
        "pre_trigger_api_code": connection.get("_api_code"),
        "pre_trigger_api_message": connection.get("_api_message"),
    }
    response = session.post(
        f"{api_base_url.rstrip('/')}/connections/{connection_id}/sync",
        auth=auth,
        headers={"Accept": "application/json"},
        json={"force": True},
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict) or payload.get("code") != "Success":
        message = payload.get("message", "Unknown API response") if isinstance(
            payload, dict
        ) else "Invalid API response"
        raise RuntimeError(
            f"Could not trigger Fivetran sync for {connection_id}: {message}"
        )
    baseline["trigger_http_status"] = response.status_code
    baseline["trigger_api_code"] = payload.get("code")
    baseline["trigger_api_message"] = payload.get("message")
    baseline["trigger_response_at"] = datetime.now(timezone.utc).isoformat()
    response_data = payload.get("data")
    if isinstance(response_data, dict) and isinstance(
        response_data.get("sync_id"), str
    ):
        baseline["sync_id"] = response_data["sync_id"]
    return baseline


def inspect_sync(
    connection_id: str,
    baseline: dict[str, Any],
    auth: tuple[str, str],
    api_base_url: str = DEFAULT_API_BASE_URL,
    session: Any = requests,
) -> dict[str, Any]:
    connection = _get_connection(
        session, api_base_url, auth, connection_id
    )
    status = connection.get("status")
    if not isinstance(status, dict):
        raise RuntimeError(
            f"Fivetran connection {connection_id} did not return a sync status."
        )
    state = status.get("sync_state")

    baseline_success = _parse_timestamp(baseline.get("succeeded_at"))
    baseline_failure = _parse_timestamp(baseline.get("failed_at"))
    succeeded_at = _parse_timestamp(connection.get("succeeded_at"))
    failed_at = _parse_timestamp(connection.get("failed_at"))
    trigger_requested_at = _parse_timestamp(baseline.get("trigger_requested_at"))
    trigger_response_at = _parse_timestamp(baseline.get("trigger_response_at"))
    new_success = (
        succeeded_at is not None
        and (baseline_success is None or succeeded_at > baseline_success)
    )
    new_failure = (
        failed_at is not None
        and (baseline_failure is None or failed_at > baseline_failure)
    )

    latest_sync_failed = new_failure and (
        not new_success
        or (succeeded_at is not None and failed_at >= succeeded_at)
    )
    result: dict[str, Any] = {
        "connection_id": connection_id,
        "http_status": connection.get("_http_status"),
        "api_code": connection.get("_api_code"),
        "api_message": connection.get("_api_message"),
        "sync_state": state,
        "sync_id": baseline.get("sync_id"),
        "baseline_succeeded_at": baseline.get("succeeded_at"),
        "baseline_failed_at": baseline.get("failed_at"),
        "trigger_requested_at": baseline.get("trigger_requested_at"),
        "trigger_requested_at_utc": (
            trigger_requested_at.isoformat() if trigger_requested_at else None
        ),
        "trigger_response_at": baseline.get("trigger_response_at"),
        "trigger_response_at_utc": (
            trigger_response_at.isoformat() if trigger_response_at else None
        ),
        "succeeded_at": connection.get("succeeded_at"),
        "failed_at": connection.get("failed_at"),
        "baseline_succeeded_at_utc": (
            baseline_success.isoformat() if baseline_success else None
        ),
        "baseline_failed_at_utc": (
            baseline_failure.isoformat() if baseline_failure else None
        ),
        "succeeded_at_utc": succeeded_at.isoformat() if succeeded_at else None,
        "failed_at_utc": failed_at.isoformat() if failed_at else None,
        "new_success": new_success,
        "new_failure": new_failure,
        "completed": False,
        "failed": False,
        "reason": "",
    }

    if state in {"broken", "failed"}:
        result["failed"] = True
        result["reason"] = f"Fivetran reports sync_state={state!r}."
    elif latest_sync_failed:
        result["failed"] = True
        result["reason"] = "The latest sync failed after the previous success."
    elif new_success and state != "syncing":
        result["completed"] = True
        result["reason"] = "A newer successful sync has completed."
    elif state == "paused":
        result["failed"] = True
        result["reason"] = (
            "The connector is paused and no newer successful sync exists."
        )
    elif state == "syncing":
        result["reason"] = "The connector is still syncing."
    else:
        result["reason"] = (
            "No succeeded_at timestamp newer than the trigger baseline."
        )
    return result


def sync_succeeded(
    connection_id: str,
    baseline: dict[str, Any],
    auth: tuple[str, str],
    api_base_url: str = DEFAULT_API_BASE_URL,
    session: Any = requests,
) -> bool:
    result = inspect_sync(
        connection_id,
        baseline,
        auth,
        api_base_url=api_base_url,
        session=session,
    )
    if result["failed"]:
        raise RuntimeError(
            f"Fivetran connection {connection_id}: {result['reason']}"
        )
    return result["completed"]

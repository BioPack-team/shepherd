"""TRAPI validation helpers for the tests."""

from typing import Any

from translator_tom import Response

from shepherd_utils.trapi import SCHEMA_VERSION


def check_undelivered_response(response: dict[str, Any]) -> None:
    """Raise unless ``response`` is valid TRAPI 2.0 but for its version.

    ``Response.schema_version`` is required, and is only added when a response
    is delivered (``shepherd_utils.trapi.finalize_response`` /
    ``wrap_stored_response``), so what a worker stores doesn't carry it.
    A delivered response is checked with ``Response.from_dict`` directly.
    """
    Response.from_dict({"schema_version": SCHEMA_VERSION, **response})

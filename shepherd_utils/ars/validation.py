"""Whether a query's ARA responses are validated against TRAPI 2.0.

A query decides with upstream's ``validate`` flag (the top-level member of the
/ars/api/submit body, kept in the parent's ``params`` and copied to every
child): when it sent one, its truthiness decides. When it did not, the
``ars_validate_responses`` setting (env ``ARS_VALIDATE_RESPONSES``, default
false) does. So by default only a query that asks for validation gets it.

The server (for the response cache key) and ``ars_premerge`` (for the stage
itself) both resolve it here, and so read the same setting: deploy them with
the same value.
"""

from typing import Any, Mapping

from shepherd_utils.config import settings


def validation_requested(holder: Any) -> bool:
    """``holder`` is a submit body or a message's ``params``."""
    if isinstance(holder, Mapping) and "validate" in holder:
        return bool(holder["validate"])
    return bool(settings.ars_validate_responses)

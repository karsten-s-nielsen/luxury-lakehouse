"""The one client of the Hugging Face Hub (ADR-024): a time limit on each request, and no progress bar.

The pinned client sends most of its requests with no time limit, so a connection that is dead but not closed holds a
call for ever. Importing this module gives the client a session factory whose sessions add the limits. The client makes
a new session after a `ConnectError` and after a fork, and it sends the request of a listing when the caller reads the
result. A limit in the factory holds in each of these cases; a limit around a call does not.

Each module that talks to the Hub takes its client from `hub_api`; `tests/unit/test_storage_hub.py` refuses a second
maker. This module keeps no token.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Final

import httpx2
from huggingface_hub import HfApi, set_client_factory
from huggingface_hub.errors import HfHubHTTPError
from huggingface_hub.utils import disable_progress_bars
from huggingface_hub.utils._http import default_client_factory

from lakehouse.errors import NoAnswerError

__all__ = ["LIMITS", "error_text", "hub_api", "limited_client", "no_clear_answer"]

#: The time limits of a request, in seconds. The read limit counts from one received part to the next.
LIMITS: Final[Mapping[str, float]] = {"connect": 10.0, "read": 60.0, "write": 60.0, "pool": 10.0}

_URL_QUERY: Final = re.compile(r"(?<=\S)\?[^\s'\"]*=[^\s'\"]*")


def _limit(request: httpx2.Request) -> None:
    """Give the request each limit that it does not have. The client passes an explicit "no limit" with some requests,
    which wins over a default of the session, so this is a request hook."""
    given: Mapping[str, float | None] = request.extensions.get("timeout") or {}
    limits = {name: value if given.get(name) is None else given[name] for name, value in LIMITS.items()}
    request.extensions = {**request.extensions, "timeout": limits}


def limited_client() -> httpx2.Client:
    """A session of the pinned client, with its own hooks, and the limits."""
    client = default_client_factory()
    client.event_hooks["request"].append(_limit)
    return client


def hub_api(token: str | bool | None) -> HfApi:
    """The client for one token. `False` sends no token."""
    return HfApi(token=token)


def no_clear_answer(exc: BaseException) -> bool:
    """Whether a failed call of the Hub can have had its effect: no answer came, or the server gave up (408, 5xx)."""
    if isinstance(exc, HfHubHTTPError):
        return exc.response.status_code == 408 or exc.response.status_code >= 500
    return isinstance(exc, (NoAnswerError, httpx2.TransportError))


def error_text(exc: BaseException) -> str:
    """The class and the text of an error for the operator. The text alone can be empty, and a URL in it loses its
    query, which can hold a signature."""
    return f"{type(exc).__name__}: {_URL_QUERY.sub('', str(exc))}"


set_client_factory(limited_client)
disable_progress_bars()  # each redraw would be a line of a log; HF_HUB_DISABLE_PROGRESS_BARS=0 keeps the bars

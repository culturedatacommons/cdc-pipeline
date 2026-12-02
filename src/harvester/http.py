"""HTTP reads shared by sources and targets."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import Any

import httpx

# Statuses worth retrying: rate limiting and gateway errors usually clear up.
RETRY_STATUSES = frozenset({429, 502, 503, 504})


class HttpError(Exception):
    def __init__(self, status: int, url: str, body: str) -> None:
        super().__init__(f"HTTP {status} from {url}: {body[:300]}")
        self.status = status
        self.url = url
        self.body = body


def get_json(
    client: httpx.Client,
    url: str,
    *,
    headers: Mapping[str, str] | None = None,
    params: Mapping[str, str] | None = None,
    attempts: int = 3,
    backoff: float = 1.0,
    sleep: Callable[[float], None] | None = None,
) -> Any:
    """GET and decode JSON, retrying connection failures and `RETRY_STATUSES`.

    Only for reads. Writes are never retried here: a retried create could run twice.
    """
    return _get(client, url, headers, params, attempts, backoff, sleep).json()


def get_bytes(
    client: httpx.Client,
    url: str,
    *,
    headers: Mapping[str, str] | None = None,
    attempts: int = 3,
    backoff: float = 1.0,
    sleep: Callable[[float], None] | None = None,
) -> bytes:
    """GET a file's bytes, retrying as `get_json` does."""
    return _get(client, url, headers, None, attempts, backoff, sleep).content


def _get(
    client: httpx.Client,
    url: str,
    headers: Mapping[str, str] | None,
    params: Mapping[str, str] | None,
    attempts: int,
    backoff: float,
    sleep: Callable[[float], None] | None,
) -> httpx.Response:
    for attempt in range(1, attempts + 1):
        try:
            response = client.get(url, headers=headers, params=params)
        except httpx.TransportError:
            if attempt == attempts:
                raise
        else:
            if response.status_code not in RETRY_STATUSES or attempt == attempts:
                if response.is_error:
                    raise HttpError(response.status_code, url, response.text)
                return response
        (sleep or time.sleep)(backoff * 2 ** (attempt - 1))
    raise AssertionError("unreachable")

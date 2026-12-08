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
    return _read(client, "GET", url, headers, params, None, attempts, backoff, sleep).json()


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
    return _read(client, "GET", url, headers, None, None, attempts, backoff, sleep).content


def query_bytes(
    client: httpx.Client,
    url: str,
    *,
    body: Mapping[str, Any],
    headers: Mapping[str, str] | None = None,
    retry_also: Callable[[httpx.Response], bool] | None = None,
    attempts: int = 3,
    backoff: float = 1.0,
    sleep: Callable[[float], None] | None = None,
) -> bytes:
    """POST a read-only query and return the response's bytes, retrying as `get_json` does,
    and also any response `retry_also` accepts.

    Only for APIs that take queries by POST. A query changes nothing, so retrying it is
    as safe as retrying a GET.
    """
    response = _read(client, "POST", url, headers, None, body, attempts, backoff, sleep, retry_also)
    return response.content


def _read(
    client: httpx.Client,
    method: str,
    url: str,
    headers: Mapping[str, str] | None,
    params: Mapping[str, str] | None,
    body: Mapping[str, Any] | None,
    attempts: int,
    backoff: float,
    sleep: Callable[[float], None] | None,
    retry_also: Callable[[httpx.Response], bool] | None = None,
) -> httpx.Response:
    for attempt in range(1, attempts + 1):
        try:
            response = client.request(method, url, headers=headers, params=params, json=body)
        except httpx.TransportError:
            if attempt == attempts:
                raise
        else:
            retryable = response.status_code in RETRY_STATUSES or (
                retry_also is not None and retry_also(response)
            )
            if not retryable or attempt == attempts:
                if response.is_error:
                    raise HttpError(response.status_code, url, response.text)
                return response
        (sleep or time.sleep)(backoff * 2 ** (attempt - 1))
    raise AssertionError("unreachable")

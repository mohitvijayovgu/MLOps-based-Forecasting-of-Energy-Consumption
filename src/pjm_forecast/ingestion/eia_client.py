"""Small HTTP client for the EIA API v2 route electricity/rto/region-data.

Features
- pagination: the API returns at most 5,000 rows per request
- retries with exponential backoff + jitter on rate limits (429), server
  errors (5xx), network errors and JSON-level error bodies
- honours the Retry-After header when the API sends one
- the API key is never written to logs or exception messages
"""
from __future__ import annotations

import logging
import random
import time
from typing import Callable, Iterator

import requests

from .config import Settings

log = logging.getLogger(__name__)

RETRY_STATUS = {429, 500, 502, 503, 504}   # worth retrying
FATAL_STATUS = {400, 401, 403, 404}         # bad request or bad key: retrying won't help


class EIAError(RuntimeError):
    """Raised when the API keeps failing or answers with a fatal error."""


def mask_key(text: str, key: str) -> str:
    """Replace the API key in any string (URLs, error messages) with ***."""
    return text.replace(key, "***") if key else text


class EIAClient:
    """Fetch hourly EIA-930 rows for one respondent and a set of series types."""

    def __init__(
        self,
        settings: Settings,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,  # injectable so tests run instantly
    ) -> None:
        self.s = settings
        self.session = session or requests.Session()
        self.sleep = sleep
        self.request_count = 0  # how many HTTP calls this client made (for logs/reports)

    # ------------------------------------------------------------------ #
    # Low level: one GET with retries
    # ------------------------------------------------------------------ #
    def _params(self, start: str, end: str, offset: int) -> list[tuple[str, str]]:
        """Query parameters in the bracket syntax the EIA API expects."""
        params = [
            ("api_key", self.s.api_key),
            ("frequency", "hourly"),            # UTC hours (not 'local-hourly')
            ("data[0]", "value"),
            ("facets[respondent][]", self.s.respondent),
            ("start", start),                   # inclusive, format YYYY-MM-DDTHH
            ("end", end),                       # inclusive
            ("sort[0][column]", "period"),
            ("sort[0][direction]", "asc"),
            ("sort[1][column]", "type"),        # stable order -> stable pagination
            ("sort[1][direction]", "asc"),
            ("offset", str(offset)),
            ("length", str(self.s.page_size)),
        ]
        params += [("facets[type][]", t) for t in self.s.types]
        return params

    def _wait_time(self, attempt: int, response: requests.Response | None) -> float:
        """Exponential backoff with jitter; Retry-After wins if the server sent it."""
        if response is not None:
            retry_after = response.headers.get("Retry-After")
            if retry_after and retry_after.isdigit():
                return min(float(retry_after), self.s.backoff_cap_s)
        wait = self.s.backoff_base_s * (2 ** attempt)
        return min(wait, self.s.backoff_cap_s) * random.uniform(0.8, 1.2)

    def get_page(self, start: str, end: str, offset: int = 0) -> dict:
        """Return the `response` object of one API page, retrying transient errors."""
        last_error = "unknown error"
        for attempt in range(self.s.max_retries):
            response = None
            try:
                self.request_count += 1
                response = self.session.get(
                    self.s.base_url, params=self._params(start, end, offset), timeout=self.s.timeout_s
                )
                if response.status_code in FATAL_STATUS:
                    raise EIAError(
                        f"EIA API answered HTTP {response.status_code}: "
                        f"{mask_key(response.text[:300], self.s.api_key)}"
                    )
                if response.status_code in RETRY_STATUS:
                    last_error = f"HTTP {response.status_code}"
                else:
                    response.raise_for_status()
                    body = response.json()
                    # The API sometimes returns HTTP 200 with an error object
                    if "error" in body:
                        last_error = f"API error: {mask_key(str(body['error'])[:300], self.s.api_key)}"
                    else:
                        return body["response"]
            except EIAError:
                raise
            except (requests.RequestException, ValueError, KeyError) as exc:
                last_error = mask_key(f"{type(exc).__name__}: {exc}", self.s.api_key)

            wait = self._wait_time(attempt, response)
            log.warning(
                "EIA request failed (%s), attempt %d/%d, retrying in %.0fs",
                last_error, attempt + 1, self.s.max_retries, wait,
            )
            self.sleep(wait)
        raise EIAError(f"EIA API still failing after {self.s.max_retries} attempts: {last_error}")

    # ------------------------------------------------------------------ #
    # High level: all rows for a time window, following pagination
    # ------------------------------------------------------------------ #
    def iter_rows(self, start: str, end: str) -> Iterator[dict]:
        """Yield every row between start and end (both inclusive, UTC hours)."""
        offset = 0
        while True:
            page = self.get_page(start, end, offset)
            rows = page.get("data", [])
            total = int(page.get("total", 0) or 0)
            yield from rows
            offset += len(rows)
            log.debug("fetched %d/%d rows for %s..%s", offset, total, start, end)
            if not rows or offset >= total:
                break
            self.sleep(self.s.pause_between_requests_s)

    def fetch(self, start: str, end: str) -> list[dict]:
        """Convenience wrapper returning a list."""
        return list(self.iter_rows(start, end))

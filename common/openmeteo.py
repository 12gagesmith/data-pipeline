"""Open-Meteo client: fetch hourly weather and turn it into hourly_raw rows.

The archive API (used for the seed) and the forecast API (used for the hourly
trickle) return the same JSON shape, so one converter serves both.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from common.settings import HOURLY_VARIABLES, City

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
# The same recent hourly data, served from a different machine on a different
# hosting provider. Used when api.open-meteo.com can't be reached: on about
# half of the first GitHub runs, new connections to it stalled for minutes.
FORECAST_FALLBACK_URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"
_forecast_urls = [FORECAST_URL, FORECAST_FALLBACK_URL]  # first one is tried first
# (connect, read) timeouts in seconds. A healthy connection opens in well
# under a second, so 10 s means the network path is stuck and it's better to
# retry on a fresh connection. Reads get longer: a year of archive data takes
# a few seconds to generate.
TIMEOUT = (10, 30)
MAX_RETRY_AFTER_SECONDS = 60


class _Retry(Retry):
    """urllib3's Retry, except a Retry-After header can't make it sleep over 60 s.

    Plain Retry caps its own backoff but sleeps for whatever Retry-After asks,
    with no upper limit. The hourly job only has a few minutes, so a longer
    wait is better left to the next run (or the seed's own 429 handling).
    """

    def get_retry_after(self, response):
        seconds = super().get_retry_after(response)
        return None if seconds is None else min(seconds, MAX_RETRY_AFTER_SECONDS)


def _make_session() -> requests.Session:
    # Retry connection failures, rate limits (429), and server errors up to 4
    # times with exponential backoff (about 4s, 8s, 16s between later tries).
    retry = _Retry(
        total=4,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = "cs452-weather-pipeline"
    return session


_session = _make_session()


class OpenMeteoError(RuntimeError):
    """An error response from Open-Meteo, with its HTTP status and reason."""

    def __init__(self, status: int, reason: str):
        super().__init__(f"Open-Meteo {status}: {reason}")
        self.status = status
        self.reason = reason


def describe_error(exc: Exception) -> str:
    """One line saying why a request failed, without the long request URL.

    requests hides the real cause (a connect timeout, a dropped connection)
    inside urllib3's MaxRetryError, whose message is mostly the URL. That's
    what made the first hourly run's log say nothing useful.
    """
    if isinstance(exc, requests.RequestException) and exc.args:
        inner = exc.args[0]
        inner = getattr(inner, "reason", None) or inner  # MaxRetryError -> the real cause
        if isinstance(inner, BaseException) and inner.args:
            return f"{type(inner).__name__}: {inner.args[-1]}"
    return f"{type(exc).__name__}: {exc}"


def request_cost(days: int, n_variables: int = len(HOURLY_VARIABLES)) -> float:
    """How many API calls Open-Meteo counts a request as (fractional).

    Each 14 days of data for one location, and each 10 variables, count as one
    call: 1 year with 10 variables is about 26 calls. Minimum 1 per request.
    """
    return max(1.0, days / 14) * max(1.0, n_variables / 10)


def _get_json(url: str, params: dict) -> dict:
    resp = _session.get(url, params=params, timeout=TIMEOUT)
    if not resp.ok:
        # Open-Meteo puts the useful explanation in {"error": true, "reason": "..."}
        try:
            reason = resp.json().get("reason", resp.text)
        except ValueError:
            reason = resp.text
        raise OpenMeteoError(resp.status_code, str(reason)[:300])
    return resp.json()


def fetch_archive(city: City, start: date, end: date) -> dict:
    """Hourly history for one city, start..end inclusive (UTC dates).

    Open-Meteo counts each 2 weeks of history per city as one API call, so a
    week is 1 call and a full year is about 26.
    """
    return _get_json(
        ARCHIVE_URL,
        {
            "latitude": city.latitude,
            "longitude": city.longitude,
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "hourly": ",".join(HOURLY_VARIABLES),
            "timezone": "GMT",
        },
    )


def fetch_forecast(city: City, start: datetime, end: datetime) -> dict:
    """Recent hourly data for one city, from hour `start` to hour `end` inclusive.

    The forecast API serves about the last 92 days (start_hour earlier than
    that is rejected with a 400) plus the days ahead. Because `end` is the
    current hour, no future hours come back. A window under 2 weeks counts as
    1 API call.

    If the host can't be reached (a network error after all retries), the same
    request goes to the fallback host. Whichever host works is tried first for
    the rest of the run. An error response from Open-Meteo itself (a bad
    request or a rate limit) is raised as-is, since the other host would
    answer the same way.
    """
    fmt = "%Y-%m-%dT%H:%M"
    params = {
        "latitude": city.latitude,
        "longitude": city.longitude,
        "start_hour": start.astimezone(timezone.utc).strftime(fmt),
        "end_hour": end.astimezone(timezone.utc).strftime(fmt),
        "hourly": ",".join(HOURLY_VARIABLES),
        "timezone": "GMT",
    }
    network_error: requests.RequestException | None = None
    for url in list(_forecast_urls):
        try:
            payload = _get_json(url, params)
        except requests.RequestException as exc:
            network_error = exc
            continue
        if url != _forecast_urls[0]:
            _forecast_urls.remove(url)
            _forecast_urls.insert(0, url)
        return payload
    raise network_error


def forecast_host() -> str:
    """The host fetch_forecast tries first (after a success, the one that answered)."""
    return urlparse(_forecast_urls[0]).hostname


def _bq_timestamp(dt: datetime) -> str:
    """Format a datetime the way BigQuery's JSON loader expects (UTC offset)."""
    return dt.astimezone(timezone.utc).isoformat(sep=" ")


def to_rows(
    city_id: str, payload: dict, *, source: str, run_id: str, ingested_at: datetime
) -> list[dict]:
    """Convert an Open-Meteo response into rows matching hourly_raw.

    Open-Meteo returns parallel arrays (hourly.time, hourly.temperature_2m, ...).
    This zips them into one dict per hour. Hours where every variable is null
    (data not published yet, e.g. inside the archive's ~5-day lag) are skipped
    rather than stored as empty rows.
    """
    hourly = payload["hourly"]
    ingested = _bq_timestamp(ingested_at)
    rows = []
    for i, stamp in enumerate(hourly["time"]):
        values = {var: hourly[var][i] for var in HOURLY_VARIABLES}
        if all(v is None for v in values.values()):
            continue
        if values["weather_code"] is not None:
            values["weather_code"] = int(values["weather_code"])
        # With timezone=GMT the API returns naive UTC times like "2026-11-01T13:00".
        ts = datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc)
        rows.append(
            {
                "city_id": city_id,
                "ts": _bq_timestamp(ts),
                **values,
                "source": source,
                "ingested_at": ingested,
                "run_id": run_id,
            }
        )
    return rows

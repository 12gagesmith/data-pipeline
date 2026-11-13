"""Open-Meteo client: fetch hourly weather and turn it into hourly_raw rows.

The archive API (used for the seed) and the forecast API (used for the hourly
trickle) return the same JSON shape, so one converter serves both.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from common.settings import HOURLY_VARIABLES, City

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
TIMEOUT_SECONDS = 30


def _make_session() -> requests.Session:
    # Retry rate limits (429) and server errors with exponential backoff
    # (about 2s, 4s, 8s, 16s), honoring Retry-After when the API sends it.
    retry = Retry(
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


def request_cost(days: int, n_variables: int = len(HOURLY_VARIABLES)) -> float:
    """How many API calls Open-Meteo counts a request as (fractional).

    Each 14 days of data for one location, and each 10 variables, count as one
    call: 1 year with 10 variables is about 26 calls. Minimum 1 per request.
    """
    return max(1.0, days / 14) * max(1.0, n_variables / 10)


def _get_json(url: str, params: dict) -> dict:
    resp = _session.get(url, params=params, timeout=TIMEOUT_SECONDS)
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
    """
    fmt = "%Y-%m-%dT%H:%M"
    return _get_json(
        FORECAST_URL,
        {
            "latitude": city.latitude,
            "longitude": city.longitude,
            "start_hour": start.astimezone(timezone.utc).strftime(fmt),
            "end_hour": end.astimezone(timezone.utc).strftime(fmt),
            "hourly": ",".join(HOURLY_VARIABLES),
            "timezone": "GMT",
        },
    )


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

"""Shared settings for the seed scripts, the hourly ingest job, and setup checks.

Per-environment values (project ID, dataset) come from environment variables.
Locally they're read from a .env file; in GitHub Actions the workflow sets them.
Nothing in this module is a secret.
"""

from __future__ import annotations

import csv
import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
CITIES_CSV = REPO_ROOT / "config" / "cities.csv"

# Load .env for local development. python-dotenv is only installed locally, so
# in CI (no .env, no dotenv) this quietly does nothing. override=False means a
# real environment variable always wins over a value in .env.
try:
    from dotenv import load_dotenv

    load_dotenv(REPO_ROOT / ".env", override=False)
except ImportError:
    pass

GCP_PROJECT = os.environ.get("GCP_PROJECT", "").strip()
BQ_DATASET = os.environ.get("BQ_DATASET", "weather").strip()
BQ_LOCATION = os.environ.get("BQ_LOCATION", "US").strip()

# The hourly variables requested from both the archive (seed) and forecast
# (trickle) APIs, so both paths produce the same columns. Keep this at 10 or
# fewer: Open-Meteo counts a request with more than 10 variables as multiple
# API calls against the free daily limit.
HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "dew_point_2m",
    "apparent_temperature",
    "precipitation",
    "pressure_msl",
    "cloud_cover",
    "wind_speed_10m",
    "wind_direction_10m",
    "weather_code",
]


@dataclass(frozen=True)
class City:
    city_id: str
    name: str
    latitude: float
    longitude: float
    timezone: str


def load_cities(path: Path = CITIES_CSV) -> list[City]:
    """Read the city list that both the seed and the trickle use."""
    with path.open(newline="", encoding="utf-8") as f:
        return [
            City(
                city_id=row["city_id"],
                name=row["name"],
                latitude=float(row["latitude"]),
                longitude=float(row["longitude"]),
                timezone=row["timezone"],
            )
            for row in csv.DictReader(f)
        ]

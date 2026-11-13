"""Phase 2, step 1: download the historical seed from the Open-Meteo archive, once.

    python -m seed.download_archive            # download whatever is missing
    python -m seed.download_archive --dry-run  # show the plan, call nothing

Saves one gzipped JSON file per city per year, exactly as the API returned it:

    data/raw/archive/{city_id}/{year}.json.gz

Seeding etiquette (from the assignment): download once, keep the raw files on
disk, and build everything else from that saved copy. Safe to stop (Ctrl-C)
and re-run at any time: files that already exist are skipped, and each file is
written to a temp name first so a half-written file never counts as done.

Rate limits on Open-Meteo's free tier are 600 calls/min, 5,000/hour, and
10,000/day, where one city-year counts as about 26 calls. The script keeps its
own running tally under slightly lower budgets and saves it to
data/raw/archive/_calls.log, so a restart remembers recent usage. If the API
still reports a limit, the script waits (minute or hour limit) or stops cleanly
(daily limit) so you can re-run it later.
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
import time
from collections import deque
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

from common import openmeteo, settings
from common.settings import City

RAW_DIR = settings.REPO_ROOT / "data" / "raw" / "archive"
MANIFEST = RAW_DIR / "manifest.json"
CALL_LOG = RAW_DIR / "_calls.log"

SEED_START = date(2000, 1, 1)
ARCHIVE_LAG_DAYS = 7  # the ERA5 archive trails real time by ~5 days; leave margin

# (window in seconds, max weighted calls): a little under Open-Meteo's limits.
BUDGETS = [(60, 550), (3600, 4500), (86400, 9500)]


class CallBudget:
    """Sliding-window tally of weighted API calls, persisted across restarts."""

    def __init__(self, log_path: Path):
        self.log_path = log_path
        self.calls: deque[tuple[float, float]] = deque()
        cutoff = time.time() - 86400
        if log_path.exists():
            for line in log_path.read_text().splitlines():
                stamp, cost = line.split()
                if float(stamp) >= cutoff:
                    self.calls.append((float(stamp), float(cost)))

    def _used(self, window: int, now: float) -> float:
        return sum(cost for stamp, cost in self.calls if stamp >= now - window)

    def used_last_hour(self) -> float:
        return self._used(3600, time.time())

    def wait_for(self, cost: float) -> None:
        """Sleep until `cost` more calls fit inside every budget window."""
        while True:
            now = time.time()
            delays = []
            for window, limit in BUDGETS:
                running = self._used(window, now)
                if running + cost <= limit:
                    continue
                # Find when enough of this window's oldest calls age out.
                for stamp, c in self.calls:
                    if stamp < now - window:
                        continue
                    running -= c
                    if running + cost <= limit:
                        delays.append(stamp + window - now + 1)
                        break
            if not delays:
                return
            delay = max(delays)
            resume = datetime.now() + timedelta(seconds=delay)
            print(
                f"    pacing: waiting {delay / 60:.1f} min (until {resume:%H:%M}) "
                "to stay under Open-Meteo's rate limits",
                flush=True,
            )
            time.sleep(delay)

    def record(self, cost: float) -> None:
        now = time.time()
        self.calls.append((now, cost))
        while self.calls and self.calls[0][0] < now - 86400:
            self.calls.popleft()
        with self.log_path.open("a") as f:
            f.write(f"{now:.0f} {cost:.2f}\n")


def load_or_create_manifest() -> tuple[date, date]:
    """Fix the seed's date range on the first run so every later run matches."""
    if MANIFEST.exists():
        manifest = json.loads(MANIFEST.read_text())
        if manifest["variables"] != settings.HOURLY_VARIABLES:
            sys.exit(
                "HOURLY_VARIABLES changed since the download started. Delete "
                "data/raw/archive to start over, or restore the old list."
            )
        return date.fromisoformat(manifest["start"]), date.fromisoformat(manifest["end"])
    end = datetime.now(timezone.utc).date() - timedelta(days=ARCHIVE_LAG_DAYS)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    MANIFEST.write_text(
        json.dumps(
            {
                "start": SEED_START.isoformat(),
                "end": end.isoformat(),
                "variables": settings.HOURLY_VARIABLES,
                "created_at": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        )
    )
    return SEED_START, end


def year_path(city: City, year: int) -> Path:
    return RAW_DIR / city.city_id / f"{year}.json.gz"


def year_range(year: int, start: date, end: date) -> tuple[date, date]:
    return max(start, date(year, 1, 1)), min(end, date(year, 12, 31))


def fetch_with_patience(city: City, first: date, last: date) -> dict:
    """Fetch one city-year, waiting out rate limits and brief network trouble."""
    for attempt in range(1, 9):
        try:
            return openmeteo.fetch_archive(city, first, last)
        except openmeteo.OpenMeteoError as err:
            if err.status != 429:
                raise
            reason = err.reason.lower()
            if "daily" in reason:
                print(f"\nOpen-Meteo daily limit reached: {err.reason}")
                print("Everything downloaded so far is saved. Re-run this script tomorrow to finish.")
                sys.exit(2)
            wait = 15 * 60 if "hour" in reason else 65
            print(f"    rate limited ({err.reason}); waiting {wait // 60} min", flush=True)
            time.sleep(wait)
        except requests.RequestException as err:
            print(f"    network error ({err}); retrying in 60s (attempt {attempt}/8)", flush=True)
            time.sleep(60)
    sys.exit("Giving up after repeated failures. Re-run later; finished files are kept.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Download the Open-Meteo archive seed")
    parser.add_argument("--dry-run", action="store_true", help="print the plan and exit")
    args = parser.parse_args()

    start, end = load_or_create_manifest()
    cities = settings.load_cities()
    todo = [
        (city, year)
        for city in cities
        for year in range(start.year, end.year + 1)
        if not year_path(city, year).exists()
    ]
    costs = {
        (c.city_id, y): openmeteo.request_cost((r[1] - r[0]).days + 1)
        for c, y in todo
        for r in [year_range(y, start, end)]
    }
    total_cost = sum(costs.values())
    total_files = len(cities) * (end.year - start.year + 1)
    print(f"Seed range {start} to {end}, {len(cities)} cities, {len(settings.HOURLY_VARIABLES)} variables")
    print(
        f"{total_files - len(todo)} of {total_files} files already downloaded; "
        f"{len(todo)} to go, about {total_cost:,.0f} weighted API calls "
        f"(roughly {total_cost / BUDGETS[1][1]:.1f} h at the hourly budget)\n",
        flush=True,
    )
    if args.dry_run or not todo:
        return 0

    budget = CallBudget(CALL_LOG)
    for i, (city, year) in enumerate(todo, start=1):
        first, last = year_range(year, start, end)
        cost = costs[(city.city_id, year)]
        budget.wait_for(cost)
        payload = fetch_with_patience(city, first, last)
        budget.record(cost)

        out = year_path(city, year)
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(".tmp")
        with gzip.open(tmp, "wt", encoding="utf-8") as f:
            json.dump(payload, f)
        tmp.replace(out)  # atomic: the file only "exists" once it's complete

        hours = len(payload["hourly"]["time"])
        print(
            f"[{i:3}/{len(todo)}] {city.city_id:15} {year}: {hours:5} hours  "
            f"(cost {cost:4.1f}, {budget.used_last_hour():,.0f} used this hour)",
            flush=True,
        )

    print(f"\nDone. {len(todo)} files saved under {RAW_DIR.relative_to(settings.REPO_ROOT)}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())

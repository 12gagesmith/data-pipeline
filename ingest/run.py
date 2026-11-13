"""Phase 3: the hourly ingest job. GitHub Actions runs it at 23 minutes past every hour.

    python -m ingest.run                   # the real job
    python -m ingest.run --dry-run         # work out the windows and fetch, write nothing
    python -m ingest.run --prefix _test_   # write to throwaway _test_ tables instead

What one run does:

1. Watermark: ask BigQuery for the newest hour already stored for each city.
2. Window: fetch from 3 hours before that watermark up to the current UTC
   hour. The overlap is deliberate. The most recent hours get re-fetched as
   the weather model settles, and the dedup view keeps the newest copy. The
   window never reaches back more than 92 days (the forecast API's limit).
3. Fetch: one forecast API request per city (1 weighted call each).
4. Load: every city's rows go into hourly_raw in one load job. The table is
   append-only, and v_hourly hides the overlapping copies.
5. Log: one row in ingest_log saying how the run went.
6. Keep-alive: sandbox tables expire 60 days after they're created, but the
   date can be moved out again (up to 60 days ahead). About once a day the
   job pushes every table and view out to 59 days from now, so the data
   lives as long as the pipeline keeps running.

Why a watermark instead of "fetch the last hour": whatever a run misses (the
API down at 3 a.m., GitHub delaying or dropping a scheduled run) gets filled
in by the next successful run, because each run starts from what's actually
stored. The very first run fills the gap between the seed's end and now.

Failure rules:
- Network trouble: on about half of the first GitHub runs, new connections to
  api.open-meteo.com stalled for minutes (other runs, and every test from a
  laptop, were instant). So a city that can't reach it is fetched from
  historical-forecast-api.open-meteo.com instead: the same data from a
  different machine on a different hosting provider. A city that still fails
  gets one more try at the end of the run.
- Some cities still fail: the rest are still loaded, the status is 'partial', and
  the run exits 0. The failed cities' watermarks don't move, so the next run
  fetches their missing hours.
- Every city fails, or BigQuery rejects the load: the status is 'error' and the
  run exits 1, so GitHub marks it failed and emails you.
- Slow network: after 4 minutes the run stops starting new fetches and marks
  the remaining cities as skipped, so it always loads and logs what it has
  well before GitHub's timeout kills it. The skipped cities catch up next run.
  (The first real run hit exactly this: connections to Open-Meteo stalled for
  a few minutes and one city timed out.)
"""

from __future__ import annotations

import argparse
import os
import socket
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

from google.cloud import bigquery

from common import bq, openmeteo, settings
from common.settings import City

UTC = timezone.utc
OVERLAP = timedelta(hours=3)
MAX_LOOKBACK = timedelta(days=92)  # the forecast API rejects older start hours
EXPIRY_TARGET = timedelta(days=59)  # the sandbox allows at most 60 days ahead
EXPIRY_REFRESH_BELOW = timedelta(days=58)  # so each table is refreshed about once a day
# No new fetches after this. One fetch already in flight can take about 4 more
# minutes in the worst case (5 tries x 40 s timeouts plus backoff), which
# still ends well inside the workflow's 15-minute timeout.
FETCH_BUDGET_SECONDS = 4 * 60


@dataclass
class CityResult:
    city: City
    start: datetime
    end: datetime
    rows: list[dict]
    error: str | None = None
    host: str | None = None  # which Open-Meteo host answered


def make_run_id() -> str:
    if run := os.environ.get("GITHUB_RUN_ID"):
        return f"gha-{run}-{os.environ.get('GITHUB_RUN_ATTEMPT', '1')}"
    return f"local-{uuid.uuid4().hex[:8]}"


def triggered_by() -> str:
    """'scheduled' (GitHub's cron), 'manual' (Run workflow or gh workflow run), or 'local'."""
    event = os.environ.get("GITHUB_EVENT_NAME")
    if not event:
        return "local"
    return {"schedule": "scheduled", "workflow_dispatch": "manual"}.get(event, event)


def via(r: CityResult) -> str:
    """' via <host>' when a city was served by the fallback host, else ''."""
    primary = urlparse(openmeteo.FORECAST_URL).hostname
    return f"  via {r.host}" if r.host and r.host != primary else ""


def resolved_ips(url: str) -> str:
    """The addresses a hostname resolves to right now, for the run log."""
    host = urlparse(url).hostname
    try:
        ips = sorted({info[4][0] for info in socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)})
    except OSError as exc:
        return f"{host}: DNS lookup failed ({exc})"
    return f"{host} -> {', '.join(ips)}"


def annotate(level: str, message: str) -> None:
    """Print a warning/error. In GitHub Actions it also shows on the run page."""
    if os.environ.get("GITHUB_ACTIONS"):
        print(f"::{level}::{message}")
    else:
        print(f"{level.upper()}: {message}")


def get_watermarks(client: bigquery.Client, raw: str) -> tuple[dict[str, datetime], int]:
    """Newest stored hour per city, and how many bytes the query was billed for."""
    job = client.query(f"SELECT city_id, MAX(ts) AS newest FROM `{raw}` GROUP BY city_id")
    marks = {r.city_id: r.newest for r in job.result()}
    return marks, job.total_bytes_billed or 0


def window_for(newest: datetime | None, now: datetime) -> tuple[datetime, datetime]:
    earliest = now - MAX_LOOKBACK
    if newest is None:  # no rows yet, e.g. a city just added to cities.csv
        return earliest, now
    return max(newest - OVERLAP, earliest), now


def fetch_city(city: City, start: datetime, end: datetime, run_id: str, ingested_at: datetime) -> CityResult:
    try:
        payload = openmeteo.fetch_forecast(city, start, end)
        rows = openmeteo.to_rows(
            city.city_id, payload, source="forecast", run_id=run_id, ingested_at=ingested_at
        )
        return CityResult(city, start, end, rows, host=openmeteo.forecast_host())
    except Exception as exc:  # one bad city must not stop the others
        return CityResult(city, start, end, [], openmeteo.describe_error(exc)[:300])


def keep_alive(client: bigquery.Client, prefix: str, now: datetime) -> list[str]:
    """Push sandbox expiry dates back out to 59 days. Returns what was refreshed."""
    refreshed = []
    for item in client.list_tables(f"{settings.GCP_PROJECT}.{settings.BQ_DATASET}"):
        ours = item.table_id.startswith(prefix) if prefix else not item.table_id.startswith("_")
        # Tables with no expiry (a project with billing) are left alone.
        if not ours or item.expires is None or item.expires > now + EXPIRY_REFRESH_BELOW:
            continue
        table = bigquery.Table(item.reference)
        table.expires = now + EXPIRY_TARGET
        client.update_table(table, ["expires"])
        refreshed.append(item.table_id)
    return refreshed


def write_step_summary(run_id: str, status: str, results: list[CityResult], rows_loaded: int,
                       billed: int, now: datetime) -> None:
    """A small report on the GitHub Actions run page (skipped when run locally)."""
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    ok = sum(r.error is None for r in results)
    lines = [
        f"### Ingest `{run_id}` ({triggered_by()}): {status}",
        f"Loaded **{rows_loaded:,}** rows for **{ok}/{len(results)}** cities, up to "
        f"{now:%Y-%m-%d %H:%M} UTC. The watermark query was billed {billed / 1e6:.1f} MB.",
        "",
        "| City | Window (UTC) | Rows | Result |",
        "|---|---|---:|---|",
        *[
            f"| {r.city.city_id} | {r.start:%Y-%m-%d %H:%M} to {r.end:%Y-%m-%d %H:%M} "
            f"| {len(r.rows)} | {'ok' + via(r) if r.error is None else r.error} |"
            for r in results
        ],
    ]
    with open(path, "a", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description="Hourly Open-Meteo to BigQuery ingest")
    parser.add_argument("--dry-run", action="store_true", help="fetch, but write nothing")
    parser.add_argument("--prefix", default="", help="table name prefix, e.g. _test_ (default: real tables)")
    args = parser.parse_args()

    started_at = datetime.now(UTC)
    now = started_at.replace(minute=0, second=0, microsecond=0)  # the current UTC hour
    run_id = make_run_id()
    client = bq.get_client()
    raw = bq.table_id("hourly_raw", args.prefix)

    print(f"Ingest {run_id} ({triggered_by()}): up to {now:%Y-%m-%d %H:%M} UTC into {raw}")
    if args.dry_run:
        print("Dry run: nothing will be written")

    # 1-3. Watermark, window, fetch.
    marks, billed = get_watermarks(client, raw)
    print(f"Watermark query billed {billed / 1e6:.1f} MB")
    print(f"DNS: {resolved_ips(openmeteo.FORECAST_URL)}\n")
    cities = settings.load_cities()
    by_city: dict[str, CityResult] = {}
    deadline = time.monotonic() + FETCH_BUDGET_SECONDS
    # Pass 2 gives each failed city one more try. A fresh GitHub runner's first
    # connections to Open-Meteo sometimes stall for a couple of minutes and
    # then recover, so by the end of pass 1 the retry usually goes through.
    for pass_number in (1, 2):
        todo = [c for c in cities if c.city_id not in by_city or by_city[c.city_id].error]
        if pass_number == 2 and todo:
            print(f"\nRetrying {len(todo)} failed {'city' if len(todo) == 1 else 'cities'}")
        for city in todo:
            start, end = window_for(marks.get(city.city_id), now)
            if time.monotonic() > deadline:
                r = CityResult(city, start, end, [], "skipped: out of time this run")
            else:
                r = fetch_city(city, start, end, run_id, started_at)
            by_city[city.city_id] = r
            outcome = f"{len(r.rows):5} rows{via(r)}" if r.error is None else f"FAILED: {r.error}"
            print(f"  {city.city_id:15} {start:%Y-%m-%d %H:%M} to {end:%Y-%m-%d %H:%M}  {outcome}", flush=True)
    results = [by_city[c.city_id] for c in cities]

    ok = [r for r in results if r.error is None]
    errors = [f"{r.city.city_id}: {r.error}" for r in results if r.error]
    rows = [row for r in ok for row in r.rows]
    if args.dry_run:
        print(f"\nWould load {len(rows):,} rows ({len(ok)} cities ok, {len(errors)} failed)")
        return 0

    # 4. Load everything in one job.
    rows_loaded = 0
    if rows:
        try:
            rows_loaded = bq.load_rows(client, raw, rows)
        except Exception as exc:
            errors.append(f"load job failed: {type(exc).__name__}: {exc}"[:500])
            ok = []
    status = "error" if not ok else "partial" if errors else "ok"

    # 5. Log the run.
    bq.load_rows(
        client,
        bq.table_id("ingest_log", args.prefix),
        [
            {
                "run_id": run_id,
                "started_at": started_at.isoformat(sep=" "),
                "finished_at": datetime.now(UTC).isoformat(sep=" "),
                "status": status,
                "window_start": min(r.start for r in results).isoformat(sep=" "),
                "window_end": now.isoformat(sep=" "),
                "cities_ok": len(ok),
                "cities_failed": len(results) - len(ok),
                "rows_loaded": rows_loaded,
                "error_message": "; ".join(errors)[:1000] or None,
                "triggered_by": triggered_by(),
            }
        ],
    )
    print(f"\nStatus {status}: loaded {rows_loaded:,} rows, {len(ok)}/{len(results)} cities ok")
    if status != "ok":
        annotate("error" if status == "error" else "warning", f"{status} run: {'; '.join(errors)}")

    # 6. Keep the sandbox tables from expiring. A failure here isn't urgent
    # (the deadline is weeks away), so it warns instead of failing the run.
    try:
        refreshed = keep_alive(client, args.prefix, started_at)
        if refreshed:
            print(f"Keep-alive: expiry moved to {started_at + EXPIRY_TARGET:%Y-%m-%d} for {', '.join(refreshed)}")
    except Exception as exc:
        annotate("warning", f"couldn't extend table expiry: {type(exc).__name__}: {exc}")

    write_step_summary(run_id, status, results, rows_loaded, billed, now)
    return 1 if status == "error" else 0


if __name__ == "__main__":
    sys.exit(main())

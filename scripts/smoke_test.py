"""Phase 1 smoke test: prove the whole write path works, end to end.

1. Builds throwaway copies of every table and view (prefixed `_smoke_`) from
   the real sql/*.sql files, so the real DDL is what gets tested.
2. Fetches one city x one week from the Open-Meteo archive (1 API call).
3. Loads those rows twice with load jobs, like two overlapping hourly runs.
4. Checks the dedup view returns each (city, hour) once, keeping the newest load.
5. Writes one ingest_log row.
6. Deletes the `_smoke_` tables and views (unless --keep).

It runs the same way locally (as you) and in GitHub Actions (as the service
account). A pass in CI proves keyless sign-in, permissions, and sandbox load
jobs all work together.

    python -m scripts.smoke_test [--keep]
"""

from __future__ import annotations

import argparse
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone

import google.auth

from common import bq, openmeteo, settings

PREFIX = "_smoke_"


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def identity() -> str:
    creds, _ = google.auth.default()
    return getattr(creds, "service_account_email", None) or "your user account"


def main() -> int:
    parser = argparse.ArgumentParser(description="Phase 1 smoke test")
    parser.add_argument("--keep", action="store_true", help="leave the _smoke_ tables for inspection")
    args = parser.parse_args()

    client = bq.get_client()
    run_id = f"smoke-{os.environ.get('GITHUB_RUN_ID') or uuid.uuid4().hex[:8]}"
    started_at = now_utc()
    failures: list[str] = []

    def check(ok: bool, label: str) -> None:
        print(f"    [{'PASS' if ok else 'FAIL'}] {label}")
        if not ok:
            failures.append(label)

    print(f"Smoke test {run_id} in {settings.GCP_PROJECT}.{settings.BQ_DATASET} as {identity()}\n")
    try:
        print("1. Creating throwaway tables and views from sql/*.sql")
        for path in sorted(bq.SQL_DIR.glob("*.sql")):
            bq.run_sql_file(client, path, prefix=PREFIX)

        city = settings.load_cities()[0]
        end = now_utc().date() - timedelta(days=8)  # safely past the archive's ~5-day lag
        start = end - timedelta(days=6)  # 7 days inclusive = 168 hours = 1 API call
        print(f"\n2. Fetching {city.name}, {start} to {end}, from the archive API")
        payload = openmeteo.fetch_archive(city, start, end)
        first_load = openmeteo.to_rows(
            city.city_id, payload, source="archive", run_id=run_id, ingested_at=now_utc()
        )
        expected = len(first_load)
        check(expected == 7 * 24, f"got {expected} hourly rows (expected 168)")

        raw = bq.table_id("hourly_raw", PREFIX)
        view = bq.table_id("v_hourly", PREFIX)
        print("\n3. Loading the same hours twice (like two overlapping runs)")
        written_1 = bq.load_rows(client, raw, first_load)
        second_load = openmeteo.to_rows(
            city.city_id, payload, source="archive", run_id=run_id, ingested_at=now_utc()
        )
        written_2 = bq.load_rows(client, raw, second_load)
        check(written_1 == written_2 == expected, f"load jobs wrote {written_1} + {written_2} rows")

        print("\n4. Checking the dedup view")
        result = next(iter(client.query(f"""
            SELECT
              (SELECT COUNT(*) FROM `{raw}`) AS raw_rows,
              (SELECT COUNT(*) FROM `{view}`) AS view_rows,
              (SELECT COUNT(DISTINCT CONCAT(city_id, '|', CAST(ts AS STRING))) FROM `{view}`) AS distinct_keys,
              (SELECT COUNTIF(ingested_at = (SELECT MAX(ingested_at) FROM `{raw}`)) FROM `{view}`)
                AS newest_rows
        """).result()))
        check(result.raw_rows == 2 * expected, f"raw table has {result.raw_rows} rows (2 x {expected})")
        check(result.view_rows == expected, f"view has {result.view_rows} rows (1 per hour)")
        check(result.distinct_keys == expected, f"view has {result.distinct_keys} distinct (city, hour) keys")
        check(result.newest_rows == expected, "view kept the newest load of every hour")

        print("\n5. Writing an ingest_log row")
        log_written = bq.load_rows(
            client,
            bq.table_id("ingest_log", PREFIX),
            [
                {
                    "run_id": run_id,
                    "started_at": started_at.isoformat(sep=" "),
                    "finished_at": now_utc().isoformat(sep=" "),
                    "status": "ok",
                    "window_start": first_load[0]["ts"],
                    "window_end": first_load[-1]["ts"],
                    "cities_ok": 1,
                    "cities_failed": 0,
                    "rows_loaded": written_1 + written_2,
                    "error_message": None,
                }
            ],
        )
        check(log_written == 1, "ingest_log row written")
    except Exception as exc:  # report the failure, still clean up below
        failures.append(f"{type(exc).__name__}: {exc}")
        print(f"\n    [FAIL] {type(exc).__name__}: {str(exc)[:500]}")
    finally:
        if args.keep:
            print(f"\n6. Keeping {PREFIX}* tables (--keep)")
        else:
            print(f"\n6. Cleaning up {PREFIX}* tables and views")
            for table in client.list_tables(f"{settings.GCP_PROJECT}.{settings.BQ_DATASET}"):
                if table.table_id.startswith(PREFIX):
                    client.delete_table(table, not_found_ok=True)
                    print(f"    deleted {table.table_id}")

    if failures:
        print(f"\nSMOKE TEST FAILED ({len(failures)} problem(s))")
        return 1
    print("\nSMOKE TEST PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())

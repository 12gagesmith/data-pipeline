"""Phase 2, step 3: bulk-load the Parquet seed into BigQuery, one load job per city.

    python -m seed.load_seed               # load every built city not loaded yet
    python -m seed.load_seed provo         # just these cities
    python -m seed.load_seed --verify      # only run the checks

Safe to re-run: a city whose seed rows are already in hourly_raw is skipped,
so a crash halfway through never double-loads. (The dedup view would hide
doubles anyway, but they'd still use up sandbox storage.) Load jobs are free
and allowed in the sandbox.
"""

from __future__ import annotations

import argparse
import sys

import pyarrow.parquet as pq
from google.cloud import bigquery

from common import bq, settings
from seed.build_parquet import SEED_DIR

RAW = bq.table_id("hourly_raw")
VIEW = bq.table_id("v_hourly")


def seeded_counts(client: bigquery.Client) -> dict[str, int]:
    rows = client.query(
        f"SELECT city_id, COUNT(*) AS n FROM `{RAW}` WHERE run_id = 'seed' GROUP BY city_id"
    ).result()
    return {r.city_id: r.n for r in rows}


def load_city(client: bigquery.Client, path) -> int:
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )
    with path.open("rb") as f:
        job = client.load_table_from_file(f, RAW, job_config=job_config)
    job.result()  # raises if BigQuery rejected the file
    return job.output_rows or 0


def verify(client: bigquery.Client, city_ids: list[str]) -> bool:
    """Compare BigQuery to the Parquet files: row counts, duplicates, date range."""
    stats = {
        r.city_id: r
        for r in client.query(f"""
            SELECT city_id, COUNT(*) AS n, COUNT(DISTINCT ts) AS distinct_hours,
                   MIN(ts) AS first, MAX(ts) AS last
            FROM `{RAW}` WHERE run_id = 'seed' GROUP BY city_id
        """).result()
    }
    ok = True
    print(f"\n{'city':15} {'parquet':>9} {'bigquery':>9} {'distinct':>9}  range")
    for city_id in city_ids:
        path = SEED_DIR / f"{city_id}.parquet"
        expected = pq.ParquetFile(path).metadata.num_rows if path.exists() else None
        s = stats.get(city_id)
        if s is None:
            print(f"{city_id:15} {expected or '-':>9} {'-':>9} {'-':>9}  not loaded")
            ok = ok and expected is None
            continue
        good = s.n == expected == s.distinct_hours
        ok = ok and good
        print(
            f"{city_id:15} {expected:>9,} {s.n:>9,} {s.distinct_hours:>9,}  "
            f"{s.first:%Y-%m-%d %H:%M} to {s.last:%Y-%m-%d %H:%M}  {'ok' if good else 'MISMATCH'}"
        )
    total = next(iter(client.query(f"SELECT COUNT(*) AS n FROM `{VIEW}`").result())).n
    print(f"\nv_hourly (deduplicated) now has {total:,} rows")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description="Load the Parquet seed into BigQuery")
    parser.add_argument("cities", nargs="*", help="city_ids to load (default: all built)")
    parser.add_argument("--verify", action="store_true", help="only run the checks")
    args = parser.parse_args()

    client = bq.get_client()
    all_ids = [c.city_id for c in settings.load_cities()]
    city_ids = [c for c in all_ids if not args.cities or c in args.cities]

    if not args.verify:
        already = seeded_counts(client)
        for city_id in city_ids:
            path = SEED_DIR / f"{city_id}.parquet"
            if city_id in already:
                print(f"  {city_id:15} already loaded ({already[city_id]:,} rows), skipping")
            elif not path.exists():
                print(f"  {city_id:15} no Parquet file yet, skipping")
            else:
                print(f"  {city_id:15} loaded {load_city(client, path):,} rows", flush=True)

    return 0 if verify(client, city_ids) else 1


if __name__ == "__main__":
    sys.exit(main())

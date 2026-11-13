"""Phase 2, step 2: turn the saved archive JSON into one Parquet file per city.

    python -m seed.build_parquet               # every city with a complete download
    python -m seed.build_parquet provo         # just these cities

Reads only data/raw/archive/ (never the network) and writes
data/seed/{city_id}.parquet with exactly the hourly_raw columns, tagged
source='archive' and run_id='seed'. Before writing, each city is checked for
missing years, duplicate hours, and gaps, so problems surface here instead of
in BigQuery, where the sandbox can't delete rows.

Why Parquet: it's columnar, compressed, and typed (real UTC timestamps,
floats, ints), so BigQuery can bulk-load it in one job without guessing types.
"""

from __future__ import annotations

import gzip
import json
import sys
from datetime import date, datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from common import settings
from common.settings import HOURLY_VARIABLES, City
from seed.download_archive import MANIFEST, year_path

SEED_DIR = settings.REPO_ROOT / "data" / "seed"
UTC = timezone.utc

# Mirrors sql/01_tables.sql. Columns marked NOT NULL there are nullable=False
# here; otherwise BigQuery rejects the append because the modes differ.
SCHEMA = pa.schema(
    [
        pa.field("city_id", pa.string(), nullable=False),
        pa.field("ts", pa.timestamp("us", tz="UTC"), nullable=False),
        *[
            pa.field(var, pa.int64() if var == "weather_code" else pa.float64())
            for var in HOURLY_VARIABLES
        ],
        pa.field("source", pa.string(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("run_id", pa.string(), nullable=False),
    ]
)


def build_city(city: City, start: date, end: date, built_at: datetime) -> dict:
    years = range(start.year, end.year + 1)
    missing = [y for y in years if not year_path(city, y).exists()]
    if missing:
        return {"city": city.city_id, "status": f"skipped: {len(missing)} year file(s) not downloaded yet"}

    times: list[str] = []
    columns: dict[str, list] = {var: [] for var in HOURLY_VARIABLES}
    for year in years:
        with gzip.open(year_path(city, year), "rt", encoding="utf-8") as f:
            hourly = json.load(f)["hourly"]
        times.extend(hourly["time"])
        for var in HOURLY_VARIABLES:
            columns[var].extend(hourly[var])

    # Same rule as the hourly job: skip hours where every variable is null.
    keep = [i for i in range(len(times)) if any(columns[v][i] is not None for v in HOURLY_VARIABLES)]
    stamps = [datetime.fromisoformat(times[i]).replace(tzinfo=UTC) for i in keep]

    duplicates = len(stamps) - len(set(stamps))
    gaps = sum(1 for a, b in zip(stamps, stamps[1:]) if b - a != timedelta(hours=1))
    expected = ((end - start).days + 1) * 24
    if duplicates or gaps or not stamps:
        return {"city": city.city_id, "status": f"FAILED: {duplicates} duplicate hours, {gaps} gaps"}

    n = len(stamps)
    data = {
        "city_id": [city.city_id] * n,
        "ts": stamps,
        **{
            var: [
                (int(columns[var][i]) if columns[var][i] is not None else None)
                if var == "weather_code"
                else columns[var][i]
                for i in keep
            ]
            for var in HOURLY_VARIABLES
        },
        "source": ["archive"] * n,
        "ingested_at": [built_at] * n,
        "run_id": ["seed"] * n,
    }
    table = pa.table(data, schema=SCHEMA)
    SEED_DIR.mkdir(parents=True, exist_ok=True)
    out = SEED_DIR / f"{city.city_id}.parquet"
    pq.write_table(table, out, compression="zstd")
    return {
        "city": city.city_id,
        "status": "ok",
        "rows": n,
        "expected": expected,
        "first": stamps[0],
        "last": stamps[-1],
        "mb": out.stat().st_size / 1e6,
    }


def main() -> int:
    if not MANIFEST.exists():
        sys.exit("No download found. Run `python -m seed.download_archive` first.")
    manifest = json.loads(MANIFEST.read_text())
    start, end = date.fromisoformat(manifest["start"]), date.fromisoformat(manifest["end"])
    wanted = set(sys.argv[1:])
    cities = [c for c in settings.load_cities() if not wanted or c.city_id in wanted]
    built_at = datetime.now(UTC)

    print(f"Building Parquet for {start} to {end} ({((end - start).days + 1) * 24:,} hours per city)\n")
    failed = False
    for city in cities:
        r = build_city(city, start, end, built_at)
        if r["status"] == "ok":
            short = r["expected"] - r["rows"]
            note = "complete" if short == 0 else f"{short} empty hours skipped"
            print(
                f"  {r['city']:15} {r['rows']:>8,} rows  {r['first']:%Y-%m-%d %H:%M} to "
                f"{r['last']:%Y-%m-%d %H:%M}  {r['mb']:.1f} MB  ({note})"
            )
        else:
            failed = failed or r["status"].startswith("FAILED")
            print(f"  {r['city']:15} {r['status']}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

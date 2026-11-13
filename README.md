# Weather Data Pipeline (CS 452)

Open-Meteo → GitHub Actions (hourly) → BigQuery sandbox → Looker Studio.
The full design is in [PLAN.md](PLAN.md).

## Local setup

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r requirements-seed.txt   # requirements.txt + pyarrow for the seed
cp .env.example .env          # then set GCP_PROJECT
gcloud auth application-default login
python -m scripts.check_setup
```

## Layout

| Path | What it is |
|---|---|
| `config/cities.csv` | Cities the seed and the trickle both use |
| `common/settings.py` | Shared settings: project/dataset from env, the 10 hourly variables, city loader |
| `common/bq.py` | BigQuery helpers: SQL file runner, load-job writer (the sandbox allows no streaming or DML) |
| `common/openmeteo.py` | Open-Meteo client with retries, and the JSON → table-row converter |
| `sql/01_tables.sql`, `sql/02_views.sql` | Table DDL and the dedup view `v_hourly` |
| `sql/03_dashboard.sql` | Dashboard layer: `climatology` and `yearly_summary` (built once from the seed) and the `v_*` views Looker Studio reads |
| `docs/dashboard.md` | Step-by-step Looker Studio build, plus what each chart costs |
| `scripts/check_setup.py` | Confirms Python, packages, credentials, BigQuery, and Open-Meteo all work |
| `scripts/setup_bigquery.py` | Creates the dataset, tables, and views, and loads `cities` (safe to re-run) |
| `scripts/smoke_test.py` | End-to-end test in throwaway `_smoke_` tables: fetch, double load, dedup check, cleanup |
| `seed/download_archive.py` | One-time, throttled, resumable download of the archive to `data/raw/archive/` |
| `seed/build_parquet.py` | Saved JSON → one validated Parquet file per city in `data/seed/` |
| `seed/load_seed.py` | One BigQuery load job per city, skips cities already loaded, verifies counts |
| `ingest/run.py` | The hourly job: watermark, fetch, one load job, log the run, keep tables from expiring |
| `infra/setup_gcp.sh` | Service account, IAM, and keyless GitHub → Google sign-in (Workload Identity Federation) |
| `.github/workflows/ingest.yml` | Runs `ingest/run.py` at 23 minutes past every hour (UTC), or on demand |
| `.github/workflows/smoke-test.yml` | Runs the smoke test in GitHub Actions on demand |

## Historical seed (done 2026-11-12)

| | |
|---|---|
| Range | 2000-01-01 00:00 to **2026-11-06 23:00 UTC** (the hourly job takes over after this) |
| Cities | 10, from `config/cities.csv` |
| Rows | 235,368 per city, **2,353,680 total**. No gaps, no duplicate hours |
| Download | 270 requests (one per city-year), about 7,000 weighted Open-Meteo calls, 64 min, no rate-limit errors |
| On disk | 29 MB of raw gzipped JSON in `data/raw/archive/`, 37 MB of Parquet in `data/seed/` (both gitignored) |
| In BigQuery | `hourly_raw` holds 283 MB, about 3% of the sandbox's 10 GB cap |
| Expires | Sandbox tables are deleted 60 days after they're created, but the hourly job moves every table's expiry back out to 59 days ahead once a day. Once the workflow stops, the data expires 59 days later |

To redo it from scratch, run these from the repo root. Each step skips work that's already done:

```bash
python -m seed.download_archive   # about an hour, throttled; resumable
python -m seed.build_parquet      # validates and writes data/seed/*.parquet
python -m seed.load_seed          # one load job per city, then verifies counts
```

## Hourly job (since 2026-11-13)

GitHub Actions is scheduled to run [ingest/run.py](ingest/run.py) at 23 minutes past every hour (UTC). In practice, GitHub starts only some of those runs: on the first day, 2 of about 15, each 10–19 minutes late. That's accepted on purpose. Each run that does start backfills everything since the last one, so the data stays complete but can be several hours behind (up to 9 hours on the first day). Each run:

1. Finds the newest hour stored for each city (the **watermark**).
2. Fetches from 3 hours before that up to the current hour from Open-Meteo's forecast API, one request per city.
3. Appends all the rows to `hourly_raw` in one load job. `v_hourly` hides the overlapping copies.
4. Writes one row to `ingest_log`: `ok`, `partial` (some cities failed), or `error` (the run fails and GitHub emails you). The row also records whether GitHub's schedule started the run or someone did by hand (`triggered_by`).
5. About once a day, moves every table's sandbox expiry back out to 59 days.

A late, skipped, or failed run needs no action: the next run starts from the watermark and fills the gap.

On some GitHub runners, new connections to `api.open-meteo.com` stall for minutes (3 of the first 6 runs). A city that can't reach it is fetched from `historical-forecast-api.open-meteo.com`, which serves the same data from a different machine. A city that still fails gets one more try at the end of the run, and the run stops starting new fetches after 4 minutes so it always logs before GitHub's timeout.

## Dashboard

Looker Studio reads small views in BigQuery ([sql/03_dashboard.sql](sql/03_dashboard.sql)), so the report needs no calculated fields. Build steps are in [docs/dashboard.md](docs/dashboard.md).

- **Pipeline health:** missing hours since 2000 (should be 0), hours behind, a per-city freshness table, and every run with how it was triggered and how many hours it caught up.
- **Weather:** the last 14 days against the 2000–2026 normal for a chosen city, the last 24 hours vs normal for all 10 cities, and annual means from 2000 to 2025.

```bash
python -m ingest.run --dry-run   # show what a run would fetch; writes nothing
gh workflow run ingest.yml       # trigger a real run in GitHub Actions
```

## Write-up

_To be filled in as the build progresses:_ architecture, both load paths, idempotency, gaps and failure handling, secrets, cost.

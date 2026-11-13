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
| `scripts/check_setup.py` | Confirms Python, packages, credentials, BigQuery, and Open-Meteo all work |
| `scripts/setup_bigquery.py` | Creates the dataset, tables, and views, and loads `cities` (safe to re-run) |
| `scripts/smoke_test.py` | End-to-end test in throwaway `_smoke_` tables: fetch, double load, dedup check, cleanup |
| `seed/download_archive.py` | One-time, throttled, resumable download of the archive to `data/raw/archive/` |
| `seed/build_parquet.py` | Saved JSON → one validated Parquet file per city in `data/seed/` |
| `seed/load_seed.py` | One BigQuery load job per city, skips cities already loaded, verifies counts |
| `infra/setup_gcp.sh` | Service account, IAM, and keyless GitHub → Google sign-in (Workload Identity Federation) |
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
| Expires | Sandbox tables are deleted after 60 days. `hourly_raw` expires **2027-01-12** |

To redo it from scratch, run these from the repo root. Each step skips work that's already done:

```bash
python -m seed.download_archive   # about an hour, throttled; resumable
python -m seed.build_parquet      # validates and writes data/seed/*.parquet
python -m seed.load_seed          # one load job per city, then verifies counts
```

## Write-up

_To be filled in as the build progresses:_ architecture, both load paths, idempotency, gaps and failure handling, secrets, cost.

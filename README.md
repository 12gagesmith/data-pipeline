# Weather Data Pipeline (CS 452)

Open-Meteo → GitHub Actions (hourly) → BigQuery sandbox → Looker Studio.
The full design is in [PLAN.md](PLAN.md).

## Local setup

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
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
| `infra/setup_gcp.sh` | Service account, IAM, and keyless GitHub → Google sign-in (Workload Identity Federation) |
| `.github/workflows/smoke-test.yml` | Runs the smoke test in GitHub Actions on demand |

## Write-up

_To be filled in as the build progresses:_ architecture, both load paths, idempotency, gaps and failure handling, secrets, cost.

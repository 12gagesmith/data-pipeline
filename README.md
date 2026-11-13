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
| `scripts/check_setup.py` | Confirms Python, packages, credentials, BigQuery, and Open-Meteo all work |

## Write-up

_To be filled in as the build progresses:_ architecture, both load paths, idempotency, gaps and failure handling, secrets, cost.

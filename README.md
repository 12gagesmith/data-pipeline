# Weather Data Pipeline (CS 452)

Hourly weather for 10 cities, from 2000 to the current hour, kept up to date with no one touching it, for $0.

**Open-Meteo → GitHub Actions → BigQuery sandbox → Looker Studio**

![Architecture: Open-Meteo archive and forecast APIs feed a one-time laptop seed and an hourly GitHub Actions job, which load BigQuery sandbox tables that Looker Studio reads](docs/architecture.png)

| As of 2026-11-14 18:40 UTC | |
|---|---|
| Hours stored | **2,355,550** city-hours: 10 cities × every hour from 2000-01-01 00:00 to the current hour |
| Missing hours | **0** |
| Hourly runs so far | 10 since 2026-11-13 07:22 UTC: 5 started by GitHub's scheduler, 5 by hand while testing |
| Spend | **$0**. No billing account exists, so nothing can be charged |

The original design and the reasoning behind each step are in [PLAN.md](PLAN.md).

---

## Write-up

### The choice at each stage

| Stage | Choice | Why |
|---|---|---|
| 1 · Source | **Open-Meteo** (archive + forecast APIs) | No API key, so there's no secret to manage. The archive (history) and forecast (live) APIs return the same JSON, so one schema and one table serve both. 10 cities × 10 variables; 10 is the most before Open-Meteo counts a request as two calls. |
| 2 · Ingestion | **GitHub Actions scheduled workflow** (the "Wildcard" option) | The plan was Cloud Scheduler + Cloud Run, but both need a billing account, and linking one takes BigQuery out of the free sandbox. GitHub Actions is free (2,000 minutes a month for a private repo), version-controlled, runs while the laptop sleeps, and signs in to Google without a key. The trade-off: GitHub's scheduler is best-effort (see Gaps). |
| 3 · Buffer | **Skipped** | Runs load 40–130 rows (1,404 for the first, which bridged the seed gap) straight into BigQuery in one load job. A queue would add a moving part with nothing to smooth out. |
| 4 · Store | **BigQuery sandbox** | Free (10 GB storage, 1 TB of queries a month), no credit card, and a native Looker Studio connector. Its limits shaped the design: no streaming inserts or `UPDATE`/`MERGE`/`DELETE` (hence load jobs and a dedup view), and tables expire after 60 days (hence no date partitioning, plus a keep-alive). |
| 5 · Dashboard | **Looker Studio** | Free and connects to BigQuery directly. All logic lives in SQL views ([sql/03_dashboard.sql](sql/03_dashboard.sql)), so the report has no calculated fields and can be rebuilt from the repo ([docs/dashboard.md](docs/dashboard.md)). |

### Two load paths

**Bulk seed: once, from a laptop.** These are different tools from the hourly job, because the jobs are different.

1. [seed/download_archive.py](seed/download_archive.py) downloaded the archive: one request per city per year, 270 in all.
   - It kept its own running count of calls under Open-Meteo's per-minute, per-hour, and per-day limits, saved to disk so a restart remembers.
   - It wrote each file atomically and skipped files that already existed, so it could be stopped and resumed.
   - Result: 64 minutes, 7,004 weighted calls, no rate-limit errors.
   - Following the assignment's seeding etiquette, the raw JSON stays on disk (29 MB, gitignored), and everything after this step reads from that copy.
2. [seed/build_parquet.py](seed/build_parquet.py) turned the JSON into one typed Parquet file per city. It refuses to write a city with a missing year, a duplicate hour, or a gap, because the sandbox can't delete bad rows once they're loaded.
3. [seed/load_seed.py](seed/load_seed.py) sent one Parquet load job per city. It skips cities that are already loaded, then checks BigQuery's row counts against the files.

The result is **235,368 hours per city, 2,353,680 rows**, covering 2000-01-01 to **2026-11-06 23:00 UTC**. The archive lags about 5 days, so the seed stopped 7 days before the download.

**Hourly trickle: GitHub Actions, unattended.** [.github/workflows/ingest.yml](.github/workflows/ingest.yml) runs at `23 * * * *` UTC; it can also be started by hand. A normal run takes 25–30 seconds. Each run of [ingest/run.py](ingest/run.py):

1. Reads the **watermark**: the newest hour stored for each city.
2. Fetches from 3 hours before the watermark up to the current hour: one forecast-API request per city, at most 92 days back.
3. Appends every city's rows to `hourly_raw` in one load job.
4. Writes one row to `ingest_log`: status, how the run was started, its time window, and rows loaded.
5. About once a day, pushes every table's expiry back to 59 days from now.

### Idempotency

The data is fetched again on purpose. Each run re-reads the last 3 hours because recent forecast values get revised. So duplicates are expected, and there are two layers to deal with them:

- **`hourly_raw` is append-only.** Every row records its `source` (`archive` or `forecast`), when it was loaded, and which run loaded it. The sandbox has no `MERGE` or `UPDATE`, so upserting isn't an option anyway.
- **`v_hourly` keeps one row per city and hour:**

  ```sql
  ROW_NUMBER() OVER (PARTITION BY city_id, ts
                     ORDER BY IF(source = 'archive', 0, 1), ingested_at DESC) = 1
  ```

  Archive data, which is reanalysis, beats forecast-model data. Otherwise the newest load wins. Re-running a fetch, overlapping windows, or a run repeated by hand all end up as one row per hour in the view.

Evidence:
- Right now `hourly_raw` has 2,355,902 rows and `v_hourly` has 2,355,550, so **352 overlapping copies are hidden**. The view's row count equals the number of distinct city-hours, and none are missing.
- [scripts/smoke_test.py](scripts/smoke_test.py) loads the same week twice into throwaway tables and checks that the view returns each hour once. It passed locally and in GitHub Actions.
- The seed loader is idempotent too: a second full run added nothing.
- The workflow allows only one run at a time, as a further safeguard.

### Gaps and failure handling

**The gap between the seed and the trickle** needed no special code. The seed ended at 2026-11-06 23:00. The first hourly run computed its window from that watermark minus 3 hours, fetched 156 hours per city from the forecast API, and closed the gap in one run.

At the seam both sources exist for 20:00–23:00, and the view keeps the archive values. They do differ: for Provo at 22:00, the archive says 10.5 °C and the forecast model said 12.1 °C.

**The API down at 3 a.m.: backfill, don't skip.** A failed or missed run changes nothing in storage. The next successful run starts from the newest hour actually stored and fetches everything since, so no hour is lost and no one has to act.

Skipping would leave permanent holes that someone would have to notice and fill by hand. The backfill only fails to cover an outage longer than 92 days, which is as far back as the forecast API serves. That gap would need a one-off archive download for those days.

**A run that finds nothing new is normal.** It reloads the 4–5 overlap hours per city, and the view hides them.

**What actually happened** (2026-11-13 to 11-14):

| Problem | What happened | How it's handled |
|---|---|---|
| **GitHub drops scheduled runs** | Only **5 of the 35** hourly slots ran. They started 0–54 minutes after their slot, with gaps of 4–9 hours between them. | Each run backfilled everything since the previous one, so missing hours stayed **0**. Data can be a few hours stale. An external trigger (Google Apps Script calling GitHub's API) would make runs reliable, but it was declined because it means storing a GitHub token outside GitHub. |
| **Connections to `api.open-meteo.com` stall from some runners** | It hit 3 of the first 6 runs. Run 43385320853 and run 43524355087 were `partial` (one city timed out). Run 43525115122 was `error`: every connection stalled for over 4 minutes. A check from another runner reached every Open-Meteo address in under 0.6 s, so it's intermittent. | A 10-second connect timeout, then the **fallback host** `historical-forecast-api.open-meteo.com`, which serves identical data from another provider. A city that still fails gets one more try at the end of the run. The run stops starting new fetches after 4 minutes, so it always logs before GitHub's timeout. In run 43526576921 the main host stalled for 79 s, all 10 cities came from the fallback, and the run ended `ok`. |
| One city fails | The other cities still load. The status is `partial`, with a warning on the run page. The failed city's watermark doesn't move, so the next run fetches its hours. | Simulated in tests, and happened twice for real |
| Every city fails, or BigQuery rejects the load | The run logs `error` and exits 1, so GitHub marks it failed and emails the owner. | Simulated in tests, and happened once (run 43525115122) |
| Open-Meteo rate limits | Retries back off, and wait at most 60 s even if the server's `Retry-After` asks for longer. The seed downloader paces itself and stops cleanly at the daily limit. | Built in; never triggered |
| Sandbox expiry (60 days) | About once a day, the hourly job moves each table's expiry back to 59 days ahead. Tested: the sandbox allows up to 60 days ahead. | Built in |

Every failure mode above was also simulated against throwaway tables before going live: one city down, all cities down, a slow network, one flaky request, the main host down, and both hosts down.

**Monitoring:** the dashboard leads with missing hours and hours behind, and lists every run with its status and how it was started. GitHub emails on any `error` run.

### Secrets management

- **Open-Meteo needs no key.**
- **GitHub → Google is keyless (Workload Identity Federation):**
  - Each workflow run gets a GitHub-signed token, which Google exchanges for a short-lived token for the service account `ingest-gha`.
  - Google accepts the exchange only for repository `12gagesmith/data-pipeline`.
  - That account can only run BigQuery jobs and edit the `weather` dataset.
  - The setup is in [infra/setup_gcp.sh](infra/setup_gcp.sh).
- **The workflow uses 3 repository variables, none secret:** a project ID, a service-account email, and the identity-provider path.
- **On the laptop**, gcloud application-default credentials are used. `.env` holds only the project ID and is gitignored, as are `*.json`, `credentials*`, and `data/`.
- **Checked on 2026-11-14:**
  - **0** user-managed keys on `ingest-gha`.
  - **0** GitHub Actions secrets.
  - **0** credential-like strings in the full git history.
  - No credential files tracked by git.

### Cost accounting

**Actual spend: $0.**

| Service | Usage (as of 2026-11-14) | Cost |
|---|---|---|
| Google Cloud / BigQuery | Project `wx-pipeline-514522` has **no billing account** (`billingEnabled: false`), so BigQuery runs in the sandbox and can't be charged. Since Nov 1: **13.6 GB of queries** out of the free 1 TB. Of that, 11.6 GB came from building the Looker dashboard and 0.38 GB from the hourly job; load jobs are free. Storage is **288 MB** of 10 GB. Screenshot: [docs/billing.png](docs/billing.png) | $0 |
| GitHub Actions | Private repo, 2,000 free minutes a month. 12 workflow runs ≈ **26 minutes**, estimated from run durations (each job is rounded up to a whole minute). Even if GitHub ran every scheduled hour, that's 744 minutes a month. With no payment method on file, GitHub stops runs at the limit instead of charging. Screenshot: [docs/github-usage.png](docs/github-usage.png) | $0 |
| Open-Meteo | Free for non-commercial use, no key. The seed used 7,004 weighted calls; each hourly run uses about 10. | $0 |
| Looker Studio | Free. Its queries count toward BigQuery's 1 TB: about 550 MB to open both pages with an empty cache, and the 15-minute cache makes repeat views free. | $0 |

**Ongoing:** the hourly job's watermark query costs about 41 MB per run, so at most about 30 GB a month. With no billing account linked, going over a sandbox limit would make queries fail; nothing would be charged.

### Keeping it alive, and teardown

The workflow stays enabled through the follow-up assignment, one week after the demo. After that:

```bash
gh workflow disable ingest.yml
```

```bash
gcloud iam workload-identity-pools delete github --location=global --project=wx-pipeline-514522
```

```bash
gcloud iam service-accounts delete ingest-gha@wx-pipeline-514522.iam.gserviceaccount.com --project=wx-pipeline-514522
```

The BigQuery tables then delete themselves 59 days after the last run, because the keep-alive stops. Nothing is billable in the meantime.

---

## Reference

### Local setup

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r requirements-seed.txt   # requirements.txt + pyarrow for the seed
cp .env.example .env                   # then set GCP_PROJECT
gcloud auth application-default login
python -m scripts.check_setup
```

### Running things by hand

```bash
python -m ingest.run --dry-run   # show what an hourly run would fetch; writes nothing
gh workflow run ingest.yml       # start a real run in GitHub Actions
python -m seed.download_archive  # seed step 1: about an hour, throttled, resumable
python -m seed.build_parquet     # seed step 2: validate and write data/seed/*.parquet
python -m seed.load_seed         # seed step 3: one load job per city, then verify counts
```

Each seed step skips work that's already done.

### Layout

| Path | What it is |
|---|---|
| `config/cities.csv` | The 10 cities the seed and the hourly job both use |
| `common/settings.py` | Shared settings: project and dataset from env, the 10 hourly variables, city loader |
| `common/bq.py` | BigQuery helpers: SQL file runner, load-job writer |
| `common/openmeteo.py` | Open-Meteo client: retries, fallback host, readable errors, JSON → table rows |
| `sql/01_tables.sql`, `sql/02_views.sql` | Table DDL and the dedup view `v_hourly` |
| `sql/03_dashboard.sql` | `climatology` and `yearly_summary` (built once from the seed), plus the `v_*` views Looker Studio reads |
| `seed/download_archive.py`, `seed/build_parquet.py`, `seed/load_seed.py` | The one-time bulk seed |
| `ingest/run.py` | The hourly job |
| `scripts/check_setup.py` | Confirms Python, packages, credentials, BigQuery, and Open-Meteo all work |
| `scripts/setup_bigquery.py` | Creates the dataset, tables, and views, and loads `cities` (safe to re-run) |
| `scripts/smoke_test.py` | End-to-end test in throwaway tables: fetch, double load, dedup check, cleanup |
| `infra/setup_gcp.sh` | Service account, IAM, and keyless GitHub → Google sign-in |
| `.github/workflows/ingest.yml` | The hourly schedule, plus manual runs |
| `.github/workflows/smoke-test.yml` | Runs the smoke test in GitHub Actions on demand |
| `docs/architecture.svg`, `docs/architecture.png` | The architecture sketch |
| `docs/dashboard.md` | Looker Studio build steps and per-chart query cost |
| `docs/demo.md` | Script and checklist for the demo and follow-up videos |

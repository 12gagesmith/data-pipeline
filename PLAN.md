# Weather Data Pipeline — Implementation Plan

**Stack:** Open-Meteo → GitHub Actions (scheduled workflow) → BigQuery sandbox → Looker Studio
**Assignment:** [build_a_pipeline.md](https://github.com/byu-cs-452/byu-cs-452-class-content/blob/main/pipeline/build_a_pipeline.md)
**Billing:** no billing account linked anywhere. Nothing in this stack can charge you.

| Stage | Choice |
|---|---|
| 1. Data source | Open-Meteo: Historical Weather (archive) API for the seed, Forecast API for the live trickle |
| 2. Ingestion compute | GitHub Actions scheduled workflow, hourly |
| 3. Buffer | None. Direct load jobs into BigQuery (fine at this volume) |
| 4. Analytical store | BigQuery sandbox |
| 5. Visualization | Looker Studio |

---

## 1. Architecture

The finished diagram is [docs/architecture.png](docs/architecture.png). The sketch below is the original plan. Since then the build added the fallback host, the `climatology` and `yearly_summary` tables, and the other dashboard views.

```mermaid
flowchart LR
  subgraph Seed["One-time seed (laptop)"]
    A[Open-Meteo<br/>Archive API] -->|download once, throttled| B[data/raw/*.json<br/>on disk]
    B -->|convert| C[data/seed/*.parquet]
  end

  subgraph GH["GitHub Actions"]
    S[schedule: cron hourly] --> J[ingest job<br/>python -m ingest.run]
  end

  J -->|GET recent hours| O[Open-Meteo<br/>Forecast API]

  subgraph WH["GCP project: wx-pipeline (BigQuery sandbox, no billing)"]
    R[(weather.hourly_raw<br/>append-only)]
    L[(weather.ingest_log)]
    V[[weather.v_hourly<br/>dedup view]]
    N[[weather.v_today_vs_normal]]
    R --> V --> N
  end

  C -->|load job| R
  J -->|load job, WRITE_APPEND| R
  J -->|load job| L
  V --> LS[Looker Studio]
  N --> LS
  L --> LS
```

---

## 2. Constraints that shape the design

| Constraint | Consequence for this build |
|---|---|
| Sandbox: **no streaming inserts** | Never call `insert_rows_json` / `tabledata.insertAll`. All writes are **load jobs** (`load_table_from_json`, `load_table_from_file`). |
| Sandbox: **no DML** (no `INSERT`/`MERGE`/`UPDATE`/`DELETE`) | You can't upsert. The raw table stays append-only and **dedup happens in a view**. |
| Sandbox: tables, views, partitions **expire after 60 days** | **Don't partition by observation date.** A 1990s partition is already past 60 days and would be dropped right away. Use an unpartitioned table **clustered** by `(city_id, ts)`. The expiry date can be moved again, up to 60 days ahead (tested; further out is refused), so the hourly job pushes every table and view back out to 59 days about once a day. Nothing expires while the pipeline runs. |
| Sandbox: **10 GiB lifetime storage**, not refunded when you delete data | Test with a tiny sample, then load the full seed **once**. Don't load the full seed over and over while iterating. |
| Sandbox: **no Data Transfer Service** (so no scheduled queries) | Any recurring SQL has to run inside the ingest job. |
| GitHub `schedule` runs can be **delayed under load (especially at the top of the hour), and some may be dropped**. They only run on the default branch. In public repos they're disabled after 60 days without repo activity. | Schedule at an odd minute. The **watermark** logic (§6) backfills whatever a late or dropped run missed. The 60-day rule doesn't affect a 1–2 week project. **Observed on this repo:** in the first 15 hours (2026-11-13, 07:22–22:46 UTC), GitHub started only 2 of about 15 scheduled runs, each 10–19 minutes late. No data was lost: each run backfilled the missed hours, so the data is complete but can be several hours stale. **Decision: accept it.** An hourly Google Apps Script trigger calling the `workflow_dispatch` API would make runs reliable. It was declined because it needs a GitHub token stored outside GitHub. |
| GitHub Actions minutes: unlimited on public repos; 2,000/month free on private repos (each run rounds up to 1 min, so hourly ≈ 744 min/month) | Fits either way. With no payment method on file, GitHub stops runs rather than charging you. |
| Open-Meteo free tier: 600/min, 5,000/hour, 10,000/day calls. A request over 2 weeks for one location, or with more than 10 variables, counts as several calls (1 year ≈ 26 calls). | Keep it to **10 variables or fewer**. Throttle the seed downloader and make it resumable. The chosen seed (10 cities from 2000, about 700 calls per city) totals about **7,000 calls**. That fits under the daily limit and takes about **1.5–2 hours** at the hourly limit. |
| Open-Meteo archive (ERA5) **lags about 5 days** | End the seed at about today − 7 days. The watermark logic fills the gap automatically. |

---

## 3. Decisions

### Decision 1 — Ingestion on GitHub Actions; one GCP project with no billing

- **Why GitHub Actions, not Cloud Scheduler + Cloud Run function:**
  - Both Google services need a billing-enabled project. [Cloud Scheduler setup](https://docs.cloud.google.com/scheduler/docs/setup) checks for billing, and function deploys need Cloud Build and Artifact Registry, which won't turn on without billing.
  - Linking billing would also take BigQuery out of the sandbox. The goal is no billing account anywhere.
  - GitHub Actions is the assignment's listed "Wildcard" Stage 2 option: free, version-controlled, and it runs while your laptop sleeps.
- One GCP project, `wx-pipeline`, created from the BigQuery console with **no billing account** linked. It stays a true sandbox.
- A service account `ingest-gha` in that project gets:
  - `BigQuery Job User` on the project
  - `BigQuery Data Editor` on the `weather` dataset
- The GitHub workflow signs in as that service account:
  - **Preferred: Workload Identity Federation (keyless).** GitHub's OIDC token is exchanged for short-lived Google credentials, so no key exists anywhere. **Confirmed in Phase 1:** it works on the no-billing sandbox project (smoke-test run 43370580104 passed as `ingest-gha`), so the key fallback below isn't needed.
  - **Fallback: service account JSON key** stored only as the GitHub Actions secret `GCP_SA_KEY`. Never commit it, and delete the key at teardown.
- *Alternative considered:* Google Apps Script time-driven triggers. They're free, need no billing, run as you (so no keys), and stay all-Google. Rejected because it means rewriting the ingest code in Apps Script JavaScript, and Apps Script isn't one of the assignment's listed options.

### Decision 2 — Seed scope

- **Cities (10):** Provo, Salt Lake City, Seattle, Chicago, New York, London, Cairo, Tokyo, Sydney, São Paulo. They're listed in `config/cities.csv`.
- **Range:** 2000-01-01 → seed end (about today − 7 days). That's about 26.9 years, or about 9,800 days.
- **Size:** 10 × ~9,800 days × 24 h ≈ **2.35M rows**, under 0.5 GB in BigQuery. That's about 4% of the sandbox cap.
- **API cost:** about 700 weighted calls per city, about 7,000 in total. That's under the 10,000/day limit, so the seed finishes in one sitting.
- **Variables (exactly 10, all valid in both the archive and forecast APIs):**
  `temperature_2m, relative_humidity_2m, dew_point_2m, apparent_temperature, precipitation, pressure_msl, cloud_cover, wind_speed_10m, wind_direction_10m, weather_code`
- **Units/time:** `timezone=GMT`, stored as UTC `TIMESTAMP`. Use the API's default metric units.

### Decision 3 — Cadence

- Hourly, cron `23 * * * *` (GitHub cron is always UTC). The odd minute avoids the top-of-hour congestion.
- `workflow_dispatch` is also enabled, so you can trigger a run by hand for testing and the demo.

---

## 4. Data model (`wx-pipeline.weather`, location `US`)

**`cities`** (loaded once, also kept as `config/cities.csv`)
`city_id STRING, name STRING, latitude FLOAT64, longitude FLOAT64, timezone STRING`

**`hourly_raw`** (append-only, clustered by `city_id, ts`, not partitioned)
| column | type | notes |
|---|---|---|
| city_id | STRING | natural key part 1 |
| ts | TIMESTAMP | natural key part 2 (UTC hour) |
| temperature_2m … weather_code | FLOAT64 / INT64 | the 10 variables |
| source | STRING | `archive` (seed) or `forecast` (trickle) |
| ingested_at | TIMESTAMP | when the load job ran |
| run_id | STRING | `seed` or the GitHub run ID |

**`ingest_log`** (append-only; one row per run, used for the liveness charts)
`run_id, started_at, finished_at, status (ok|partial|error), window_start, window_end, cities_ok, cities_failed, rows_loaded, error_message`

**`v_hourly`** (dedup view, the idempotency strategy)
```sql
SELECT * EXCEPT(rn) FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY city_id, ts
    ORDER BY IF(source = 'archive', 0, 1), ingested_at DESC) AS rn
  FROM weather.hourly_raw)
WHERE rn = 1
```
Overlapping fetches land as duplicate raw rows. The view keeps exactly one row per `(city_id, ts)`. Reanalysis (archive) wins over forecast-model data, and otherwise the newest load wins.

**`v_today_vs_normal`**: the last 14 days of live data joined to `climatology`, a table built once from the seed. The climatology is the average temperature for the same city, the same hour of day, and the same day of year ±3 days, over 2000 → seed end. It feeds the demo query "how does today compare to the 26-year average?" The rest of the dashboard layer is described in Phase 4.

---

## 5. Repo layout

```
data-pipeline/
  PLAN.md
  README.md                  # write-up: choices, idempotency, gaps, secrets, cost
  .github/workflows/ingest.yml      # hourly schedule + manual trigger
  .github/workflows/smoke-test.yml  # manual end-to-end check
  requirements.txt           # what the hourly job needs (kept small)
  requirements-seed.txt      # + pyarrow, for the one-time seed on your laptop
  config/cities.csv
  common/                    # settings, BigQuery helpers, Open-Meteo client
  seed/download_archive.py   # throttled, resumable; writes data/raw/archive/{city}/{year}.json.gz
  seed/build_parquet.py      # raw JSON → data/seed/{city}.parquet
  seed/load_seed.py          # one BigQuery load job per city file
  ingest/run.py              # hourly ingest script (run by GitHub Actions)
  scripts/                   # check_setup, setup_bigquery, smoke_test
  sql/01_tables.sql
  sql/02_views.sql
  sql/03_dashboard.sql       # climatology + yearly tables, dashboard views
  docs/dashboard.md          # Looker Studio build steps
  infra/setup_gcp.sh         # gcloud: service account, IAM, Workload Identity Federation
  docs/architecture.png
  .gitignore                 # data/, .env, *.json credentials, .venv/
```

---

## 6. Implementation phases

### Phase 0 — Accounts and project (~30 min)
1. Create `wx-pipeline` from the BigQuery console. **Don't link billing**, so it starts in sandbox mode. Confirm under **Billing** that the project has no billing account. That alone is what makes it a sandbox; the BigQuery page may also show a sandbox notice.
2. Create a GitHub repo for this folder. Public gives unlimited Actions minutes; private (2,000 free minutes/month) is also fine.
3. Locally: install the `gcloud` CLI, run `gcloud auth application-default login`, and set up Python 3.13 with a venv.

### Phase 1 — Warehouse, auth, and smoke test (~1–2 hrs)
1. Create the dataset `weather` (location `US`) in `wx-pipeline`.
2. Run `sql/01_tables.sql` and `sql/02_views.sql`.
3. Local smoke test, as yourself: fetch **one city × one week** from the archive API and load it with a load job. Confirm the view dedups a second identical load.
4. Run `infra/setup_gcp.sh`:
   1. Create the service account `ingest-gha`.
   2. Grant it `roles/bigquery.jobUser` on the project and `roles/bigquery.dataEditor` on the `weather` dataset.
   3. Enable `iamcredentials.googleapis.com` and `sts.googleapis.com`.
   4. Create a workload identity pool `github` with provider `github-oidc`. Use issuer `https://token.actions.githubusercontent.com` and attribute condition `assertion.repository == "<you>/<repo>"`.
   5. Grant `roles/iam.workloadIdentityUser` on `ingest-gha` to that repo's principal set.
   - **If step 3 or 4 is refused because the project has no billing:** create a key for `ingest-gha` instead, paste it into the GitHub secret `GCP_SA_KEY`, and delete the local copy.
5. CI smoke test: push the workflow and trigger it with `workflow_dispatch`. Confirm it authenticates and loads rows. **This is the main risk check.**

### Phase 2 — Historical seed (~1.5–2 hours of downloading, unattended)
1. `download_archive.py`:
   - Sends one request per city per year (about 26 weighted calls each).
   - Sleeps to stay under about 4,500 calls/hour and 9,500/day.
   - Skips files that already exist, so it's resumable.
   - Retries with backoff on 429/5xx.
   - Following the assignment's **seeding etiquette**: download once and keep the raw files on disk.
2. `build_parquet.py`: flatten to the `hourly_raw` schema with `source='archive'` and `run_id='seed'`.
3. `load_seed.py`: one load job per city. Verify the row count equals cities × hours, with no null `ts`.
4. Record the **seed end date** in the README.

### Phase 3 — Live trickle (~half a day)
`ingest/run.py` logic on each run:
1. **Watermark:** `SELECT city_id, MAX(ts) FROM hourly_raw GROUP BY city_id`. It's billed about 41 MB per run, about 30 GB/month, 3% of the free 1 TB. (Adding a `ts >= now − 92 days` filter was tested and doesn't lower that, so the query stays simple.)
2. For each city: `start = max_ts − 3h` (deliberate overlap), `end = current UTC hour`, capped at 92 days back. Call `api.open-meteo.com/v1/forecast` with `start_hour`/`end_hour`, the same 10 hourly variables, and `timezone=GMT`. **Tested:** a `start_hour` more than about 93 days back is rejected with a 400. Because `end_hour` is the current hour, no future hours come back.
3. Load all rows with one load job (`WRITE_APPEND`, schema taken from the table), tagged `source='forecast'` and `run_id` = `gha-<run id>-<attempt>`.
4. Append one row to `ingest_log`, and write a per-city table to the GitHub run page (the step summary).
5. **Keep-alive:** about once a day, move every table and view's expiry to 59 days ahead (see §2).
6. Error handling:
   - HTTP timeouts are 10 s to connect and 30 s to read. In-script retries with backoff cover connection errors, 429, and 5xx. A server's `Retry-After` is honored up to 60 s; urllib3 alone would sleep as long as it says.
   - If `api.open-meteo.com` can't be reached, the same request goes to `historical-forecast-api.open-meteo.com`. It serves identical recent hours (checked hour by hour) from a different machine on a different hosting provider. Whichever host answers is tried first for the rest of the run. HTTP errors from Open-Meteo don't switch hosts.
   - A city that still fails gets one more try at the end of the run.
   - Each run logs the address `api.open-meteo.com` resolved to, and marks any city served by the fallback.
   - After 4 minutes the run stops starting new fetches. The remaining cities are marked skipped and caught up next run, so the run always loads and logs well before the workflow's 15-minute timeout.
   - Some cities fail → the rest still load, `partial` status, a warning on the run page, and the script exits 0. Their watermarks don't move, so the next run fetches their missing hours.
   - All cities fail, or BigQuery rejects the load → write an `error` log row and exit 1, so GitHub marks the run failed and emails you.
   - GitHub doesn't retry scheduled runs. The next run's watermark covers the gap instead.

Why a watermark instead of a fixed window:
- The **first run automatically bridges the seed → trickle gap.**
- Any outage (the API down at 3 a.m., a late or dropped GitHub run) is **backfilled on the next successful run** without you doing anything.
- A run that finds nothing new re-loads the 3 overlap hours plus the current hour (4–5 rows per city). That's normal, and the view dedups it. It also means each hour is fetched a few times as the forecast model settles, and the newest copy wins.

`.github/workflows/ingest.yml`: cron `23 * * * *` plus `workflow_dispatch`, concurrency group `ingest` (a new run waits rather than cancelling one in progress), keyless sign-in, then `python -m ingest.run` with unbuffered output. It installs only `requirements.txt` and has a 15-minute timeout.

**Tested before the first real run**, on throwaway `_test_` tables that were then deleted:
- On empty tables, the job backfilled 92 days (10 × 2,209 rows).
- A second run in the same hour fetched only the 4 overlap hours, and the view still showed each hour once.
- The expiry refresh worked on a table and on a view.
- A simulated outage for two cities logged `partial`, loaded the other eight, and exited 0.
- A simulated outage for every city logged `error` and exited 1.
- A simulated slow network ran out of time after two cities, loaded them, skipped the other eight, and logged `partial`.
- Added later: one city failing once was saved by the end-of-run retry. With the main host unreachable, it was tried once and then all 10 cities came from the fallback. With both hosts unreachable, the run logged `error` and exited 1.

After pushing, trigger one manual run. Check that `ingest_log` has a row and the seed gap is filled.

**First real run (2026-11-13, run 43385320853): `partial`.** Connections from the GitHub runner to `api.open-meteo.com` stalled for about 5 minutes. Provo ran out of retries; Salt Lake City got through on its last try, and the other eight then reused that connection. So 9 cities loaded 1,404 rows, Provo's watermark stayed put, and the run took 6 of its 10 allowed minutes. The error message was also cut off before the real cause. That led to the short connect timeout, the 4-minute budget, the `Retry-After` cap, and readable error messages above.

**The stall kept coming back.** It hit 3 of the first 6 GitHub runs:
- 43385320853 at 07:23: `partial`.
- 43524355087 at 23:05: `partial`. The first city failed, and the connection recovered about 2.5 minutes later.
- 43525115122 at 23:11: `error`. It stalled through the whole 4-minute budget. The safeguards worked: the run logged and exited before the timeout.

Scheduled runs at 16:33 and 22:43 were instant. So was a one-off check from a separate runner, which reached both `api.open-meteo.com` addresses and the fallback host in under 0.6 s, 30 tries out of 30. That makes it intermittent and specific to some runners, so the job now routes around it with the end-of-run retry and the fallback host. **First run with the fallback** (43526576921 at 23:22): the main host (51.81.167.44) stalled for 79 s, then all 10 cities came from the fallback in 2 s, and the run ended `ok`.

### Phase 4 — Looker Studio (~2 hrs)
**What's in BigQuery** ([sql/03_dashboard.sql](sql/03_dashboard.sql)): all the dashboard logic, so Looker Studio needs no calculated fields.
- **`climatology`**: the normal temperature per city, day of year, and UTC hour. It's the 2000–2026 mean over that day ±3 days (182–196 readings each), plus the 10th and 90th percentiles. **`yearly_summary`**: one row per city per full year, 2000–2025. Both are tables built once from the seed with `CREATE TABLE … AS SELECT` (tested: the sandbox allows it). The seed never changes, so they're never rebuilt, and the dashboard reads 5 MB instead of 26 years.
- **Views:**
  - `v_status`: one row for the scorecards.
  - `v_freshness`: per city, hours behind and missing hours. It counts distinct hours in `hourly_raw` directly, which costs half the bytes of going through `v_hourly`.
  - `v_runs`: per run, the trigger, the catch-up window, and the gap since the previous run.
  - `v_today_vs_normal`: the last 14 days, hour by hour, next to the normal.
  - `v_anomaly_24h`: per city, the last 24 stored hours vs normal.
- **`ingest_log.triggered_by`** (`scheduled` / `manual` / `local`), added with `ALTER TABLE … ADD COLUMN`. It shows which runs started with no human involved. `v_runs` fills in the four runs from before the column existed, taken from the Actions tab.

**What changed from the original sketch:**
- The page leads with **freshness and missing hours**, not run counts, because GitHub drops most scheduled runs (§2).
- The run chart plots **hours fetched per run**, so a catch-up after skipped runs shows up as a tall bar.
- "Growth" was dropped. The 2.35M-row seed would flatten the trickle to an invisible line.

**Cost**, measured per chart query:
- `v_status`: 31–41 MB.
- `v_freshness`: 41 MB.
- `v_runs` and `yearly_summary`: 10 MB each (the minimum).
- `v_today_vs_normal`: 84 MB.
- `v_anomaly_24h`: 104 MB.

Opening both pages uncached costs about 550 MB, so 1 TB covers about 1,800 full loads a month. The 15-minute cache makes repeats free.

**Build steps for Looker Studio:** [docs/dashboard.md](docs/dashboard.md), which covers connecting the six sources, setting data freshness to 15 minutes, and both pages chart by chart.

### Phase 5 — Write-up, demo, follow-up (~2 hrs, then 1 week of waiting)
1. Let the workflow run **at least 24 hours** before recording, so the charts show many unattended runs. The Actions tab doubles as a run history.
2. Write the README sections:
   - Architecture
   - Both load paths (bulk seed vs hourly trickle)
   - Idempotency (append-only plus `ROW_NUMBER` view)
   - Gap handling (watermark backfill, including late or dropped GitHub runs)
   - Secrets (WIF or a GitHub Actions secret; the API needs no key)
   - Cost: $0 by construction. Screenshot the project's Billing page showing no linked account, plus the GitHub Actions usage page.
   - Why GitHub Actions for ingestion (Cloud Scheduler + Cloud Run would require billing)
3. Record the 30-second demo. Show Looker Studio, the Actions run list, and `ingest_log` rows arriving.
4. **Keep the workflow enabled** for the follow-up assignment one week later.
5. Teardown afterward:
   - Disable the workflow.
   - Delete the service account key if you used one, or the WIF pool.
   - The sandbox data expires on its own 59 days after the last hourly run (the keep-alive stops with the workflow). No manual deletion needed.

---

## 7. Requirements checklist

Status on 2026-11-14. The write-up for each item is in the [README](README.md).

- [x] **Idempotency:** append-only raw table plus the `v_hourly` dedup on `(city_id, ts)`. 352 overlap copies are hidden; the smoke test proves it.
- [x] **Gaps and failures:** watermark backfill, retries, the fallback host, a 4-minute budget, `ingest_log` status rows, GitHub failure emails, and the documented archive lag. Real incidents are in the README.
- [x] **Secrets:** keyless WIF, 0 service-account keys, 0 GitHub secrets, 0 credential-like strings in git history. ADC locally; `.gitignore` covers `.env`, `data/`, and `*.json`.
- [ ] **Cost:** $0, with usage numbers in the README. **Still needed:** screenshots at `docs/billing.png` and `docs/github-usage.png` (steps in [docs/demo.md](docs/demo.md)).
- [x] **Architecture sketch:** [docs/architecture.png](docs/architecture.png), from `docs/architecture.svg`.
- [ ] **30-second demo video:** script in [docs/demo.md](docs/demo.md).
- [ ] **Follow-up video (+1 week):** checklist in [docs/demo.md](docs/demo.md).

## 8. Gotchas to remember

- `insert_rows_json` fails in the sandbox because it's a streaming insert. Use load jobs.
- Any `INSERT`, `MERGE`, or `DELETE` fails in the sandbox.
- Don't partition by event date. The 60-day partition expiry would drop the history.
- The 10 GiB storage cap is a lifetime allowance. Don't reload the full seed repeatedly.
- Looker Studio caches data for 12 hours by default. Lower the freshness setting.
- GitHub scheduled runs are often late or dropped, and the schedule only runs from the default branch. Don't judge liveness by run count. Here the heartbeat chart shows a few runs a day, not 24. Judge it by data that keeps arriving with no gaps: the newest hour in `v_hourly` and hourly counts per city.
- Archive (ERA5 reanalysis) and forecast-model values differ slightly at the seam. The `source` column plus the archive-first dedup handles it. Mention this in the write-up.
- New connections from GitHub's runners to Open-Meteo can stall for minutes. Keep the connect timeout short and the run time-boxed, so a bad network costs one partial run instead of a killed one with no log row.
- Keep every BigQuery dataset in the same location (`US`).

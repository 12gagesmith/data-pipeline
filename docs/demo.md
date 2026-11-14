# Demo and follow-up videos

## Screenshots for the write-up

The README's cost section links to these two files. Save them at these exact paths:

| File | Where to take it |
|---|---|
| `docs/billing.png` | [console.cloud.google.com/billing](https://console.cloud.google.com/billing), with project `wx-pipeline-514522` selected. The page shows that the project has no billing account. |
| `docs/github-usage.png` | github.com → your profile picture → **Settings → Billing and licensing → Usage**, filtered to Actions. |

## The 30-second demo

The assignment asks for fresh data that arrived **without you touching anything**, so don't start a run by hand for this video. Show the latest *scheduled* run instead.

**Before you record (about 5 minutes):**

1. Wait until a scheduled run has landed recently. On the dashboard, **Hours since last run** should be small. Scheduled runs have been arriving every 4–8 hours, at no fixed time.
2. Open the Looker Studio report in **View** mode and click **⋮ → Refresh data**, so the numbers are current.
3. Open these four tabs, in this order:
   1. [docs/architecture.png](architecture.png)
   2. the Actions run list for **hourly-ingest**
   3. the Looker **Pipeline health** page
   4. the Looker **Weather** page
4. Read two numbers off the dashboard for the script: **Hours behind**, and Provo's (or any city's) anomaly in the "last 24 hours vs normal" table.

**Script (about 85 words):**

| Time | Show | Say |
|---|---|---|
| 0:00–0:06 | Architecture diagram | "Ten cities of hourly weather from Open-Meteo. A one-time seed loaded 26 years into a free BigQuery sandbox." |
| 0:06–0:13 | Actions run list (point at runs marked *Scheduled*) | "New hours come from GitHub Actions, since Google's own scheduler needs billing. These runs say *Scheduled*: nobody clicked anything." |
| 0:13–0:22 | Pipeline health (missing hours, the run chart) | "GitHub skips some hours, so each run backfills from the newest stored hour: zero missing hours since 2000. A dedup view hides the overlap." |
| 0:22–0:30 | Weather page (anomaly table) | "Joining live data to the seed: Provo is ___ degrees above its 26-year normal. Total cost: zero. No billing account, no keys." |

## The follow-up video (one week after the demo)

Credit is the same whether the pipeline is still running or has broken, as long as you explain what happened. Before recording:

1. See which runs happened since the demo (put in your demo date):

   ```bash
   gh run list --workflow ingest.yml --created ">=2026-11-15" --limit 200
   ```

2. On the dashboard (after **Refresh data**), check:
   - **Missing hours**: is it still 0?
   - **Hours behind**
   - the run table: any `partial` or `error` rows? Their messages say what failed.
3. If something broke, the Actions log for that run has the details. Bring it back to this project and we can write the post-mortem together.

**Cover in 30 seconds:**
- Is it alive now?
- How many runs and new hours since the demo?
- What went wrong, if anything, and why?
- What did the pipeline do about it: backfill, fallback host, or a failed run that emailed you?

## After the follow-up

Tear down with the three commands at the end of the README's write-up. The BigQuery data then deletes itself 59 days after the last run.

# Building the Looker Studio dashboard

All the logic lives in BigQuery ([sql/03_dashboard.sql](../sql/03_dashboard.sql)). Looker Studio only displays fields that are already computed, so no calculated fields are needed. Allow about 30 minutes.

The dashboard has two pages:

- **Pipeline health** shows that the pipeline runs on its own and has no gaps. It leads with freshness and missing hours, not run counts, because GitHub starts only some of the scheduled runs (see [PLAN.md](../PLAN.md) §2).
- **Weather** shows the last 14 days against the 26-year normal, plus long-term trends from the seed.

| Data source (BigQuery) | One row per | Used for |
|---|---|---|
| `v_status` | (one row in total) | Scorecards |
| `v_freshness` | city | Per-city freshness table |
| `v_runs` | ingest run | Run chart and run table |
| `v_today_vs_normal` | city × hour, last 14 days | Temperature vs normal chart, city picker |
| `v_anomaly_24h` | city | "Last 24 hours vs normal" table |
| `yearly_summary` | city × year (2000–2025) | Long-term chart |

Times are **UTC** unless a field name says local (`local_time`, `newest_hour_local`, `through_local_time`).

**Watch out for the automatic date filter.** Looker Studio attaches a date filter to any chart whose data source has a date field. You'll see it as **Date range dimension** and **Default date range** in the chart's Setup panel. The default, **Auto**, usually means the last 28 days ending *yesterday*, so a chart of recent runs can come up empty ("No data"). When that happens:
1. Set **Default date range** to **Custom**.
2. In the picker's drop-down, choose **Advanced**.
3. Set the start to **Today minus 30 days** and the end to **Today**.

## 1. Connect the data sources

1. Open [lookerstudio.google.com](https://lookerstudio.google.com), signed in with the Google account that owns the `wx-pipeline-514522` project. The first time, Looker Studio asks a few account questions and asks you to accept its terms.
2. Click **Create → Report**. The **Add data to report** panel opens.
3. Pick the **BigQuery** connector and click **Authorize** if asked.
4. Go to **My Projects → wx-pipeline-514522 → weather → v_status**, then click **Add** and **Add to report**.
5. Add the other five: **Resource → Manage added data sources → Add a data source → BigQuery**, then follow the same path for `v_freshness`, `v_runs`, `v_today_vs_normal`, `v_anomaly_24h`, and `yearly_summary`.

## 2. Set data freshness to 15 minutes

Looker Studio caches query results for **12 hours** by default. At that setting, the dashboard looks frozen even though the pipeline is running.

1. Open **Resource → Manage added data sources**.
2. Click **Edit** next to a data source.
3. Click **Data freshness** at the top of the editor, choose **Every 15 minutes**, and save.
4. Repeat for every source except `yearly_summary`, which never changes.

## 3. Page 1: Pipeline health

Rename the page "Pipeline health":
1. Open the **Report pages** panel by clicking **Page 1 of 1** in the toolbar, or with **Page → Manage pages** (which can be greyed out).
2. Hover over the page, click its **⋮** menu, and choose **Rename**.

Both routes need edit mode: if the top right shows an **Edit** button, click it first. The name is only a label, so you can also skip this and rename later. Add a title with **Insert → Text**, for example "Weather pipeline: Open-Meteo → GitHub Actions → BigQuery".

**Scorecards.** Add each one with **Insert → Scorecard**:

1. Set the data source to `v_status`.
2. Under **Metric**, replace "Record Count" with the field from the table below. The default SUM is correct, because the view has a single row.
3. Rename the label in the metric's settings.

| Field | Label | What it proves |
|---|---|---|
| `missing_hours` | Missing hours since 2000 | **0** means no gaps anywhere, across all 10 cities |
| `hours_behind` | Hours behind | How fresh the data is |
| `hours_stored` | Hours stored | Size of the record (turn off compact numbers to see 2,355,…) |
| `scheduled_runs_last_24h` | Scheduled runs, last 24 h | Runs nobody triggered by hand |
| `runs_last_24h` | All runs, last 24 h | |
| `hours_since_last_run` | Hours since last run | |

**Per-city table.** Click **Insert → Table** and set the data source to `v_freshness`.
- Dimensions: `city`, `newest_hour`.
- Metrics: `hours_behind`, `missing_hours`, `hours_stored`.
- Sort by `city`, ascending.

**Run chart.** Click **Insert → Column chart** and set the data source to `v_runs`.
- Dimension: `started_at`. Click the calendar icon on the field and set its type to **Date Hour**.
- Breakdown dimension: `triggered_by`.
- Metric: `window_hours`.
- Sort by `started_at`, ascending.
- Title: "Hours each run fetched". A tall bar is a run catching up after skipped ones.
- Default date range: **Custom → Advanced**, Today minus 30 days to Today (see the date-filter note above).

**Run table.** Click **Insert → Table** and set the data source to `v_runs`.
- Dimensions: `started_at`, `triggered_by`, `status`.
- Metrics: `window_hours`, `rows_loaded`, `hours_since_previous_run`, `duration_s`.
- Sort by `started_at`, descending.
- Default date range: **Custom → Advanced**, Today minus 30 days to Today. Otherwise today's runs are filtered out.
- Optionally, under **Style → Conditional formatting**, color rows red where `status` equals `error` and yellow where it equals `partial`.

## 4. Page 2: Weather

Add a page with **Page → New page**, then rename it "Weather" the same way: click the **Page … of …** button in the toolbar, then **⋮ → Rename**.

**City picker.** Click **Insert → Drop-down list** and set the data source to `v_today_vs_normal`.
- Control field: `city`.
- Default selection: `Provo UT`.
- Turn off multiple selection if the option is offered.

**Temperature vs normal.** Click **Insert → Time series chart** and set the data source to `v_today_vs_normal`.
- Dimension: `local_time`, with its type set to **Date Hour**.
- Metrics: `temp_c`, `normal_c`, `p10_c`, `p90_c`. Click each metric's aggregation label and change it from SUM to **Average**. Otherwise selecting no city adds 10 cities together.
- Style: make `p10_c` and `p90_c` thin, light, dashed lines. They're the normal range: 80% of past readings for that hour and time of year fall between them.
- Title: "Temperature vs the 2000–2026 normal, last 14 days (local time)".

**Last 24 hours vs normal.** Click **Insert → Table** and set the data source to `v_anomaly_24h`.
- Dimension: `city`.
- Metrics: `temp_c`, `normal_c`, `anomaly_c`, `hours_above_normal_range`, `hours_below_normal_range`.
- Sort by `anomaly_c`, descending.
- Under **Style**, show `anomaly_c` as a **Bar** or **Heatmap**.

**Long-term trend.** Click **Insert → Time series chart** and set the data source to `yearly_summary`.
- Dimension: `year`, with its type set to **Year**.
- Metric: `mean_temp_c`, with aggregation **Average**.
- Title: "Annual mean temperature, 2000–2025".

**Make the picker filter only its own charts.** Select the drop-down, the temperature chart, and the long-term chart: hold Shift and click each one. Then choose **Arrange → Group**. The picker now filters only that group. The anomaly table keeps showing all 10 cities.

## 5. Check it and share it

- Click **View** (top right) to see the dashboard the way a viewer does. To force fresh numbers, use **⋮ → Refresh data**.
- The report is private until you click **Share**. You choose whether to give access to specific people (such as a TA) or to anyone with the link. Viewers see the data through your credentials, so they don't need access to BigQuery.

## What it costs

Each chart runs one query. Measured costs per chart:

| Source | Billed per query |
|---|---|
| `v_status` (each scorecard) | 31–41 MB |
| `v_freshness` | 41 MB |
| `v_runs` | 10 MB (BigQuery's minimum) |
| `v_today_vs_normal` (chart and city picker) | 84 MB |
| `v_anomaly_24h` | 104 MB |
| `yearly_summary` | 10 MB |

Opening both pages with an empty cache costs about **550 MB**, and the 15-minute cache makes repeat views free. The sandbox's 1 TB of free queries a month covers about 1,800 uncached full loads. With no billing account linked, going over the limit would make queries fail until the next month. Nothing is ever charged.

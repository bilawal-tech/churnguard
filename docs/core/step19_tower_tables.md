# Step 19: Tower tables

This module builds five parquet tables and one daily drill-down table under
`data/ui/` for the Silver `Aaj` date:

| Table | Purpose |
|---|---|
| `tower_status.parquet` | One row per tower with current outage/alert/working status and latest tower readings |
| `tower_performance.parquet` | 30-day uptime, outage, degraded, load, dropped-call, and alert performance with rank and tier |
| `tower_profile.parquet` | 30-day customer reach, roaming, plan mix, band usage, and capacity utilization |
| `tower_profile_daily.parquet` | Daily 30-day active users, signal, health, dropped calls, and outage hours |
| `tower_alert_report.parquet` | 24-hour diagnostics for each current tower alert |
| `tower_alert_impact.parquet` | 24-hour customers served by alert towers, joined to churn probability and risk band |

`Aaj` is the maximum `event_date` in `fact_tower_metrics`. The 30-day window
includes the current date and the preceding 29 dates. All output tables include
`tower_id` and `as_of_date` where applicable.
Team assignment uses the nearest field team in the same city for all towers.

Performance weights are constants in `tower_tables/run.py`: uptime 50,
degraded quality 20, dropped calls 20, and alerts 10. Dropped-call count is
normalized against 1000 usage rows because the requested 30-day usage read
contains no call-minute column.

An alert is assumed to be published at the end of its `event_date`. The 24-hour
report and impact windows therefore run to that end-of-day boundary.

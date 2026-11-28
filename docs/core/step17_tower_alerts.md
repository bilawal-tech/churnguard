# Step 17: Tower alerts (Module A)

Run from the project root after Silver:

    python -m tower_alerts.run

The pandas rule engine writes current alerts to `data/ui/tower_risk.parquet`,
daily alert history to `data/ui/tower_alerts_history.parquet`, and outage
recall/48-hour precision plus severity counts to
`data/ui/tower_alert_eval.json`. Alert levels are HIGH (active outage, critical
signal, or DOWN health), MEDIUM (6 degraded hours, 6 dB signal drop, or 3 hours
of high load), and LOW (2 separate degraded episodes). Severity takes priority,
then active users. Teams are assigned by nearest same-city base; new alerts are
OPEN.

Daily rules are evaluated at the end of each tower's published event date.
Health/load readings are treated as holding until the next reading. The 3-day
signal comparison uses the latest daily signal exactly 3 dates earlier.
Backtest recall checks for a MEDIUM/HIGH alert in the preceding 24 hours;
precision checks whether an alert is followed by an outage within 48 hours.
This is a deterministic rules baseline, not a learned or causal model; results
depend on metric sampling cadence and the interval assumptions above.

Additional backtest measures:
- Warning-only recall excludes MEDIUM/HIGH alerts whose reason includes
  `active_outage` or `health_down`, because those reasons describe a current or
  repeated outage rather than advance warning. The excluded alert count is
  reported separately.
- Lead time is measured from the earliest matching warning alert in the prior
  24-hour window to outage start; median, mean, and the share at least 6 hours
  are reported.
- MEDIUM-only and HIGH-only warning recalls separate the severity signals.
- Outages are summarized by `cause`, with caught, missed, and recall counts.
- Consecutive alert dates for the same tower form one episode when the gap is at
  most one day. Episode precision checks the first alert through the last alert
  plus 48 hours. The original per-alert precision remains available.
- `base_rate_48h` estimates the random tower-day outage-window rate, and
  `precision_lift` divides episode precision by that baseline.

Limitation: alert and metric dates are published at the end of the tower's
daily evaluation period, so lead times and 48-hour windows use that alert-time
assumption rather than a measured alert minute.

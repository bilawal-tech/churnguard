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

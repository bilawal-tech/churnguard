# Step 20: Tower outage-risk ML (Module B)

`tower_ml/train.py` builds one row per tower and 6-hour band end. It labels an
active-outage-free row positive when that tower starts an outage within the next
24 hours. Repeat/out-of-service periods are excluded from the dataset.

The only features are current/rolling tower signal, degraded-health duration,
load, usage dropped calls, time since the prior outage, rolling outage count,
tower metadata, and recent average active users. Outage cause and hidden tower
state are not features.
Tower-metric features exclude a reading at the exact band end; it becomes
available only after that band boundary. Dropped calls use a precomputed rolling
sum over the four preceding band ends.
Rows whose next 24-hour label window reaches beyond the latest metric timestamp
are excluded.

The split is time-based: the first 120 calendar days are training, the final
60 are test, with at least a 1-day gap. HistGradientBoostingClassifier and a
logistic-regression baseline are compared by PR-AUC.

Outputs include test metrics, base rate, top-percent outage recall, lead time,
cause recall, current ML tower risk, and a rule/ML combined severity table.
Team assignment uses the nearest field team in the same city for all towers.

The current `data/ui/tower_ml_eval.json` reports 393 positive and 52,179
negative training rows, and 175 positive and 25,393 negative test rows.
Test ROC-AUC is 0.8359 and PR-AUC is 0.5289; recall at top 1% is 68.89%,
recall at top 5% and overall outage recall are both 71.11%. Cause-wise recall
is hardware 29/29 (100%), congestion 3/3 (100%), fibre_cut 0/9 (0%), and
power_cut 0/4 (0%). Model median lead time is 5 hours. The artifact also
reports Module A warning-only recall of 73.33%, episode precision of 15.87%,
and combined A-or-B outage recall of 75.56%.

Module A median lead time is available separately in
`data/ui/tower_alert_eval.json` as `lead_median_hours`: 12.5 hours.

Limitation: band-level timestamps are synthetic 6-hour boundaries derived from
Silver event times; metric observations and downtimes are evaluated at those
boundaries, not with guaranteed minute-level reporting accuracy.

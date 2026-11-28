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

Limitation: band-level timestamps are synthetic 6-hour boundaries derived from
Silver event times; metric observations and downtimes are evaluated at those
boundaries, not with guaranteed minute-level reporting accuracy.

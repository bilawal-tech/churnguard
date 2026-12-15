# Step 16: Churn model

Run in WSL after building the ten training cutoffs:

    python -m gold.run
    python -m gold.run --scoring
    python -m churn_model.train

## Training data and evaluation splits

Gold training features are in `data/gold/churn_features`. Training uses ten
cutoffs (2026-06-02, 2026-06-16, 2026-06-30, 2026-07-14, 2026-07-28,
2026-08-11, 2026-08-25, 2026-09-08, 2026-09-22, 2026-10-06). Features use only
data available before each cutoff.
`class_weight` is not used.

Two evaluations are reported separately:

- **Random customer split:** an 80/20 split grouped by `customer_id`, so one
  customer's rows stay on the same side. Metrics are written to
  `data/ui/churn_metrics.json`.
- **Temporal holdout:** train on the first nine cutoffs (2026-06-02 through
  2026-09-22) and test on the 2026-10-06 cutoff. Metrics are written to
  `data/ui/churn_metrics.json`.

HistGradientBoosting is selected using random-split ROC-AUC, then refit on all
labelled rows. The refitted pipeline and its ordered feature list are saved to
`data/models/churn_model.joblib` for customer what-if scoring. Calibration
metrics are written to `data/ui/churn_metrics.json`.

For the random customer split, HistGradientBoosting reports ROC-AUC 0.564379,
PR-AUC 0.149606, Brier 0.093146, average predicted probability 0.108058, and
actual churn rate 0.106146. For the temporal holdout, which trains on the
first nine cutoffs and tests only the 2026-10-06 cutoff, it reports ROC-AUC
0.558867, PR-AUC 0.138982, Brier 0.094983, average predicted probability
0.104740, and actual churn rate 0.107483. Logistic-regression and
HistGradientBoosting values for both splits are stored in
`data/ui/churn_metrics.json`.

The earlier first-five-cutoff evaluation was around ROC-AUC 0.56/0.585 and did
not remain materially better after expanding to ten cutoffs. More data did not
produce a clear gain because roughly 90% of simulator churn comes from
`HIGH_PRICE` and `COMPETITOR_OFFER`, which are not represented by usage features.

## Scoring and zones

The separate `--scoring` run writes features to `data/gold/churn_scoring`;
it does not add labels or modify the training table. The current 10-cutoff
metrics artifact reports 23,183 scored customers. Score zones are
rank-based among scored ACTIVE customers: top 10% RED, next 20% AMBER, and the
remainder GREEN. SUSPENDED and CHURNED customers retain their status; other
unscored customers are NOT_SCORED.

The score file includes the UI's `churn_prob` field, `churn_probability`, risk
band, and `score_as_of`. The UI reads the score date from that file. Customer
ID, label, cutoff, status, and hidden lifecycle fields are not model features.
The customer-group and temporal holdouts are estimates, not deployment
guarantees. ROC-AUC is modest because about 90% of simulator churn comes from
`HIGH_PRICE` and `COMPETITOR_OFFER`.

# Step 16: Churn model

Run in WSL after building the five training cutoffs:

    python -m gold.run
    python -m gold.run --scoring
    python -m churn_model.train

## Training data and evaluation splits

Gold training features are in `data/gold/churn_features`. Training uses five
cutoffs (2026-06-02, 2026-06-16, 2026-06-30, 2026-07-14, 2026-07-28), totalling
105,739 rows. Features use only data available before each cutoff.
`class_weight` is not used.

Two evaluations are reported separately:

- **Random customer split:** an 80/20 split grouped by `customer_id`, so one
  customer's rows stay on the same side. The selected HistGradientBoosting
  model has ROC-AUC 0.562, PR-AUC 0.148, accuracy 0.897, precision 0.774,
  recall 0.022, F1 0.042, top-10% precision 16.0%, and top-10% recall 15.3%.
- **Temporal holdout:** train on cutoffs 2026-06-02 through 2026-07-14 and test
  on the 2026-07-28 cutoff. HistGradientBoosting has ROC-AUC 0.585, PR-AUC
  0.166, accuracy 0.895, precision 0.883, recall 0.023, F1 0.045,
  top-10% precision 17.7%, and top-10% recall 16.5%.

HistGradientBoosting is selected using random-split ROC-AUC, then refit on all
labelled rows. The refitted pipeline and its ordered feature list are saved to
`data/models/churn_model.joblib` for customer what-if scoring. Calibration on
the random split: Brier score 0.09214, average
predicted churn rate 0.10808, actual churn rate 0.10479. On the temporal
holdout: Brier score 0.09335, average predicted churn rate 0.10661, actual
churn rate 0.10719.

## Scoring and zones

The separate `--scoring` run writes features to `data/gold/churn_scoring`;
it does not add labels or modify the training table. Scoring on 2026-09-27
covered 22,335 customers, of whom 22,302 are currently ACTIVE. Score zones are
rank-based among scored ACTIVE customers: top 10% RED, next 20% AMBER, and the
remainder GREEN. SUSPENDED and CHURNED customers retain their status; other
unscored customers are NOT_SCORED.

The score file includes the UI's `churn_prob` field, `churn_probability`, risk
band, and `score_as_of`. The UI reads the score date from that file. Customer
ID, label, cutoff, status, and hidden lifecycle fields are not model features.
The customer-group and temporal holdouts are estimates, not deployment
guarantees. ROC-AUC is modest because about 90% of simulator churn comes from
`HIGH_PRICE` and `COMPETITOR_OFFER`.

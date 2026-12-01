# Step 16: Churn model

Run in WSL after Gold:

    python -m churn_model.train

Gold now contains five cutoff cohorts. Training selects the latest
`cutoff_date` (2026-07-28), drops that partition column, and retains one row
per customer, preserving the existing 21,531-row training input.

The training set uses a stratified 80/20 split with random state 42. Logistic
regression (balanced classes, scaled numeric features) is the baseline; a
balanced HistGradientBoosting classifier is the challenger. The model with the higher
test ROC-AUC is selected. Metrics include ROC-AUC, PR-AUC and threshold-0.5
classification scores, plus top-decile precision/recall. Outputs are saved in
`data/ui/`.

The score file includes the UI's `churn_prob` field and the model's
`churn_probability`, risk band, and train/test split. Features exclude customer
ID and label; only the cutoff-safe Gold table is used, not status history or
post-cutoff fields. The model uses the added 7-day activity, inactivity
recency, zero-use, usage-ratio, recharge-history, and dropped-call-ratio
features.

Scores for training customers are in-sample, so their probabilities can be
optimistic. A single random split and fixed threshold are also limitations;
the test metrics are estimates, not deployment guarantees.

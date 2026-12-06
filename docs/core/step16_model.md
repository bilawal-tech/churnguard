# Step 16: Churn model

Run in WSL after building the five training cutoffs:

    python -m gold.run
    python -m gold.run --scoring
    python -m churn_model.train

Gold training features remain under `data/gold/churn_features`. The separate
`--scoring` run writes features for customers ACTIVE on the scoring cutoff to
`data/gold/churn_scoring`; it does not add labels or modify the training table.
The scoring features use the same cutoff-safe feature builder as training.

All labelled cutoff rows feed model selection. The customer-group split keeps
every customer's rows in one side of the holdout.
The latest training cutoff is also reported as a temporal holdout: earlier
cutoffs train that check, and the latest cutoff tests it. Logistic regression
with scaled numeric features and HistGradientBoosting are compared without
class weighting. Metrics include discrimination, classification, calibration,
and top-decile scores.

The selected model is refit on all labelled rows, then scores the separate
active-customer cohort. The score file includes the UI's `churn_prob` field,
`churn_probability`, risk band, and `score_as_of`. The UI reads the score date
from that file. Customer ID, label, cutoff, status, and hidden lifecycle fields
are not model features. Feature inputs come from the cutoff-safe Gold builder,
not post-cutoff events.

The operational scores are trained in-sample on the labelled cohorts. The
customer-group holdout and temporal holdout are estimates, not deployment
guarantees.

# Step 15: Gold (multi-cutoff churn features + labels)

Run in WSL from the project root after Silver:

    python -m gold.run
    python -m gold.verify_gold

Gold overwrites `data/gold/churn_features` with one Parquet dataset containing
cutoff cohorts for 2026-06-02, 2026-06-16, 2026-06-30, 2026-07-14, 2026-07-28,
2026-08-11, 2026-08-25, 2026-09-08, 2026-09-22, and 2026-10-06. A cutoff is
included only when Silver `fact_usage` has data through cutoff + 60 days. The
dataset is partitioned by `cutoff_date`. A customer can appear once per cutoff;
each cohort contains customers active on its cutoff date.
`churned_60d` is 1 when a `CHURNED` status has `valid_from` from cutoff + 1
through cutoff + 60 days, inclusive, and 0 otherwise. `verify_gold` reports
216,166 rows across the ten cutoffs: 193,013 non-churn and 23,153 churn
(approximately 10.7%). The cutoff counts are part of
`data/ui/churn_metrics.json`.

Existing features remain, with 11 additions: `balance_proxy`,
`days_since_balance_event`, `spend_from_balance_since_balance_event`,
`balance_est`, `low_balance_flag`, `usage_drop_ratio`,
`usage_last3d_vs_prev4d`, `dropped_call_rate_7d`, `recharge_overdue_ratio`,
`days_to_package_expiry`, and `consecutive_zero_usage_days`.

Every feature uses input events dated strictly before its cutoff. Profile
attributes come from the latest profile event before that cutoff. Balance
snapshots use the latest prior recharge/package event; subsequent
`spend_from_balance` is subtracted and the estimate is floored at zero.
Postpaid balance features are zero. The 3-day/4-day usage ratio compares
per-day averages; undefined usage baselines default to zero. With no balance
snapshot, proxy and estimate default to zero, age to 999, and low-balance flag
to zero. A missing-usage streak defaults to 999; missing package expiry uses -1.
Recharge overdue uses average gaps between distinct prior recharge dates, with
a one-day minimum denominator and zero when no recharge exists. For multiple
active packages, expiry is the latest active expiry date.

No `churn_reason`, `at_risk`, `inactivity_days`, `transition_date`, or
`status` field is emitted as a feature. Status history is used only to select
the cutoff cohort and construct the future label. Missing numeric features
default deterministically and missing categories are `unknown`.

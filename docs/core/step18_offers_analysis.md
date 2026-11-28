# Step 18: Offers treatment/control analysis

Run in WSL from the project root after Silver:

    python -m offers_analysis.run

Eligible offers need a complete 30-day observation window through the latest
`fact_usage.event_date`. The offer's `sent_date` is its index date; for control,
the held offer's date is used. Recharge and spend sums include dates after the
index date through days 7 and 14; churn is a `CHURNED` status within 30 days.

The summary compares offer-level treatment and control means by offer type and
trigger rule, with an overall and per-type result in JSON. Uplift is treatment
minus control; 95% confidence intervals use a normal approximation and sample
variances. Acceptance rate is accepted treatment offers divided by sent
treatment offers. Legacy group/action count rows are retained in
`offers_summary.parquet` for the existing UI.

Repeated offers to a customer are treated as separate observations, and the
unadjusted comparison is observational rather than causal. The normal
approximation may be unreliable for small segments.

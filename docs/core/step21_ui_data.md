# Step 21: Customer UI tables

`ui/customer_tables.py` builds six customer-facing Parquet tables under
`data/ui/`. Run it from the repository root with
`python -m ui.customer_tables`.

The usage window is inclusive: the latest `event_date` partition in
`data/silver/fact_usage` and its preceding 29 dates. `fact_usage` is read with
only the customer, tower, date, band, and requested measures. Score dates are
not present in `churn_scores.parquet`, so `score_as_of` is the requested
constant `2026-07-28`. Scores are exposed only for active customers.

Daily usage and recharges are summed by customer and date; days without either
source event are omitted. Tower `bands_served_30d` counts distinct bands per
customer/tower, and `share` divides that count by the customer's sum across
towers. City `churn_rate` is churned customers divided by all customers in the
city; `avg_spend_30d` includes zero spend for customers without usage.
`customer_offers` includes all Silver offers (not only the 30-day window).

`customer_journey` counts lifecycle transitions into `SUSPENDED` and from
`SUSPENDED` to `REACTIVATED`; its first status date comes from
`customer_status_history.valid_from`. Hidden lifecycle fields such as
`churn_reason` are not read into the UI tables.

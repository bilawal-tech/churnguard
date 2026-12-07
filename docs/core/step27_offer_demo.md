# Step 27: Offer demo

PowerShell:

```powershell
python -m demo.customer_offer --stage send
python -m demo.customer_offer --stage result
python -m demo.cleanup
```

By default, the demo selects and prints an eligible ACTIVE RED customer and
sends a `RECHARGE_BONUS`. For a particular customer/type use `--customer ID`
and `--offer-type TYPE`. The result stage accepts `--outcome auto|accepted|expired`;
`auto` makes a repeatable decision from the type's observed acceptance rate.
Run cleanup to restore the original customer offers parquet.

The demo is honest: it adds one reversible treatment row, reports the saved
treatment-vs-control estimates and their 95% ranges, and does not change churn
probability or zone. In the 2026-09-27 analysis, overall acceptance was 13.91%;
recharge and spend differences were -3.29 (95% range -6.22 to -0.36) and
-3.99 (-5.55 to -2.43), while the churn difference was +0.00260
(-0.00006 to +0.00525), not a clear effect. For `RECHARGE_BONUS`, acceptance
was 38.49%; the churn difference was +0.00335 (-0.00193 to +0.00862), also
not a clear effect.

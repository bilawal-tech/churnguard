# Step 26: Customer silent demo

This is a **what-if** scenario: it silences usage rows only. Recharge and offer
inputs are not changed. The UI's daily table also shows zero usage and recharge
amounts on the selected silent dates; cleanup restores the original parquets.

## WSL: score the scenarios

After training the model, run:

```bash
python -m churn_model.train
python -m demo.customer_whatif
```

By default this chooses and prints an ACTIVE GREEN customer with at least 20
active days and a churn probability near the eligible-customer median. Override
the selection or steps with `--customer CUSTOMER_ID` and `--steps 0 3 7 14 21`.
Results are written to `data/demo/customer_whatif.json`.

## PowerShell: show a scenario and restore it

```powershell
python -m demo.customer_silent --customer CUSTOMER_ID --step 7
python -m demo.cleanup
```

Use a `--step` present in the what-if JSON. Cleanup restores the original
customer and tower parquet files; it does not change customer journey data.

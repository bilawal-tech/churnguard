# Step 25: Tower alert demo

Run `python -m demo.tower_down --tower T02011` (or omit `--tower` to select an eligible tower), then inspect the Alerts page. Have the team Acknowledge and Resolve the alert, run `python -m demo.tower_recover --tower T02011`, and finish with `python -m demo.cleanup`.

The Streamlit cache lasts five minutes. On the Towers page, press `C` or use **Rerun/Clear cache** to see updated tower status.

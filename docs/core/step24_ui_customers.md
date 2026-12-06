# Step 23B: Customer and analytics UI

The role-based Streamlit navigation adds Customers and Customer Detail for
retention and management, Churn and Offers analytics for those roles, plus a
management-only Overview and Teams page. Shared ranking, filtering, offer
uplift, and team-summary helpers live in `ui/data.py`; each page is under
`ui/views/`.

Customer zones are recalculated from scored ACTIVE customers' churn
probabilities, using the score date stored in `churn_scores.parquet`: the
highest 10% are RED, the next 20% AMBER, and the rest GREEN. Suspended,
churned, and unscored customers retain their status-based zones. Missing
outputs display “Data not available yet”.

Start the API in terminal 1:

```powershell
uvicorn backend.main:app --reload
```

Start Streamlit in terminal 2:

```powershell
streamlit run ui/app.py
```

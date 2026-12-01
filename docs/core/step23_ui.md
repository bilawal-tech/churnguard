# Step 23A: ChurnGuard UI

The Streamlit app is split into shared settings, an authenticated FastAPI client, cached parquet loaders and pure data helpers, plus role-based views for alerts, towers, and tower details. Tower datasets are produced by the existing tower-table pipeline; the API serves alert status and updates.

Set `API_BASE_URL` if the API is not at `http://127.0.0.1:8000`. Configure the backend environment, including `JWT_SECRET`, before starting it.

Terminal 1:

```powershell
uvicorn backend.main:app --reload
```

Terminal 2:

```powershell
streamlit run ui/app.py
```

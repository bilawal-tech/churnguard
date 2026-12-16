# Step 23A: ChurnGuard UI

The Streamlit app is split into shared settings, an authenticated FastAPI client, cached parquet loaders and pure data helpers, plus role-based views for alerts, towers, and tower details. Tower datasets are produced by the existing tower-table pipeline; the API serves alert status and updates.

Set `API_BASE_URL` if the API is not at `http://127.0.0.1:8000`. Configure the backend environment, including `JWT_SECRET`, before starting it.

## Theme

The light/dark palettes live in `.streamlit/config.toml` and their matching constants in `ui/settings.py` (keep both in sync). Light mode uses page `#F6F1E6`, card `#E3DAC9`, and popup `#FBF8F1`; dark mode layers page `#0E1512`, card `#1E2B25`, and popup `#2A3830`. The bottle-green sidebar and vermillion primary color are unchanged. Plotly figures are styled centrally in `ui/views/_components.py` with transparent plot/paper backgrounds and theme-aware text and gridlines; chart, dataframe, and form containers use the secondary background as their card surface.

Terminal 1:

```powershell
uvicorn backend.main:app --reload
```

Terminal 2:

```powershell
streamlit run ui/app.py
```

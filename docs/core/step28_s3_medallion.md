# Step 28: Upload medallion Parquet to S3

In Windows PowerShell, inspect the upload first, then confirm it:

```powershell
python -m ingestion.medallion_uploader --dry-run
python -m ingestion.medallion_uploader --yes
```

The S3 layout is `raw/` (existing Bronze), `cleansed/` (Silver),
`curated/` (Gold), `models/`, and `ui/`. Local `event_date=...` and other
partition paths are preserved. Use `--layer silver|gold|models|ui|all` to
limit an upload.

This uploader copies local layer files, including model and UI artifacts; Spark
still reads local data. Reading from S3 with `s3a://` requires separate
configuration and is future work.

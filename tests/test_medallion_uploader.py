from __future__ import annotations

from pathlib import Path

from botocore.exceptions import ClientError

from ingestion.medallion_uploader import build_upload_plan, main


class FakeS3Client:
    def __init__(self, objects=None, fail_upload=False):
        self.objects = dict(objects or {})
        self.fail_upload = fail_upload
        self.head_calls = []
        self.upload_calls = []

    def head_object(self, *, Bucket, Key):
        self.head_calls.append((Bucket, Key))
        if Key not in self.objects:
            raise ClientError(
                {
                    "Error": {"Code": "404", "Message": "Not found"},
                    "ResponseMetadata": {"HTTPStatusCode": 404},
                },
                "HeadObject",
            )
        return {"ContentLength": len(self.objects[Key])}

    def upload_file(self, filename, bucket, key):
        self.upload_calls.append((bucket, key))
        if self.fail_upload:
            raise ClientError(
                {
                    "Error": {"Code": "AccessDenied", "Message": "Denied"},
                    "ResponseMetadata": {"HTTPStatusCode": 403},
                },
                "UploadFile",
            )
        self.objects[key] = Path(filename).read_bytes()


def _write_config(tmp_path: Path) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(
        "s3:\n  bucket: test-bucket\n  region: test-region\n  prefix: raw\n",
        encoding="utf-8",
    )
    return path


def _make_data_root(tmp_path: Path) -> Path:
    data_root = tmp_path / "data"
    files = {
        "silver/fact_usage/event_date=2026-09-27/part-0.parquet": b"silver",
        "silver/_SUCCESS": b"",
        "silver/part-0.parquet.crc": b"checksum",
        "gold/churn_features/cutoff_date=2026-07-28/part-0.parquet": b"gold",
        "models/churn_model.joblib": b"model",
        "ui/customer_offers.parquet": b"ui",
        "ui/_demo_backup/customer_offers.parquet": b"backup",
        "ui/.env": b"secret",
        "ui/_tmp_partial.parquet": b"partial",
        "ui/_tmp_cache/part-0.parquet": b"partial",
    }
    for relative_path, payload in files.items():
        path = data_root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
    return data_root


def test_upload_plan_maps_layers_and_skips_excluded_paths(tmp_path):
    data_root = _make_data_root(tmp_path)

    plan = build_upload_plan(data_root)

    assert {item.key for item in plan} == {
        "cleansed/fact_usage/event_date=2026-09-27/part-0.parquet",
        "cleansed/_SUCCESS",
        "curated/churn_features/cutoff_date=2026-07-28/part-0.parquet",
        "models/churn_model.joblib",
        "ui/customer_offers.parquet",
    }
    assert all(not item.key.startswith("raw/") for item in plan)


def test_dry_run_lists_files_without_s3_calls(tmp_path, capsys):
    data_root = _make_data_root(tmp_path)
    client = FakeS3Client()

    result = main(
        [
            "--dry-run",
            "--data-root",
            str(data_root),
            "--config",
            str(_write_config(tmp_path)),
        ],
        s3_client=client,
    )

    assert result == 0
    assert client.head_calls == []
    assert client.upload_calls == []
    output = capsys.readouterr().out
    assert "Local files: 5" in output
    assert "cleansed/fact_usage/event_date=2026-09-27/part-0.parquet" in output
    assert "Dry run: no files uploaded." in output


def test_upload_requires_yes_flag(tmp_path, capsys):
    data_root = _make_data_root(tmp_path)
    client = FakeS3Client()

    result = main(
        [
            "--data-root",
            str(data_root),
            "--config",
            str(_write_config(tmp_path)),
        ],
        s3_client=client,
    )

    assert result == 0
    assert client.head_calls == []
    assert client.upload_calls == []
    assert "pass --yes to upload" in capsys.readouterr().out


def test_yes_skips_same_size_uploads_different_sizes_and_never_uses_raw_keys(
    tmp_path, capsys
):
    data_root = tmp_path / "data"
    path = data_root / "silver" / "part-0.parquet"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"new")
    client = FakeS3Client({"cleansed/part-0.parquet": b"older"})

    result = main(
        [
            "--layer",
            "silver",
            "--yes",
            "--data-root",
            str(data_root),
            "--config",
            str(_write_config(tmp_path)),
        ],
        s3_client=client,
    )

    assert result == 0
    assert client.upload_calls == [("test-bucket", "cleansed/part-0.parquet")]
    assert client.objects["cleansed/part-0.parquet"] == b"new"
    assert all(not key.startswith("raw/") for _, key in client.head_calls)
    assert all(not key.startswith("raw/") for _, key in client.upload_calls)
    assert "Summary: uploaded=1, skipped=0, failed=0" in capsys.readouterr().out


def test_upload_skips_existing_object_with_same_size(tmp_path, capsys):
    data_root = tmp_path / "data"
    path = data_root / "gold" / "part-0.parquet"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"same")
    client = FakeS3Client({"curated/part-0.parquet": b"also"})

    result = main(
        [
            "--layer",
            "gold",
            "--yes",
            "--data-root",
            str(data_root),
            "--config",
            str(_write_config(tmp_path)),
        ],
        s3_client=client,
    )

    assert result == 0
    assert client.upload_calls == []
    assert "Summary: uploaded=0, skipped=1, failed=0" in capsys.readouterr().out


def test_upload_failure_returns_nonzero_and_reports_failure(tmp_path, capsys):
    data_root = tmp_path / "data"
    path = data_root / "ui" / "customers.parquet"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"table")
    client = FakeS3Client(fail_upload=True)

    result = main(
        [
            "--layer",
            "ui",
            "--yes",
            "--data-root",
            str(data_root),
            "--config",
            str(_write_config(tmp_path)),
        ],
        s3_client=client,
    )

    assert result == 1
    output = capsys.readouterr().out
    assert "Failed: ui/customers.parquet: " in output
    assert "Summary: uploaded=0, skipped=0, failed=1" in output

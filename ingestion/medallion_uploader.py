"""Upload local Silver, Gold, model and UI Parquet files to S3."""
from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import BotoCoreError, ClientError

from ingestion.settings import IngestionSettings
from ingestion.settings import load_settings as load_ingestion_settings

DEFAULT_CONFIG = "config/config.yaml"
DEFAULT_DATA_ROOT = Path("data")
MEBIBYTE = 1024 * 1024
LAYER_PREFIXES = {
    "silver": "cleansed",
    "gold": "curated",
    "models": "models",
    "ui": "ui",
}


@dataclass(frozen=True)
class UploadFile:
    layer: str
    path: Path
    key: str
    size: int


def _excluded_name(name: str) -> bool:
    return name == ".env" or name.startswith("_tmp_")


def build_upload_plan(
    data_root: str | Path = DEFAULT_DATA_ROOT,
    layer: str = "all",
) -> list[UploadFile]:
    data_root = Path(data_root)
    if layer != "all" and layer not in LAYER_PREFIXES:
        raise ValueError(f"Unknown layer: {layer}")
    selected_layers = tuple(LAYER_PREFIXES) if layer == "all" else (layer,)
    plan = []
    for selected_layer in selected_layers:
        source_dir = data_root / selected_layer
        if not source_dir.is_dir():
            continue
        for current_dir, directories, filenames in os.walk(source_dir):
            current_path = Path(current_dir)
            relative_dir = current_path.relative_to(source_dir)
            directories[:] = sorted(
                name
                for name in directories
                if not _excluded_name(name)
                and not (
                    selected_layer == "ui"
                    and relative_dir == Path(".")
                    and name == "_demo_backup"
                )
            )
            for filename in sorted(filenames):
                if _excluded_name(filename) or filename.endswith(".crc"):
                    continue
                path = current_path / filename
                relative_path = path.relative_to(source_dir).as_posix()
                key = f"{LAYER_PREFIXES[selected_layer]}/{relative_path}"
                plan.append(
                    UploadFile(
                        layer=selected_layer,
                        path=path,
                        key=key,
                        size=path.stat().st_size,
                    )
                )
    return plan


def _size_mb(size: int) -> float:
    return size / MEBIBYTE


def _print_local_summary(plan: list[UploadFile]) -> None:
    total_size = sum(item.size for item in plan)
    print(f"Local files: {len(plan)}")
    print(f"Local size: {_size_mb(total_size):.2f} MB")


def _print_final_summary(
    plan: list[UploadFile],
    uploaded: int,
    skipped: int,
    failed: int,
) -> None:
    total_size = sum(item.size for item in plan)
    print(
        f"Summary: uploaded={uploaded}, skipped={skipped}, failed={failed}, "
        f"total_files={len(plan)}, total_size={_size_mb(total_size):.2f} MB"
    )


def _is_missing_object(error: ClientError) -> bool:
    response = error.response
    code = str(response.get("Error", {}).get("Code", ""))
    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in {"404", "NoSuchKey", "NotFound"} or status == 404


def upload_files(
    settings: IngestionSettings,
    plan: list[UploadFile],
    s3_client: Any | None = None,
) -> dict[str, int]:
    client = (
        s3_client
        if s3_client is not None
        else boto3.client("s3", region_name=settings.s3_region)
    )
    uploaded = 0
    skipped = 0
    failed = 0
    for item in plan:
        try:
            try:
                existing = client.head_object(
                    Bucket=settings.s3_bucket,
                    Key=item.key,
                )
            except ClientError as error:
                if not _is_missing_object(error):
                    raise
                existing = None

            if existing is not None and existing.get("ContentLength") == item.size:
                skipped += 1
                print(f"Skipped (same size): {item.key}")
                continue
            client.upload_file(
                str(item.path),
                settings.s3_bucket,
                item.key,
            )
            uploaded += 1
            print(f"Uploaded: {item.key}")
        except (BotoCoreError, ClientError, OSError, S3UploadFailedError) as error:
            failed += 1
            print(f"Failed: {item.key}: {error}")
    return {"uploaded": uploaded, "skipped": skipped, "failed": failed}


def main(argv: list[str] | None = None, s3_client: Any | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--layer",
        choices=(*LAYER_PREFIXES, "all"),
        default="all",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--yes", action="store_true")
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--data-root", type=Path, default=DEFAULT_DATA_ROOT)
    args = parser.parse_args(argv)

    plan = build_upload_plan(args.data_root, args.layer)
    _print_local_summary(plan)
    settings = load_ingestion_settings(args.config)

    if args.dry_run:
        for item in plan:
            print(
                f"{item.path} -> s3://{settings.s3_bucket}/{item.key} "
                f"({item.size} bytes)"
            )
        print("Dry run: no files uploaded.")
        _print_final_summary(plan, uploaded=0, skipped=0, failed=0)
        return 0

    if not args.yes:
        print("Upload not started; pass --yes to upload.")
        _print_final_summary(plan, uploaded=0, skipped=0, failed=0)
        return 0

    summary = upload_files(settings, plan, s3_client=s3_client)
    _print_final_summary(plan, **summary)
    return 1 if summary["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())

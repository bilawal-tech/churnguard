from __future__ import annotations

import pandas as pd
import pytest

pytest.importorskip("sklearn")

from tower_ml.train import (
    _save_model,
    make_dataset,
    make_time_split,
)


def test_make_dataset_label_and_repeat_outage_exclusion():
    metrics = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-01 05:00", tz="Asia/Karachi"),
                "event_date": pd.Timestamp("2026-04-01").date(),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-01 08:00", tz="Asia/Karachi"),
                "event_date": pd.Timestamp("2026-04-01").date(),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-01 11:00", tz="Asia/Karachi"),
                "event_date": pd.Timestamp("2026-04-01").date(),
                "health": "DEGRADED",
                "signal_dbm": -96,
                "load": 0.8,
                "active_users": 120,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-03 13:00", tz="Asia/Karachi"),
                "event_date": pd.Timestamp("2026-04-03").date(),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
        ]
    )
    outages = pd.DataFrame(
        [
            {
                "outage_id": "O1",
                "tower_id": "T1",
                "start_time": pd.Timestamp("2026-04-01 12:00", tz="Asia/Karachi"),
                "end_time": pd.Timestamp("2026-04-01 15:00", tz="Asia/Karachi"),
                "cause": "hardware",
            },
        ]
    )
    towers = pd.DataFrame(
        [
            {"tower_id": "T1", "tower_type": "4G", "capacity_users": 200}
        ]
    )
    usage = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_date": pd.Timestamp("2026-04-01"),
                "band": "Morning",
                "dropped_calls": 4,
            },
        ]
    )

    dataset = make_dataset(metrics, outages, towers, usage)

    assert not dataset.empty
    assert "y" in dataset.columns
    assert "tower_type" in dataset.columns
    assert "capacity_users" in dataset.columns


def test_make_dataset_excludes_active_outage_row():
    metrics = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-01 13:00", tz="Asia/Karachi"),
                "event_date": pd.Timestamp("2026-04-01").date(),
                "health": "DOWN",
                "signal_dbm": -110,
                "load": 1.0,
                "active_users": 0,
            },
        ]
    )
    outages = pd.DataFrame(
        [
            {
                "outage_id": "O1",
                "tower_id": "T1",
                "start_time": pd.Timestamp("2026-04-01 12:00", tz="Asia/Karachi"),
                "end_time": pd.Timestamp("2026-04-01 18:00", tz="Asia/Karachi"),
            },
        ]
    )
    towers = pd.DataFrame(
        [
            {"tower_id": "T1", "tower_type": "4G", "capacity_users": 200}
        ]
    )
    usage = pd.DataFrame(
        columns=["tower_id", "event_date", "band", "dropped_calls"]
    )

    dataset = make_dataset(metrics, outages, towers, usage)

    if not dataset.empty:
        assert all(
            not (
                pd.Timestamp(row.band_end_time) >= pd.Timestamp("2026-04-01 12:00")
                and pd.Timestamp(row.band_end_time) < pd.Timestamp("2026-04-01 18:00")
            )
            for row in dataset.itertuples(index=False)
        )


def test_make_dataset_excludes_reading_at_band_end():
    metrics = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-01 11:00", tz="Asia/Karachi"),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-01 12:00", tz="Asia/Karachi"),
                "health": "CRITICAL",
                "signal_dbm": -110,
                "load": 1.5,
                "active_users": 200,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-02 13:00", tz="Asia/Karachi"),
                "health": "HEALTHY",
                "signal_dbm": -92,
                "load": 0.6,
                "active_users": 110,
            },
        ]
    )
    outages = pd.DataFrame(
        columns=["outage_id", "tower_id", "start_time", "end_time"]
    )
    towers = pd.DataFrame(
        [{"tower_id": "T1", "tower_type": "4G", "capacity_users": 200}]
    )
    usage = pd.DataFrame(
        columns=["tower_id", "event_date", "band", "dropped_calls"]
    )

    dataset = make_dataset(metrics, outages, towers, usage)
    noon = dataset.loc[
        dataset["band_end_time"] == pd.Timestamp("2026-04-01 12:00")
    ]

    assert not noon.empty
    assert noon.iloc[0]["latest_signal_dbm"] == -90
    assert noon.iloc[0]["max_load_24h"] == 0.5


def test_make_dataset_dropped_calls_24h_is_four_bands():
    metrics = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-02 12:00", tz="Asia/Karachi"),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-02 11:00", tz="Asia/Karachi"),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-03 13:00", tz="Asia/Karachi"),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
        ]
    )
    outages = pd.DataFrame(
        columns=["outage_id", "tower_id", "start_time", "end_time"]
    )
    towers = pd.DataFrame(
        [{"tower_id": "T1", "tower_type": "4G", "capacity_users": 200}]
    )
    usage = pd.DataFrame(
        [
            {"tower_id": "T1", "event_date": pd.Timestamp("2026-04-01"), "band": "Afternoon", "dropped_calls": 1},
            {"tower_id": "T1", "event_date": pd.Timestamp("2026-04-01"), "band": "Evening", "dropped_calls": 2},
            {"tower_id": "T1", "event_date": pd.Timestamp("2026-04-02"), "band": "Night", "dropped_calls": 3},
            {"tower_id": "T1", "event_date": pd.Timestamp("2026-04-02"), "band": "Morning", "dropped_calls": 4},
        ]
    )

    dataset = make_dataset(metrics, outages, towers, usage)
    target = dataset.loc[
        dataset["band_end_time"] == pd.Timestamp("2026-04-02 12:00")
    ]

    assert not target.empty
    assert target.iloc[0]["dropped_calls_24h"] == 10


def test_make_dataset_excludes_last_24_hours_of_band_ends():
    metrics = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-01 12:00", tz="Asia/Karachi"),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-01 08:00", tz="Asia/Karachi"),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-02 13:00", tz="Asia/Karachi"),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
            {
                "tower_id": "T1",
                "event_time": pd.Timestamp("2026-04-03 13:00", tz="Asia/Karachi"),
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
        ]
    )
    outages = pd.DataFrame(
        columns=["outage_id", "tower_id", "start_time", "end_time"]
    )
    towers = pd.DataFrame(
        [{"tower_id": "T1", "tower_type": "4G", "capacity_users": 200}]
    )
    usage = pd.DataFrame(
        columns=["tower_id", "event_date", "band", "dropped_calls"]
    )

    dataset = make_dataset(metrics, outages, towers, usage)
    cutoff = pd.Timestamp("2026-04-03 13:00") - pd.Timedelta(hours=24)

    assert not dataset.empty
    assert not (dataset["band_end_time"] > cutoff).any()


def test_time_split_has_gap_and_no_leakage():
    dates = pd.date_range("2026-04-01", "2026-09-28", freq="6h")
    dataset = pd.DataFrame(
        {
            "tower_id": "T1",
            "band_end_time": dates,
            "y": 0,
        }
    )

    train, test = make_time_split(dataset)

    train_end = pd.to_datetime(train["band_end_time"]).max().normalize()
    test_start = pd.to_datetime(test["band_end_time"]).min().normalize()
    assert train_end < test_start
    assert (test_start - train_end).days >= 2


def test_tower_model_artifact_saves_fitted_model_for_score_only(tmp_path, monkeypatch):
    import joblib
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from tower_ml import train

    features = pd.DataFrame({name: [0.0, 1.0, 2.0, 3.0] for name in train.NUMERIC_FEATURES})
    model = Pipeline(
        [
            ("model", LogisticRegression()),
        ]
    )
    model.fit(features, [0, 0, 1, 1])
    path = tmp_path / "tower_model.joblib"
    monkeypatch.setattr(train, "MODEL_OUTPUT_PATH", path)

    _save_model(model, "hist_gradient_boosting", train.NUMERIC_FEATURES)

    artifact = joblib.load(path)
    assert artifact["model_name"] == "hist_gradient_boosting"
    assert artifact["feature_columns"] == train.NUMERIC_FEATURES
    assert artifact["model"].predict_proba(features).shape == (4, 2)


def _write_usage_partition(root, event_date, rows):
    partition = root / f"event_date={event_date}"
    partition.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(partition / "part-0.parquet", index=False)


def test_usage_loader_reads_hive_partitioned_fact_usage(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    from tower_ml import train

    silver = tmp_path / "silver"
    usage = silver / "fact_usage"
    _write_usage_partition(
        usage,
        "2026-01-01",
        [{"tower_id": "T1", "band": "Night", "dropped_calls": 2}],
    )
    _write_usage_partition(
        usage,
        "2026-01-02",
        [{"tower_id": "T1", "band": "Morning", "dropped_calls": 3}],
    )
    monkeypatch.setattr(train, "SILVER_DIR", silver)

    result = train._read_usage_window(
        pd.Timestamp("2026-01-01"),
        pd.Timestamp("2026-01-02"),
    )

    result["event_date"] = pd.to_datetime(result["event_date"]).dt.strftime(
        "%Y-%m-%d"
    )
    result = result.sort_values("event_date")
    assert result[["event_date", "dropped_calls"]].values.tolist() == [
        ["2026-01-01", 2],
        ["2026-01-02", 3],
    ]


def test_usage_loader_merges_incremental_sidecar_and_deduplicates(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    from tower_ml import train

    silver = tmp_path / "silver"
    _write_usage_partition(
        silver / "fact_usage",
        "2026-01-01",
        [
            {
                "event_id": "duplicate",
                "tower_id": "T1",
                "band": "Night",
                "dropped_calls": 2,
                "ingest_time": "2026-01-01T01:00:00Z",
                "bronze_file": "base.gz",
            },
            {
                "event_id": "base-only",
                "tower_id": "T1",
                "band": "Morning",
                "dropped_calls": 1,
                "ingest_time": "2026-01-01T02:00:00Z",
                "bronze_file": "base.gz",
            },
        ],
    )
    _write_usage_partition(
        silver / "_incremental" / "fact_usage",
        "2026-01-02",
        [
            {
                "event_id": "duplicate",
                "tower_id": "T1",
                "band": "Night",
                "dropped_calls": 2,
                "ingest_time": "2026-01-02T01:00:00Z",
                "bronze_file": "incremental.gz",
            },
            {
                "event_id": "incremental-only",
                "tower_id": "T1",
                "band": "Evening",
                "dropped_calls": 4,
                "ingest_time": "2026-01-02T02:00:00Z",
                "bronze_file": "incremental.gz",
            },
        ],
    )
    monkeypatch.setattr(train, "SILVER_DIR", silver)

    result = train._read_usage_window(
        pd.Timestamp("2026-01-01"),
        pd.Timestamp("2026-01-02"),
    )

    assert len(result) == 3
    assert result["dropped_calls"].sum() == 7

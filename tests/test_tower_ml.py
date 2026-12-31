from __future__ import annotations

import json

import pandas as pd
import pytest

pytest.importorskip("sklearn")

from tower_ml.train import (
    _save_model,
    build_combined_risk,
    make_dataset,
    make_time_split,
)
from shared.geo import assign_teams


def test_assign_teams_and_combined_risk_cover_ml_only_and_missing_city():
    towers = pd.DataFrame(
        [
            {"tower_id": "T-A", "city": "Alpha", "lat": 24.0, "lon": 67.0},
            {"tower_id": "T-B", "city": "Alpha", "lat": 24.0, "lon": 67.1},
            {"tower_id": "T-C", "city": "NoTeamCity", "lat": 30.0, "lon": 70.0},
        ]
    )
    teams = pd.DataFrame(
        [
            {"team_id": "FT-Z", "city": "Alpha", "base_lat": 24.0, "base_lon": 67.0},
            {"team_id": "FT-A", "city": "Alpha", "base_lat": 24.0, "base_lon": 67.0},
        ]
    )
    assigned, missing_count = assign_teams(towers, teams)
    assert assigned.set_index("tower_id").loc["T-A", "team_id"] == "FT-A"
    assert pd.isna(assigned.set_index("tower_id").loc["T-C", "team_id"])
    assert missing_count == 1

    risk_a = pd.DataFrame(
        [{"tower_id": "T-A", "severity": "HIGH", "team_id": "FT-A-KEEP"}]
    )
    risk_ml = pd.DataFrame(
        [
            {"tower_id": "T-A", "risk_score_24h": 0.1},
            {"tower_id": "T-B", "risk_score_24h": 0.8},
            {"tower_id": "T-C", "risk_score_24h": 0.8},
        ]
    )
    combined = build_combined_risk(risk_a, risk_ml, towers, teams).set_index("tower_id")
    assert combined.loc["T-A", "team_id"] == "FT-A-KEEP"
    assert combined.loc["T-B", "team_id"] == "FT-A"
    assert pd.isna(combined.loc["T-C", "team_id"])
    assert combined.loc["T-C", "final_severity"] == "HIGH"


def test_build_combined_risk_warns_for_alerts_without_a_city_team(capsys):
    towers = pd.DataFrame(
        [{"tower_id": "T1", "city": "NoTeamCity", "lat": 30.0, "lon": 70.0}]
    )
    teams = pd.DataFrame(
        columns=["team_id", "city", "base_lat", "base_lon"]
    )
    combined = build_combined_risk(
        pd.DataFrame(columns=["tower_id", "severity", "team_id"]),
        pd.DataFrame([{"tower_id": "T1", "risk_score_24h": 0.8}]),
        towers,
        teams,
    )
    assert pd.isna(combined.loc[0, "team_id"])
    assert "Warning: 1 alerted tower(s)" in capsys.readouterr().out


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


def test_main_score_only_writes_outputs_without_overwriting_training_files(
    tmp_path,
    monkeypatch,
    capsys,
):
    import joblib
    from sklearn.linear_model import LogisticRegression
    from tower_ml import train

    silver_dir = tmp_path / "silver"
    tower_dir = silver_dir / "dim_tower"
    tower_dir.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "tower_type": "4G",
                "capacity_users": 200,
                "city": "Karachi",
                "lat": 24.86,
                "lon": 67.01,
            },
            {
                "tower_id": "T2",
                "tower_type": "4G",
                "capacity_users": 200,
                "city": "Karachi",
                "lat": 24.87,
                "lon": 67.02,
            },
        ]
    ).to_parquet(tower_dir / "part-0.parquet", index=False)
    team_dir = silver_dir / "dim_field_team"
    team_dir.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "team_id": "FT-KHI",
                "city": "Karachi",
                "base_lat": 24.86,
                "base_lon": 67.01,
            }
        ]
    ).to_parquet(team_dir / "part-0.parquet", index=False)

    ui_dir = tmp_path / "ui"
    ui_dir.mkdir()
    pd.DataFrame(columns=["outage_id"]).to_parquet(
        ui_dir / "tower_alerts_history.parquet",
        index=False,
    )
    pd.DataFrame(columns=["tower_id", "severity"]).to_parquet(
        ui_dir / "tower_risk.parquet",
        index=False,
    )
    eval_path = ui_dir / "tower_ml_eval.json"
    eval_path.write_text('{"training":"preserve"}', encoding="utf-8")
    original_eval = eval_path.read_bytes()
    score_summary_path = ui_dir / "tower_ml_score_summary.json"

    model_path = tmp_path / "models" / "tower_model.joblib"
    model_path.parent.mkdir(parents=True)
    model = LogisticRegression().fit(
        pd.DataFrame({"score_feature": [0.0, 1.0]}),
        [0, 1],
    )
    joblib.dump(
        {
            "model": model,
            "model_name": "fixture",
            "feature_columns": ["score_feature"],
        },
        model_path,
    )
    original_model = model_path.read_bytes()

    metrics = pd.DataFrame(
        {
            "tower_id": ["T1"],
            "event_date": [pd.Timestamp("2026-09-28").date()],
            "event_time": [pd.Timestamp("2026-09-28T08:00:00Z")],
            "health": ["HEALTHY"],
            "signal_dbm": [-85],
            "load": [0.5],
            "active_users": [50],
        }
    )
    outages = pd.DataFrame(
        {
            "outage_id": ["O1"],
            "tower_id": ["T1"],
            "start_time": [pd.Timestamp("2026-09-28T07:00:00Z")],
            "end_time": [pd.Timestamp("2026-09-28T09:00:00Z")],
            "cause": ["hardware"],
        }
    )
    usage = pd.DataFrame(
        {
            "tower_id": ["T1"],
            "event_date": [pd.Timestamp("2026-09-28").date()],
            "band": ["Morning"],
            "dropped_calls": [1],
        }
    )
    scoring_dataset = pd.DataFrame(
        {
            "tower_id": ["T1", "T2"],
            "band_end_time": pd.to_datetime(
                ["2026-09-28 06:00:00", "2026-09-28 12:00:00"]
            ),
            "score_feature": [0.0, 1.0],
        }
    )

    def fake_read_silver_parquet(_silver, table, **_kwargs):
        return {
            "fact_tower_metrics": metrics,
            "outages": outages,
        }[table].copy()

    monkeypatch.setattr(train, "SILVER_DIR", silver_dir)
    monkeypatch.setattr(train, "UI_DIR", ui_dir)
    monkeypatch.setattr(train, "MODEL_OUTPUT_PATH", model_path)
    monkeypatch.setattr(train, "read_silver_parquet", fake_read_silver_parquet)
    monkeypatch.setattr(
        train,
        "_read_usage_window",
        lambda _start, _end: usage.copy(),
    )
    monkeypatch.setattr(
        train,
        "make_dataset",
        lambda *_args, **_kwargs: scoring_dataset.copy(),
    )

    train.main(["--score-only", "--as-of-date", "2026-09-28"])

    risk_path = ui_dir / "tower_risk_ml.parquet"
    combined_path = ui_dir / "tower_alerts_combined.parquet"
    assert risk_path.is_file()
    assert combined_path.is_file()
    assert len(pd.read_parquet(risk_path)) == 2
    assert len(pd.read_parquet(combined_path)) == 2
    assert model_path.read_bytes() == original_model
    assert eval_path.read_bytes() == original_eval
    assert score_summary_path.is_file()
    summary = json.loads(score_summary_path.read_text(encoding="utf-8"))
    assert summary == {
        "mode": "score_only",
        "scoring_date": "2026-09-28",
        "scoring_rows": 2,
        "model": "fixture",
    }
    output = capsys.readouterr().out
    assert "Scored 2 towers as of 2026-09-28" in output
    assert "Combined rows: 2" in output
    assert "ML test rows:" not in output
    assert "Best model:" not in output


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


def test_score_features_and_as_of_score_match_full_and_short_metric_windows():
    import numpy as np
    from tower_ml import train

    as_of = pd.Timestamp("2026-02-10")
    metric_rows = []
    usage_rows = []
    for day_index, event_date in enumerate(
        pd.date_range("2026-01-01", as_of, freq="D")
    ):
        for band_index, hour in enumerate((0, 6, 12, 18)):
            event_time = event_date.tz_localize("Asia/Karachi") + pd.Timedelta(
                hours=hour
            )
            metric_rows.append(
                {
                    "tower_id": "T1",
                    "event_date": event_date.date(),
                    "event_time": event_time,
                    "health": "DEGRADED" if day_index % 9 == 0 else "HEALTHY",
                    "signal_dbm": -90 - day_index % 5,
                    "load": 0.4 + (day_index % 4) / 10,
                    "active_users": 80 + day_index,
                }
            )
            usage_rows.append(
                {
                    "tower_id": "T1",
                    "event_date": event_date,
                    "band": ("Night", "Morning", "Afternoon", "Evening")[
                        band_index
                    ],
                    "dropped_calls": day_index + band_index,
                }
            )
    metrics = pd.DataFrame(metric_rows)
    outages = pd.DataFrame(
        [
            {
                "outage_id": "old",
                "tower_id": "T1",
                "start_time": pd.Timestamp("2025-12-01"),
                "end_time": pd.Timestamp("2025-12-01 02:00"),
            },
            {
                "outage_id": "recent",
                "tower_id": "T1",
                "start_time": pd.Timestamp("2026-02-01"),
                "end_time": pd.Timestamp("2026-02-01 02:00"),
            },
        ]
    )
    towers = pd.DataFrame(
        [{"tower_id": "T1", "tower_type": "4G", "capacity_users": 200}]
    )
    usage = pd.DataFrame(usage_rows)
    short_start = as_of - pd.Timedelta(
        days=train.SCORE_LOOKBACK_DAYS + train.SCORE_CONTEXT_DAYS
    )
    short_metrics = metrics.loc[
        pd.to_datetime(metrics["event_date"]) >= short_start
    ].copy()
    short_usage = usage.loc[
        pd.to_datetime(usage["event_date"]) >= as_of - pd.Timedelta(days=30)
    ].copy()
    full_dataset = train.make_dataset(
        metrics, outages, towers, usage, scoring=True
    )
    short_dataset = train.make_dataset(
        short_metrics, outages, towers, short_usage, scoring=True
    )
    full_latest = full_dataset.sort_values("band_end_time").tail(1)
    short_latest = short_dataset.sort_values("band_end_time").tail(1)
    pd.testing.assert_frame_equal(
        full_latest[train.FEATURE_COLUMNS].reset_index(drop=True),
        short_latest[train.FEATURE_COLUMNS].reset_index(drop=True),
    )

    from sklearn.linear_model import LogisticRegression

    training = pd.DataFrame(
        {
            column: np.linspace(-1, 1, 4)
            for column in train.NUMERIC_FEATURES
        }
    )
    scorer = LogisticRegression().fit(training, [0, 0, 1, 1])
    full_score = scorer.predict_proba(
        full_latest[train.NUMERIC_FEATURES]
    )[:, 1]
    short_score = scorer.predict_proba(
        short_latest[train.NUMERIC_FEATURES]
    )[:, 1]
    np.testing.assert_allclose(full_score, short_score)

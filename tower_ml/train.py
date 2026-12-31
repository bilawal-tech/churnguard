from __future__ import annotations

import argparse
from datetime import date, datetime, time as datetime_time, timedelta
import joblib
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import precision_recall_curve, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.ensemble import HistGradientBoostingClassifier

from live.atomic import write_json_atomic, write_parquet_atomic
from live.io import read_silver_parquet
from shared.geo import assign_teams

SILVER_DIR = Path("data/silver")
UI_DIR = Path("data/ui")
MODEL_OUTPUT_PATH = Path("data/models/tower_model.joblib")

TRAIN_DAYS = 120
TEST_DAYS = 60
SPLIT_GAP_DAYS = 1
OUTAGE_WINDOW_HOURS = 24
SCORE_LOOKBACK_DAYS = 30
SCORE_CONTEXT_DAYS = 1
FEATURE_COLUMNS = [
    "latest_signal_dbm",
    "signal_slope_db_per_day",
    "degraded_hours_24h",
    "degraded_hours_7d",
    "max_load_24h",
    "dropped_calls_24h",
    "hours_since_outage",
    "outage_count_30d",
    "tower_type",
    "capacity_users",
    "active_users_avg_24h",
]
NUMERIC_FEATURES = [
    column for column in FEATURE_COLUMNS if column != "tower_type"
]
MODEL_PARAMS = {
    "class_weight": "balanced",
    "max_depth": 3,
    "learning_rate": 0.05,
    "max_iter": 200,
    "random_state": 42,
}


def _require_columns(frame: pd.DataFrame, columns: Iterable[str], name: str) -> None:
    missing = set(columns).difference(frame.columns)
    if missing:
        raise ValueError(f"{name} is missing required columns: {sorted(missing)}")


def _pkt(value) -> pd.Timestamp:
    timestamp = pd.to_datetime(value)
    if getattr(timestamp, "tzinfo", None) is not None:
        timestamp = timestamp.tz_convert("Asia/Karachi").tz_localize(None)
    return pd.Timestamp(timestamp).round("min")


def time_split(dataset: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    _require_columns(dataset, {"band_end_time"}, "dataset")
    dates = pd.to_datetime(dataset["band_end_time"]).dt.normalize()
    min_date = dates.min()
    max_date = dates.max()
    train_end = min_date + pd.Timedelta(days=TRAIN_DAYS - 1)
    test_start = max_date - pd.Timedelta(days=TEST_DAYS - 1)
    test_start = max(test_start, train_end + pd.Timedelta(days=SPLIT_GAP_DAYS + 1))
    train = dataset.loc[dates <= train_end].copy()
    test = dataset.loc[dates >= test_start].copy()
    return train, test


def make_time_split(dataset: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    return time_split(dataset)


def make_dataset(
    metrics: pd.DataFrame,
    outages: pd.DataFrame,
    towers: pd.DataFrame,
    usage: pd.DataFrame,
    scoring: bool = False,
) -> pd.DataFrame:
    _require_columns(
        metrics,
        ["tower_id", "event_time", "health", "signal_dbm", "load", "active_users"],
        "fact_tower_metrics",
    )
    _require_columns(
        outages,
        ["outage_id", "tower_id", "start_time", "end_time"],
        "outages",
    )
    _require_columns(
        towers,
        ["tower_id", "tower_type", "capacity_users"],
        "dim_tower",
    )
    _require_columns(
        usage,
        ["tower_id", "event_date", "band", "dropped_calls"],
        "fact_usage",
    )

    metrics = metrics.copy()
    metrics["event_time"] = pd.to_datetime(metrics["event_time"], utc=True)
    metrics["event_time"] = metrics["event_time"].dt.tz_convert("Asia/Karachi").dt.tz_localize(None)
    metrics = metrics.sort_values(["tower_id", "event_time"])

    outages = outages.copy()
    outages["start_time"] = outages["start_time"].apply(_pkt)
    outages["end_time"] = outages["end_time"].apply(_pkt)

    usage = usage.copy()
    usage["event_date"] = pd.to_datetime(usage["event_date"]).dt.normalize()
    usage["dropped_calls"] = pd.to_numeric(usage["dropped_calls"], errors="coerce").fillna(0)

    tower_info = towers.drop_duplicates("tower_id").set_index("tower_id")
    if metrics.empty:
        return pd.DataFrame(
            columns=["tower_id", "band_end_time", "y", *FEATURE_COLUMNS]
        )

    data_end = metrics["event_time"].max()
    global_start = metrics["event_time"].min().floor("6h")
    global_end = metrics["event_time"].max().ceil("6h")
    band_ends = pd.date_range(global_start, global_end, freq="6h")
    usage_by_band = (
        usage.groupby(["tower_id", "event_date", "band"], as_index=False)["dropped_calls"].sum()
    )
    band_offset_hours = {
        "Night": 6,
        "Morning": 12,
        "Afternoon": 18,
        "Evening": 24,
    }
    usage_by_band["band_end_time"] = [
        pd.Timestamp(row.event_date).normalize()
        + pd.Timedelta(hours=band_offset_hours.get(str(row.band), 0))
        for row in usage_by_band.itertuples(index=False)
    ]
    dropped_24h_lookup: dict[tuple[object, pd.Timestamp], float] = {}
    for tower_id, tower_usage in usage_by_band.groupby("tower_id", sort=False):
        tower_usage = tower_usage.sort_values("band_end_time")
        rolling = tower_usage["dropped_calls"].rolling(window=4, min_periods=1).sum()
        for band_end, dropped in zip(
            tower_usage["band_end_time"],
            rolling,
        ):
            dropped_24h_lookup[(tower_id, pd.Timestamp(band_end))] = float(dropped)

    rows: list[dict] = []
    for tower_id in sorted(metrics["tower_id"].drop_duplicates()):
        tower_metrics = metrics.loc[metrics["tower_id"] == tower_id]
        tower_metrics = tower_metrics.sort_values("event_time").reset_index(drop=True)
        metric_times = pd.DatetimeIndex(tower_metrics["event_time"])
        tower_outages = outages.loc[outages["tower_id"] == tower_id]
        tower_outages = tower_outages.sort_values("start_time").reset_index(drop=True)
        outage_starts = pd.DatetimeIndex(tower_outages["start_time"])
        outage_ends = tower_outages["end_time"].tolist()
        active_band_ends: set[pd.Timestamp] = set()
        if len(tower_outages):
            for outage_start, outage_end in zip(outage_starts, outage_ends):
                first_index = int(band_ends.searchsorted(
                    pd.Timestamp(outage_start),
                    side="left",
                ))
                if pd.isna(outage_end):
                    last_index = len(band_ends)
                else:
                    last_index = int(band_ends.searchsorted(
                        pd.Timestamp(outage_end),
                        side="left",
                    ))
                active_band_ends.update(
                    pd.Timestamp(value)
                    for value in band_ends[first_index:last_index]
                )
        tower_meta = tower_info.loc[tower_id] if tower_id in tower_info.index else None

        for band_end in band_ends:
            band_end = pd.Timestamp(band_end)
            if (
                not scoring
                and band_end + pd.Timedelta(hours=OUTAGE_WINDOW_HOURS) > data_end
            ):
                continue
            if not scoring and band_end in active_band_ends:
                continue

            if len(outage_starts):
                lower = int(outage_starts.searchsorted(
                    band_end,
                    side="right",
                ))
                upper = int(outage_starts.searchsorted(
                    band_end + pd.Timedelta(hours=OUTAGE_WINDOW_HOURS),
                    side="right",
                ))
                upcoming_count = upper - lower
            else:
                upcoming_count = 0
            label = 0 if scoring else int(upcoming_count > 0)

            end_index = int(metric_times.searchsorted(band_end, side="left"))
            through = tower_metrics.iloc[:end_index]
            if through.empty:
                continue
            latest = through.iloc[-1]
            start_24 = band_end - pd.Timedelta(hours=24)
            start_7d = band_end - pd.Timedelta(days=7)
            start_30d = band_end - pd.Timedelta(days=30)

            start_24_index = int(metric_times.searchsorted(
                start_24,
                side="right",
            ))
            metrics_24 = tower_metrics.iloc[start_24_index:end_index]

            def degraded_hours(start: pd.Timestamp) -> float:
                if end_index == 0:
                    return 0.0
                start_index = int(metric_times.searchsorted(
                    start,
                    side="left",
                ))
                window_start = max(start_index - 1, 0)
                total = 0.0
                for index in range(window_start, end_index):
                    observed_at = pd.Timestamp(metric_times[index])
                    health = tower_metrics.iloc[index]["health"]
                    next_at = (
                        pd.Timestamp(metric_times[index + 1])
                        if index + 1 < end_index
                        else band_end
                    )
                    interval_start = max(observed_at, start)
                    interval_end = min(next_at, band_end)
                    if (
                        interval_end > interval_start
                        and str(health).upper() in ("DEGRADED", "CRITICAL")
                    ):
                        total += (
                            interval_end - interval_start
                        ).total_seconds() / 3600.0
                return float(total)

            degraded_24 = degraded_hours(start_24)
            degraded_7d = degraded_hours(start_7d)
            max_load = (
                float(metrics_24["load"].max())
                if not metrics_24.empty
                else float(latest["load"])
            )
            active_users_avg = (
                float(metrics_24["active_users"].mean())
                if not metrics_24.empty
                else float(latest["active_users"])
            )

            prior_index = int(outage_starts.searchsorted(
                band_end,
                side="right",
            ))
            if prior_index == 0:
                hours_since_outage = 999.0
            else:
                hours_since_outage = float(
                    (
                        band_end - pd.Timestamp(outage_starts[prior_index - 1])
                    ).total_seconds()
                    / 3600.0
                )
            outage_start_30d = int(outage_starts.searchsorted(
                start_30d,
                side="right",
            ))
            outage_count_30d = prior_index - outage_start_30d

            dropped_calls = dropped_24h_lookup.get(
                (tower_id, pd.Timestamp(band_end)),
                0.0,
            )

            reference_time = band_end - pd.Timedelta(days=3)
            reference_index = int(metric_times.searchsorted(
                reference_time,
                side="right",
            )) - 1
            if through.iloc[-1]["signal_dbm"] is None or through.iloc[-1]["signal_dbm"] != through.iloc[-1]["signal_dbm"]:
                latest_signal = np.nan
            else:
                latest_signal = float(through.iloc[-1]["signal_dbm"])
            if reference_index < 0:
                signal_slope = 0.0
            else:
                reference = tower_metrics.iloc[reference_index]
                ref_signal = float(reference["signal_dbm"])
                elapsed_days = max(
                    (band_end - pd.Timestamp(reference["event_time"])).total_seconds()
                    / 86400.0,
                    1.0,
                )
                signal_slope = (
                    (latest_signal - ref_signal) / elapsed_days
                    if pd.notna(latest_signal)
                    else 0.0
                )

            rows.append(
                {
                    "tower_id": tower_id,
                    "band_end_time": band_end,
                    "y": label,
                    "latest_signal_dbm": latest_signal,
                    "signal_slope_db_per_day": signal_slope,
                    "degraded_hours_24h": degraded_24,
                    "degraded_hours_7d": degraded_7d,
                    "max_load_24h": max_load,
                    "dropped_calls_24h": dropped_calls,
                    "hours_since_outage": hours_since_outage,
                    "outage_count_30d": outage_count_30d,
                    "tower_type": (
                        tower_meta["tower_type"]
                        if tower_meta is not None
                        and "tower_type" in tower_meta.index
                        else None
                    ),
                    "capacity_users": (
                        float(tower_meta["capacity_users"])
                        if tower_meta is not None
                        and "capacity_users" in tower_meta.index
                        else np.nan
                    ),
                    "active_users_avg_24h": active_users_avg,
                }
            )
    if not rows:
        empty = pd.DataFrame(
            columns=["tower_id", "band_end_time", "y", *FEATURE_COLUMNS]
        )
        empty["band_end_time"] = pd.to_datetime(
            empty["band_end_time"],
        )
        return empty
    return pd.DataFrame(rows)


def train_and_score(
    train: pd.DataFrame,
    test: pd.DataFrame,
) -> tuple[object, str, np.ndarray, np.ndarray]:
    if train.empty or test.empty:
        raise ValueError("Train/test datasets cannot be empty")
    train_y = train["y"].astype(int)
    test_y = test["y"].astype(int)
    if train_y.nunique() < 2:
        raise ValueError("Training data needs both positive and negative labels")

    hgb_numeric = NUMERIC_FEATURES
    hgb = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("model", HistGradientBoostingClassifier(**MODEL_PARAMS)),
        ]
    )
    hgb.fit(train[hgb_numeric], train_y)
    hgb_scores = hgb.predict_proba(test[hgb_numeric])[:, 1]

    preprocessor = ColumnTransformer(
        [
            (
                "numeric",
                Pipeline(
                    [
                        ("imputer", SimpleImputer(strategy="median")),
                        ("scale", StandardScaler()),
                    ]
                ),
                NUMERIC_FEATURES,
            ),
            (
                "tower_type",
                Pipeline(
                    [
                        ("imputer", SimpleImputer(strategy="most_frequent")),
                        ("onehot", OneHotEncoder(handle_unknown="ignore")),
                    ]
                ),
                ["tower_type"],
            ),
        ]
    )
    logistic = Pipeline(
        [
            ("preprocessor", preprocessor),
            (
                "model",
                LogisticRegression(
                    class_weight="balanced",
                    max_iter=500,
                    random_state=42,
                ),
            ),
        ]
    )
    logistic.fit(train[FEATURE_COLUMNS], train_y)
    logistic_scores = logistic.predict_proba(test[FEATURE_COLUMNS])[:, 1]

    hgb_pr = _pr_auc(test_y, hgb_scores)
    logistic_pr = _pr_auc(test_y, logistic_scores)
    if hgb_pr >= logistic_pr:
        return hgb, "hist_gradient_boosting", hgb_scores, logistic_scores
    return logistic, "logistic_regression", logistic_scores, hgb_scores


def _pr_auc(y_true: Iterable[int], scores: Iterable[float]) -> float:
    from sklearn.metrics import average_precision_score

    return float(average_precision_score(list(y_true), list(scores)))


def evaluate_model(
    train: pd.DataFrame,
    test: pd.DataFrame,
    scores: np.ndarray,
    outages: pd.DataFrame,
) -> dict:
    test = test.copy()
    test["score"] = scores
    test_y = test["y"].astype(int)

    roc_auc = (
        float(roc_auc_score(test_y, test["score"]))
        if test["y"].nunique() > 1
        else 0.0
    )
    pr_auc = _pr_auc(test_y, test["score"])

    total_test_rows = len(test)
    top_1_count = max(1, int(np.ceil(total_test_rows * 0.01)))
    top_5_count = max(1, int(np.ceil(total_test_rows * 0.05)))
    top_1 = set(test.nlargest(top_1_count, "score").index)
    top_5 = set(test.nlargest(top_5_count, "score").index)

    test_start = test["band_end_time"].min()
    test_end = test["band_end_time"].max() + pd.Timedelta(hours=24)
    if "cause" not in outages.columns:
        outages = outages.copy()
        outages["cause"] = "unknown"
    test_outages = outages.loc[
        (outages["start_time"] >= test_start)
        & (outages["start_time"] <= test_end)
    ].copy()

    def outage_top_recall(top_index: set[int]) -> float:
        caught = 0
        for outage in test_outages.itertuples(index=False):
            rows = test.loc[
                (test["tower_id"] == outage.tower_id)
                & (test["band_end_time"] >= outage.start_time - pd.Timedelta(hours=24))
                & (test["band_end_time"] < outage.start_time)
            ]
            if any(index in top_index for index in rows.index):
                caught += 1
        return float(caught / len(test_outages)) if len(test_outages) else 0.0

    threshold_rows = test.loc[test["score"] >= 0.5]
    caught_outages = []
    lead_times = []
    for outage in test_outages.itertuples(index=False):
        rows = threshold_rows.loc[
            (threshold_rows["tower_id"] == outage.tower_id)
            & (
                threshold_rows["band_end_time"]
                >= outage.start_time - pd.Timedelta(hours=24)
            )
            & (threshold_rows["band_end_time"] < outage.start_time)
        ]
        if not rows.empty:
            caught_outages.append(outage.outage_id)
            lead_times.append(
                (
                    outage.start_time - rows["band_end_time"].max()
                ).total_seconds()
                / 3600.0
            )

    outage_recall = (
        float(len(caught_outages) / len(test_outages))
        if len(test_outages)
        else 0.0
    )
    median_lead = (
        float(pd.Series(lead_times).median())
        if lead_times
        else 0.0
    )

    recall_by_cause = {}
    for cause, rows in test_outages.groupby("cause", dropna=False):
        cause_name = "unknown" if pd.isna(cause) else str(cause)
        caught = sum(row.outage_id in caught_outages for row in rows.itertuples(index=False))
        recall_by_cause[cause_name] = {
            "outages": len(rows),
            "caught": int(caught),
            "recall": float(caught / len(rows)) if len(rows) else 0.0,
        }

    base_rate = (
        float(test["y"].sum() / len(test))
        if len(test)
        else 0.0
    )
    train_y = train["y"].astype(int)
    return {
        "positives_train": int(train_y.sum()),
        "negatives_train": int((train_y == 0).sum()),
        "positives_test": int(test_y.sum()),
        "negatives_test": int((test_y == 0).sum()),
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
        "recall_at_top_1pct": outage_top_recall(top_1),
        "recall_at_top_5pct": outage_top_recall(top_5),
        "outage_recall": outage_recall,
        "median_lead_time_hours": median_lead,
        "cause_wise_recall": recall_by_cause,
        "base_rate_24h": base_rate,
    }


def build_current_ml_risk(
    test: pd.DataFrame,
    scores: np.ndarray,
    as_of_date: pd.Timestamp,
) -> pd.DataFrame:
    latest = test.copy()
    latest["risk_score_24h"] = scores
    latest = latest.sort_values(["tower_id", "band_end_time"])
    latest = latest.groupby("tower_id", as_index=False).tail(1)
    latest["as_of_date"] = as_of_date
    latest["risk_band"] = np.select(
        [
            latest["risk_score_24h"] >= 0.5,
            latest["risk_score_24h"] >= 0.2,
        ],
        ["High", "Medium"],
        default="Low",
    )
    return latest[
        ["tower_id", "as_of_date", "risk_score_24h", "risk_band"]
    ].reset_index(drop=True)


def build_combined_risk(
    tower_risk_a: pd.DataFrame,
    tower_risk_ml: pd.DataFrame,
    towers: pd.DataFrame,
    teams: pd.DataFrame,
) -> pd.DataFrame:
    tower_risk_a = tower_risk_a.copy()
    tower_risk_ml = tower_risk_ml.copy()
    tower_risk_a = tower_risk_a.rename(columns={"severity": "severity_a"})
    if "severity_a" not in tower_risk_a.columns:
        tower_risk_a["severity_a"] = None

    rank = {"LOW": 1, "MEDIUM": 2, "HIGH": 3}
    ml_towers = set(tower_risk_ml["tower_id"].dropna())
    a_towers = set(tower_risk_a["tower_id"].dropna())
    all_towers = sorted(a_towers.union(ml_towers))

    a_by_tower = tower_risk_a.drop_duplicates("tower_id").set_index("tower_id")
    ml_by_tower = tower_risk_ml.drop_duplicates("tower_id").set_index("tower_id")
    assigned_towers, _ = assign_teams(
        towers[["tower_id", "city", "lat", "lon"]],
        teams[["team_id", "city", "base_lat", "base_lon"]],
    )
    nearest_team_by_tower = (
        assigned_towers.drop_duplicates("tower_id")
        .set_index("tower_id")["team_id"]
    )
    rows = []
    for tower_id in all_towers:
        severity_a = (
            str(a_by_tower.loc[tower_id, "severity_a"]).upper()
            if tower_id in a_by_tower.index
            else None
        )
        risk_score_b = (
            float(ml_by_tower.loc[tower_id, "risk_score_24h"])
            if tower_id in ml_by_tower.index
            else 0.0
        )
        severity_b = (
            "HIGH" if risk_score_b >= 0.5
            else "MEDIUM" if risk_score_b >= 0.2
            else "LOW"
        )
        has_a = tower_id in a_by_tower.index and severity_a in rank
        has_b = risk_score_b >= 0.2
        if has_a and has_b:
            source = "both"
        elif has_a:
            source = "rule"
        elif has_b:
            source = "ml"
        else:
            source = "ml"
        final_severity = (
            severity_a
            if not has_b or rank.get(severity_a, 0) >= rank[severity_b]
            else severity_b
        )
        team_id = nearest_team_by_tower.get(tower_id)
        if tower_id in a_by_tower.index and "team_id" in a_by_tower.columns:
            a_team_id = a_by_tower.loc[tower_id, "team_id"]
            if pd.notna(a_team_id) and str(a_team_id).strip():
                team_id = a_team_id
        rows.append(
            {
                "tower_id": tower_id,
                "severity_a": severity_a,
                "risk_score_b": risk_score_b,
                "final_severity": final_severity,
                "source": source,
                "team_id": team_id,
            }
        )
    combined = pd.DataFrame(
        rows,
        columns=[
            "tower_id",
            "severity_a",
            "risk_score_b",
            "final_severity",
            "source",
            "team_id",
        ],
    )
    missing_alert_teams = (
        combined["final_severity"].notna() & combined["team_id"].isna()
    )
    if missing_alert_teams.any():
        print(
            "Warning: "
            f"{int(missing_alert_teams.sum())} alerted tower(s) have no same-city field team"
        )
    return combined


def module_a_comparison(
    history: pd.DataFrame,
    outages: pd.DataFrame,
    test: pd.DataFrame,
    threshold_scores: np.ndarray,
) -> dict:
    if test.empty:
        return {
            "module_a_recall_warning_only": 0.0,
            "module_a_episode_precision": 0.0,
            "a_or_b_outage_recall": 0.0,
        }

    test_start = test["band_end_time"].min()
    test_end = test["band_end_time"].max()
    history = history.copy()
    history["event_date"] = pd.to_datetime(history["event_date"]).dt.normalize()
    history_window = history.loc[
        (history["event_date"] >= test_start.normalize())
        & (history["event_date"] <= test_end.normalize())
    ]
    outages = outages.copy()
    outages_window = outages.loc[
        (outages["start_time"] >= test_start)
        & (outages["start_time"] <= test_end + pd.Timedelta(hours=24))
    ]

    from tower_alerts.rules import evaluate_backtest

    a_eval = evaluate_backtest(history_window, outages_window)["backtest"]
    a_recall = float(a_eval.get("recall_warning_only", 0.0))
    a_episode_precision = float(a_eval.get("episode_precision", 0.0))

    scored = test.copy()
    scored["score"] = threshold_scores
    threshold_rows = scored.loc[scored["score"] >= 0.5]
    caught_ids = set()
    for outage in outages_window.itertuples(index=False):
        warning = history_window.loc[
            (history_window["tower_id"] == outage.tower_id)
            & history_window["severity"].isin(["MEDIUM", "HIGH"])
            & (
                history_window["event_date"]
                + pd.Timedelta(days=1)
                >= outage.start_time - pd.Timedelta(hours=24)
            )
            & (
                history_window["event_date"]
                + pd.Timedelta(days=1)
                < outage.start_time
            )
        ]
        warning = warning.loc[
            ~warning["reason"].fillna("").astype(str).str.contains(
                "active_outage|health_down",
                regex=True,
            )
        ]
        ml_rows = threshold_rows.loc[
            (threshold_rows["tower_id"] == outage.tower_id)
            & (
                threshold_rows["band_end_time"]
                >= outage.start_time - pd.Timedelta(hours=24)
            )
            & (threshold_rows["band_end_time"] < outage.start_time)
        ]
        if not warning.empty or not ml_rows.empty:
            caught_ids.add(outage.outage_id)

    a_or_b_recall = (
        float(len(caught_ids) / len(outages_window))
        if len(outages_window)
        else 0.0
    )
    return {
        "module_a_recall_warning_only": a_recall,
        "module_a_episode_precision": a_episode_precision,
        "a_or_b_outage_recall": a_or_b_recall,
    }


def _read_usage_window(
    start: pd.Timestamp | None,
    end: pd.Timestamp | None,
) -> pd.DataFrame:
    return read_silver_parquet(
        SILVER_DIR,
        "fact_usage",
        columns=["tower_id", "event_date", "band", "dropped_calls"],
        start_date=start.date() if start is not None else None,
        end_date=end.date() if end is not None else None,
    )


def _metric_columns() -> list[str]:
    return [
        "tower_id",
        "event_date",
        "event_time",
        "health",
        "signal_dbm",
        "load",
        "active_users",
    ]


def _read_score_metrics(
    requested_date: date,
    tower_ids: set,
) -> pd.DataFrame:
    start_date = requested_date - timedelta(
        days=SCORE_LOOKBACK_DAYS + SCORE_CONTEXT_DAYS
    )
    metrics = read_silver_parquet(
        SILVER_DIR,
        "fact_tower_metrics",
        columns=_metric_columns(),
        start_date=start_date,
        end_date=requested_date,
    )
    metrics["event_time"] = pd.to_datetime(metrics["event_time"], utc=True)
    local_times = (
        metrics["event_time"]
        .dt.tz_convert("Asia/Karachi")
        .dt.tz_localize(None)
    )
    context_start = pd.Timestamp(start_date)
    context_end = context_start + pd.Timedelta(days=SCORE_CONTEXT_DAYS)
    context_towers = set(
        metrics.loc[
            (local_times >= context_start) & (local_times < context_end),
            "tower_id",
        ].dropna()
    )
    if not tower_ids.issubset(context_towers):
        metrics = read_silver_parquet(
            SILVER_DIR,
            "fact_tower_metrics",
            columns=_metric_columns(),
        )
    return metrics


def _save_model(model, model_name: str, feature_columns: list[str]) -> None:
    MODEL_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {
            "model": model,
            "model_name": model_name,
            "feature_columns": feature_columns,
        },
        MODEL_OUTPUT_PATH,
    )


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Train or score tower outage risk")
    parser.add_argument("--score-only", action="store_true")
    parser.add_argument("--as-of-date")
    args = parser.parse_args(argv)
    requested_date = date.fromisoformat(args.as_of_date) if args.as_of_date else None
    towers = pd.read_parquet(
        SILVER_DIR / "dim_tower",
        columns=["tower_id", "tower_type", "capacity_users", "city", "lat", "lon"],
    )
    teams = pd.read_parquet(
        SILVER_DIR / "dim_field_team",
        columns=["team_id", "city", "base_lat", "base_lon"],
    )
    if args.score_only and requested_date is not None:
        metrics = _read_score_metrics(
            requested_date,
            set(towers["tower_id"].dropna()),
        )
    else:
        metrics = read_silver_parquet(
            SILVER_DIR,
            "fact_tower_metrics",
            columns=_metric_columns(),
        )
    outages = read_silver_parquet(
        SILVER_DIR,
        "outages",
        columns=["outage_id", "tower_id", "start_time", "end_time", "cause"],
    )
    tower_risk_a = pd.read_parquet(UI_DIR / "tower_risk.parquet")
    history = (
        None
        if args.score_only
        else pd.read_parquet(UI_DIR / "tower_alerts_history.parquet")
    )

    metrics["event_time"] = pd.to_datetime(metrics["event_time"], utc=True)
    metrics["event_time"] = metrics["event_time"].dt.tz_convert("Asia/Karachi").dt.tz_localize(None)
    outages["start_time"] = outages["start_time"].apply(_pkt)
    outages["end_time"] = outages["end_time"].apply(_pkt)

    if requested_date is not None:
        as_of_end = pd.Timestamp(
            datetime.combine(requested_date, datetime_time.max)
        )
        metrics = metrics.loc[metrics["event_time"] <= as_of_end].copy()
        usage_end = pd.Timestamp(requested_date)
    else:
        usage_end = metrics["event_time"].max().normalize()

    if args.score_only and requested_date is not None:
        usage_start = pd.Timestamp(requested_date) - pd.Timedelta(
            days=SCORE_LOOKBACK_DAYS
        )
    else:
        usage_start = (
            metrics["event_time"].min().normalize()
            - pd.Timedelta(days=SCORE_LOOKBACK_DAYS)
        )
    usage = _read_usage_window(usage_start, usage_end)
    if args.score_only and requested_date is not None:
        usage_dates = pd.to_datetime(usage["event_date"]).dt.normalize()
        usage_counts = usage.loc[
            usage_dates >= usage_start.normalize()
        ].groupby("tower_id").size()
        if any(usage_counts.get(tower_id, 0) < 4 for tower_id in towers["tower_id"]):
            usage = _read_usage_window(None, usage_end)

    if args.score_only:
        model_path = Path.cwd() / MODEL_OUTPUT_PATH
        if not model_path.is_file():
            raise FileNotFoundError(f"Trained tower model not found: {model_path}")
        artifact = joblib.load(model_path)
        model = artifact["model"]
        feature_columns = artifact["feature_columns"]
        if requested_date is not None:
            as_of_end = pd.Timestamp(
                datetime.combine(requested_date, datetime_time.max)
            )
            outages = outages.loc[outages["start_time"] <= as_of_end].copy()
            outages.loc[
                outages["end_time"] > as_of_end,
                "end_time",
            ] = pd.NaT
            usage = usage.loc[
                pd.to_datetime(usage["event_date"]).dt.date <= requested_date
            ]
        dataset = make_dataset(metrics, outages, towers, usage, scoring=True)
        if dataset.empty:
            raise ValueError("No tower feature rows available for score-only mode")
        selected_scores = model.predict_proba(dataset[feature_columns])[:, 1]
        as_of_date = (
            pd.Timestamp(requested_date)
            if requested_date is not None
            else dataset["band_end_time"].max()
        )
        tower_risk_ml = build_current_ml_risk(
            dataset,
            selected_scores,
            as_of_date,
        )
    else:
        dataset = make_dataset(metrics, outages, towers, usage)
        train, test = time_split(dataset)
        model, model_name, selected_scores, alternate_scores = train_and_score(
            train, test
        )
        del alternate_scores
        _save_model(
            model,
            model_name,
            NUMERIC_FEATURES if model_name == "hist_gradient_boosting" else FEATURE_COLUMNS,
        )

        evaluation = evaluate_model(train, test, selected_scores, outages)
        evaluation["model"] = model_name
        evaluation.update(
            module_a_comparison(history, outages, test, selected_scores)
        )
        as_of_date = test["band_end_time"].max()
        tower_risk_ml = build_current_ml_risk(test, selected_scores, as_of_date)

    tower_alerts_combined = build_combined_risk(
        tower_risk_a,
        tower_risk_ml,
        towers,
        teams,
    )

    UI_DIR.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(
        tower_risk_ml,
        UI_DIR / "tower_risk_ml.parquet",
        index=False,
    )
    write_parquet_atomic(
        tower_alerts_combined,
        UI_DIR / "tower_alerts_combined.parquet",
        index=False,
    )
    if args.score_only:
        score_summary = {
            "mode": "score_only",
            "scoring_date": as_of_date.date().isoformat(),
            "scoring_rows": int(len(tower_risk_ml)),
            "model": artifact.get("model_name", "unknown"),
        }
        write_json_atomic(
            UI_DIR / "tower_ml_score_summary.json",
            score_summary,
        )
        print(
            f"Scored {len(tower_risk_ml)} towers as of "
            f"{as_of_date.date().isoformat()}"
        )
    else:
        write_json_atomic(UI_DIR / "tower_ml_eval.json", evaluation)
        print(f"ML test rows: {len(test)}")
        print(f"Best model: {model_name}")
        print(f"ML risk rows: {len(tower_risk_ml)}")
    print(f"Combined rows: {len(tower_alerts_combined)}")


if __name__ == "__main__":
    main()

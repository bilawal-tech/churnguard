from __future__ import annotations

import json
import math
import os
import argparse
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from pandas.api.types import is_numeric_dtype
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    brier_score_loss,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import GroupShuffleSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from gold.settings import SCORING_CUTOFF_DATE
from ui.zones import rank_zone

RANDOM_STATE = 42
TEST_SIZE = 0.2
THRESHOLD = 0.5
TOP_CUSTOMER_FRACTION = 0.1
TOP_FEATURE_COUNT = 15
MODEL_OUTPUT_PATH = Path("data/models/churn_model.joblib")
LOGISTIC_MAX_ITER = 1_000
HIST_GRADIENT_MAX_DEPTH = 3
HIST_GRADIENT_LEARNING_RATE = 0.05
HIST_GRADIENT_MAX_ITER = 200
PERMUTATION_REPEATS = 5
LABEL_COLUMN = "churned_60d"
CUSTOMER_COLUMN = "customer_id"
CUTOFF_COLUMN = "cutoff_date"
NON_FEATURE_COLUMNS = {
    CUSTOMER_COLUMN,
    LABEL_COLUMN,
    CUTOFF_COLUMN,
    "status",
    "churn_reason",
    "at_risk",
    "inactivity_days",
}


def _feature_columns(features: pd.DataFrame) -> list[str]:
    columns = [
        column for column in features.columns if column not in NON_FEATURE_COLUMNS
    ]
    if not columns:
        raise ValueError("Gold input contains no model features")
    return columns


def _save_model_artifact(
    model: Pipeline,
    feature_columns: list[str],
    path: Path,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {"model": model, "feature_columns": feature_columns},
        path,
    )


def _score_from_artifact(
    scoring_frame: pd.DataFrame,
    artifact_path: Path,
    scoring_date: str,
) -> pd.DataFrame:
    artifact = joblib.load(artifact_path)
    model = artifact["model"]
    feature_columns = artifact["feature_columns"]
    return _score_customers(model, scoring_frame, feature_columns, scoring_date)


def _make_pipeline(
    numeric_columns: list[str],
    categorical_columns: list[str],
    classifier,
    scale_numeric: bool,
) -> Pipeline:
    numeric_steps: list[tuple[str, Any]] = [
        ("imputer", SimpleImputer(strategy="median")),
    ]
    if scale_numeric:
        numeric_steps.append(("scaler", StandardScaler()))

    transformers: list[tuple[str, Any, list[str]]] = []
    if numeric_columns:
        transformers.append(
            ("numeric", Pipeline(numeric_steps), numeric_columns)
        )
    if categorical_columns:
        categorical_pipeline = Pipeline(
            [
                (
                    "imputer",
                    SimpleImputer(strategy="constant", fill_value="unknown"),
                ),
                (
                    "onehot",
                    OneHotEncoder(handle_unknown="ignore", sparse_output=False),
                ),
            ]
        )
        transformers.append(
            ("categorical", categorical_pipeline, categorical_columns)
        )

    preprocessor = ColumnTransformer(transformers, remainder="drop")
    return Pipeline(
        [
            ("preprocessor", preprocessor),
            ("classifier", classifier),
        ]
    )


def _make_models(
    numeric_columns: list[str],
    categorical_columns: list[str],
) -> dict[str, Pipeline]:
    return {
        "logistic_regression": _make_pipeline(
            numeric_columns,
            categorical_columns,
            LogisticRegression(
                max_iter=LOGISTIC_MAX_ITER,
                random_state=RANDOM_STATE,
            ),
            scale_numeric=True,
        ),
        "hist_gradient_boosting": _make_pipeline(
            numeric_columns,
            categorical_columns,
            HistGradientBoostingClassifier(
                max_depth=HIST_GRADIENT_MAX_DEPTH,
                learning_rate=HIST_GRADIENT_LEARNING_RATE,
                max_iter=HIST_GRADIENT_MAX_ITER,
                random_state=RANDOM_STATE,
            ),
            scale_numeric=False,
        ),
    }


def _top_fraction_metrics(
    labels: pd.Series,
    probabilities: np.ndarray,
) -> dict[str, float]:
    count = max(1, math.ceil(len(probabilities) * TOP_CUSTOMER_FRACTION))
    top_indexes = np.argsort(probabilities)[::-1][:count]
    top_labels = labels.iloc[top_indexes]
    positive_count = int(labels.sum())
    return {
        "precision": float(top_labels.mean()),
        "recall": float(top_labels.sum() / positive_count) if positive_count else 0.0,
    }


def _evaluate(
    model: Pipeline,
    X_train: pd.DataFrame,
    y_train: pd.Series,
    X_test: pd.DataFrame,
    y_test: pd.Series,
) -> dict[str, Any]:
    if y_train.nunique() != 2 or y_test.nunique() != 2:
        raise ValueError("Training and test splits must each contain both churn classes")
    model.fit(X_train, y_train)
    test_probabilities = model.predict_proba(X_test)[:, 1]
    predictions = (test_probabilities >= THRESHOLD).astype(int)
    metrics: dict[str, Any] = {
        "roc_auc": float(roc_auc_score(y_test, test_probabilities)),
        "pr_auc": float(average_precision_score(y_test, test_probabilities)),
        "accuracy": float(accuracy_score(y_test, predictions)),
        "precision": float(precision_score(y_test, predictions, zero_division=0)),
        "recall": float(recall_score(y_test, predictions, zero_division=0)),
        "f1": float(f1_score(y_test, predictions, zero_division=0)),
        "brier_score": float(brier_score_loss(y_test, test_probabilities)),
        "average_predicted_probability": float(test_probabilities.mean()),
        "actual_churn_rate": float(y_test.mean()),
        "top_10_percent": _top_fraction_metrics(y_test, test_probabilities),
        "confusion_matrix": confusion_matrix(
            y_test,
            predictions,
            labels=[0, 1],
        ).tolist(),
    }
    return metrics


def _class_counts(labels: pd.Series) -> dict[str, int]:
    return {
        str(int(label)): int(count)
        for label, count in labels.value_counts().sort_index().items()
    }


def _date_values(values: pd.Series) -> pd.Series:
    dates = pd.to_datetime(values, errors="raise")
    if dates.isna().any():
        raise ValueError("Gold input contains null cutoff_date values")
    return dates.dt.normalize()


def _group_split(
    frame: pd.DataFrame,
    labels: pd.Series,
) -> tuple[np.ndarray, np.ndarray]:
    splitter = GroupShuffleSplit(
        n_splits=1,
        test_size=TEST_SIZE,
        random_state=RANDOM_STATE,
    )
    train_indexes, test_indexes = next(
        splitter.split(frame, labels, groups=frame[CUSTOMER_COLUMN])
    )
    return train_indexes, test_indexes


def _score_customers(
    model: Pipeline,
    frame: pd.DataFrame,
    feature_columns: list[str],
    score_as_of: str,
) -> pd.DataFrame:
    if CUSTOMER_COLUMN not in frame.columns:
        raise ValueError("Scoring input is missing customer_id")
    if frame[CUSTOMER_COLUMN].duplicated().any():
        raise ValueError("Scoring input contains duplicate customer_id values")
    if "status" in frame.columns:
        frame = frame.loc[frame["status"].eq("ACTIVE")].copy()
    missing_features = set(feature_columns).difference(frame.columns)
    if missing_features:
        raise ValueError(
            f"Scoring input is missing model features: {sorted(missing_features)}"
        )
    if frame.empty:
        raise ValueError("Scoring input contains no active customers")

    probabilities = model.predict_proba(frame[feature_columns])[:, 1]
    scores = pd.DataFrame(
        {
            CUSTOMER_COLUMN: frame[CUSTOMER_COLUMN].to_numpy(),
            "churn_probability": probabilities,
        }
    )
    scores["churn_prob"] = scores["churn_probability"]
    ranked_scores = rank_zone(scores.assign(current_status="ACTIVE"))
    scores["risk_band"] = ranked_scores["zone"].map(
        {"RED": "High", "AMBER": "Medium", "GREEN": "Low"}
    )
    scores["score_as_of"] = pd.Timestamp(score_as_of).date()
    return scores


def _feature_importance(
    model: Pipeline,
    X_test: pd.DataFrame,
    y_test: pd.Series,
) -> pd.DataFrame:
    result = permutation_importance(
        model,
        X_test,
        y_test,
        scoring="roc_auc",
        n_repeats=PERMUTATION_REPEATS,
        random_state=RANDOM_STATE,
        n_jobs=-1,
    )
    return (
        pd.DataFrame(
            {
                "feature": X_test.columns,
                "importance": result.importances_mean,
                "importance_std": result.importances_std,
            }
        )
        .sort_values("importance", ascending=False)
        .head(TOP_FEATURE_COUNT)
        .reset_index(drop=True)
    )


def fit_churn_models(
    frame: pd.DataFrame,
    scoring_frame: pd.DataFrame,
) -> dict[str, Any]:
    required = {CUSTOMER_COLUMN, CUTOFF_COLUMN, LABEL_COLUMN}
    missing = required.difference(frame.columns)
    if missing:
        raise ValueError(f"Gold input is missing required columns: {sorted(missing)}")
    if frame[[CUSTOMER_COLUMN, CUTOFF_COLUMN]].isna().any().any():
        raise ValueError("Gold input contains null customer_id or cutoff_date values")
    if frame.duplicated([CUSTOMER_COLUMN, CUTOFF_COLUMN]).any():
        raise ValueError("Gold input contains duplicate customer_id/cutoff_date rows")
    if frame[LABEL_COLUMN].isna().any():
        raise ValueError("Gold input contains null churned_60d labels")

    dates = _date_values(frame[CUTOFF_COLUMN])
    cutoff_dates = sorted(dates.unique())
    if len(cutoff_dates) < 2:
        raise ValueError("Training requires at least two cutoff dates")
    if frame[LABEL_COLUMN].nunique() != 2:
        raise ValueError("Training requires both churn label classes")

    feature_columns = _feature_columns(frame)
    X = frame[feature_columns].reset_index(drop=True)
    y = frame[LABEL_COLUMN].astype(int).reset_index(drop=True)
    groups = frame[CUSTOMER_COLUMN].reset_index(drop=True)
    training_rows = frame.reset_index(drop=True)
    numeric_columns = [
        column for column in feature_columns if is_numeric_dtype(X[column])
    ]
    categorical_columns = [
        column for column in feature_columns if column not in numeric_columns
    ]

    train_indexes, test_indexes = _group_split(training_rows, y)
    train_customers = set(groups.iloc[train_indexes])
    test_customers = set(groups.iloc[test_indexes])
    if train_customers.intersection(test_customers):
        raise ValueError("Customer group split placed a customer in both splits")

    models = _make_models(numeric_columns, categorical_columns)
    model_metrics: dict[str, dict[str, Any]] = {}
    for name, model in models.items():
        model_metrics[name] = _evaluate(
            model,
            X.iloc[train_indexes],
            y.iloc[train_indexes],
            X.iloc[test_indexes],
            y.iloc[test_indexes],
        )

    temporal_train = dates.isin(cutoff_dates[:-1]).to_numpy()
    temporal_test = dates.eq(cutoff_dates[-1]).to_numpy()
    temporal_metrics: dict[str, dict[str, Any]] = {}
    for name, model in _make_models(numeric_columns, categorical_columns).items():
        temporal_metrics[name] = _evaluate(
            model,
            X.loc[temporal_train],
            y.loc[temporal_train],
            X.loc[temporal_test],
            y.loc[temporal_test],
        )

    selected_name = max(
        model_metrics,
        key=lambda name: model_metrics[name]["roc_auc"],
    )
    selected_model = models[selected_name]
    feature_importance = _feature_importance(
        selected_model,
        X.iloc[test_indexes],
        y.iloc[test_indexes],
    )

    # Refit on all labelled rows for scoring the independent active cohort.
    selected_model.fit(X, y)
    scores = _score_customers(
        selected_model,
        scoring_frame,
        feature_columns,
        SCORING_CUTOFF_DATE,
    )
    return {
        "selected_model": selected_name,
        "fitted_model": selected_model,
        "feature_columns": feature_columns,
        "models": model_metrics,
        "temporal_holdout": {
            "train_cutoffs": [
                pd.Timestamp(value).date().isoformat()
                for value in cutoff_dates[:-1]
            ],
            "test_cutoff": pd.Timestamp(cutoff_dates[-1]).date().isoformat(),
            "models": temporal_metrics,
        },
        "class_counts": {
            "all": _class_counts(y),
            "train": _class_counts(y.iloc[train_indexes]),
            "test": _class_counts(y.iloc[test_indexes]),
        },
        "scoring_customer_count": len(scores),
        "cutoff_counts": {
            pd.Timestamp(cutoff).date().isoformat(): _class_counts(
                y.loc[dates.eq(cutoff).to_numpy()]
            )
            for cutoff in cutoff_dates
        },
        "top_10_percent": model_metrics[selected_name]["top_10_percent"],
        "confusion_matrix": model_metrics[selected_name]["confusion_matrix"],
        "scores": scores,
        "feature_importance": feature_importance,
        "split_customer_ids": {
            "train": train_customers,
            "test": test_customers,
        },
    }


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Train or score the churn model")
    parser.add_argument("--score-only", action="store_true")
    parser.add_argument("--scoring-date", default=SCORING_CUTOFF_DATE)
    args = parser.parse_args(argv)
    try:
        scoring_date = pd.Timestamp(args.scoring_date).date().isoformat()
    except (TypeError, ValueError) as exc:
        parser.error(str(exc))

    root = Path.cwd()
    input_path = root / "data" / "gold" / "churn_features"
    scoring_path = root / "data" / "gold" / "churn_scoring"
    output_dir = root / "data" / "ui"
    scoring_frame = pd.read_parquet(scoring_path)

    if args.score_only:
        model_path = root / MODEL_OUTPUT_PATH
        if not model_path.is_file():
            raise FileNotFoundError(f"Trained model artifact not found: {model_path}")
        scores = _score_from_artifact(scoring_frame, model_path, scoring_date)
    else:
        frame = pd.read_parquet(input_path)
        result = fit_churn_models(frame, scoring_frame)
        _save_model_artifact(
            result["fitted_model"],
            result["feature_columns"],
            root / MODEL_OUTPUT_PATH,
        )
        scores = result["scores"]

    output_dir.mkdir(parents=True, exist_ok=True)
    from live.atomic import write_parquet_atomic

    write_parquet_atomic(
        scores,
        output_dir / "churn_scores.parquet",
        index=False,
    )
    if args.score_only:
        print(f"Scored {len(scores)} customers as of {scoring_date}")
        return
    result["feature_importance"].to_csv(
        output_dir / "churn_feature_importance.csv",
        index=False,
    )
    metrics = {
        "selected_model": result["selected_model"],
        "models": result["models"],
        "temporal_holdout": result["temporal_holdout"],
        "class_counts": result["class_counts"],
        "scoring_customer_count": result["scoring_customer_count"],
        "cutoff_counts": result["cutoff_counts"],
        "top_10_percent": result["top_10_percent"],
        "confusion_matrix": result["confusion_matrix"],
    }
    metrics_path = output_dir / "churn_metrics.json"
    metrics_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()

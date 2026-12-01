from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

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
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

RANDOM_STATE = 42
TEST_SIZE = 0.2
THRESHOLD = 0.5
TOP_CUSTOMER_FRACTION = 0.1
TOP_FEATURE_COUNT = 15
LOGISTIC_MAX_ITER = 1_000
HIST_GRADIENT_MAX_DEPTH = 3
HIST_GRADIENT_LEARNING_RATE = 0.05
HIST_GRADIENT_MAX_ITER = 200
PERMUTATION_REPEATS = 5
EXPECTED_CUSTOMER_COUNT = 21_531
HIGH_RISK_THRESHOLD = 0.5
MEDIUM_RISK_THRESHOLD = 0.25


def _feature_columns(features: pd.DataFrame) -> tuple[list[str], list[str]]:
    numeric = [
        column for column in features.columns if is_numeric_dtype(features[column])
    ]
    categorical = [
        column for column in features.columns if column not in numeric
    ]
    if not numeric and not categorical:
        raise ValueError("Gold input contains no model features")
    return numeric, categorical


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
) -> tuple[dict[str, Any], np.ndarray, np.ndarray]:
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
        "top_10_percent": _top_fraction_metrics(y_test, test_probabilities),
    }
    return metrics, model.predict_proba(X_train)[:, 1], test_probabilities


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


def _class_counts(labels: pd.Series) -> dict[str, int]:
    return {
        str(int(label)): int(count)
        for label, count in labels.value_counts().sort_index().items()
    }


def _latest_cutoff_rows(frame: pd.DataFrame) -> pd.DataFrame:
    if "cutoff_date" not in frame.columns:
        return frame
    cutoff_dates = pd.to_datetime(frame["cutoff_date"], errors="raise")
    if cutoff_dates.isna().any():
        raise ValueError("Gold input contains null cutoff_date values")
    latest_cutoff = cutoff_dates.max()
    return (
        frame.loc[cutoff_dates.eq(latest_cutoff)]
        .drop(columns=["cutoff_date"])
        .reset_index(drop=True)
    )


def fit_churn_models(frame: pd.DataFrame) -> dict[str, Any]:
    frame = _latest_cutoff_rows(frame)
    required = {"customer_id", "churned_60d"}
    missing = required.difference(frame.columns)
    if missing:
        raise ValueError(f"Gold input is missing required columns: {sorted(missing)}")
    if frame["customer_id"].duplicated().any():
        raise ValueError("Gold input contains duplicate customer_id values")
    if frame["churned_60d"].isna().any():
        raise ValueError("Gold input contains null churned_60d labels")

    X = frame.drop(columns=["customer_id", "churned_60d"])
    y = frame["churned_60d"].astype(int)
    if y.nunique() != 2:
        raise ValueError("Training requires both churn label classes")
    numeric_columns, categorical_columns = _feature_columns(X)
    X_train, X_test, y_train, y_test = train_test_split(
        X,
        y,
        test_size=TEST_SIZE,
        random_state=RANDOM_STATE,
        stratify=y,
    )

    models = {
        "logistic_regression": _make_pipeline(
            numeric_columns,
            categorical_columns,
            LogisticRegression(
                class_weight="balanced",
                max_iter=LOGISTIC_MAX_ITER,
                random_state=RANDOM_STATE,
            ),
            scale_numeric=True,
        ),
        "hist_gradient_boosting": _make_pipeline(
            numeric_columns,
            categorical_columns,
            HistGradientBoostingClassifier(
                class_weight="balanced",
                max_depth=HIST_GRADIENT_MAX_DEPTH,
                learning_rate=HIST_GRADIENT_LEARNING_RATE,
                max_iter=HIST_GRADIENT_MAX_ITER,
                random_state=RANDOM_STATE,
            ),
            scale_numeric=False,
        ),
    }

    model_metrics: dict[str, dict[str, Any]] = {}
    probabilities: dict[str, tuple[np.ndarray, np.ndarray]] = {}
    for name, model in models.items():
        metrics, train_probabilities, test_probabilities = _evaluate(
            model, X_train, y_train, X_test, y_test
        )
        model_metrics[name] = metrics
        probabilities[name] = (train_probabilities, test_probabilities)

    selected_name = max(
        model_metrics,
        key=lambda name: model_metrics[name]["roc_auc"],
    )
    selected_model = models[selected_name]
    train_probabilities, test_probabilities = probabilities[selected_name]
    selected_test_predictions = (
        test_probabilities >= THRESHOLD
    ).astype(int)
    selected_metrics = model_metrics[selected_name]
    selected_metrics["confusion_matrix"] = confusion_matrix(
        y_test,
        selected_test_predictions,
        labels=[0, 1],
    ).tolist()

    train_scores = pd.DataFrame(
        {
            "customer_id": frame.loc[X_train.index, "customer_id"],
            "churn_probability": train_probabilities,
            "split": "train",
        },
        index=X_train.index,
    )
    test_scores = pd.DataFrame(
        {
            "customer_id": frame.loc[X_test.index, "customer_id"],
            "churn_probability": test_probabilities,
            "split": "test",
        },
        index=X_test.index,
    )
    scores = pd.concat([train_scores, test_scores]).sort_index()
    scores["churn_prob"] = scores["churn_probability"]
    scores["risk_band"] = np.select(
        [
            scores["churn_probability"] >= HIGH_RISK_THRESHOLD,
            scores["churn_probability"] >= MEDIUM_RISK_THRESHOLD,
        ],
        ["High", "Medium"],
        default="Low",
    )

    importance = _feature_importance(selected_model, X_test, y_test)
    return {
        "selected_model": selected_name,
        "models": model_metrics,
        "class_counts": {
            "all": _class_counts(frame["churned_60d"]),
            "train": _class_counts(y_train),
            "test": _class_counts(y_test),
        },
        "top_10_percent": selected_metrics["top_10_percent"],
        "confusion_matrix": selected_metrics["confusion_matrix"],
        "scores": scores.reset_index(drop=True),
        "feature_importance": importance,
    }


def main() -> None:
    root = Path.cwd()
    input_path = root / "data" / "gold" / "churn_features"
    output_dir = root / "data" / "ui"
    frame = _latest_cutoff_rows(pd.read_parquet(input_path))
    if len(frame) != EXPECTED_CUSTOMER_COUNT:
        raise ValueError(
            f"Expected {EXPECTED_CUSTOMER_COUNT} Gold customers; found {len(frame)}"
        )

    result = fit_churn_models(frame)
    output_dir.mkdir(parents=True, exist_ok=True)
    result["scores"].to_parquet(
        output_dir / "churn_scores.parquet",
        index=False,
    )
    result["feature_importance"].to_csv(
        output_dir / "churn_feature_importance.csv",
        index=False,
    )
    metrics = {
        "selected_model": result["selected_model"],
        "models": result["models"],
        "class_counts": result["class_counts"],
        "top_10_percent": result["top_10_percent"],
        "confusion_matrix": result["confusion_matrix"],
    }
    metrics_path = output_dir / "churn_metrics.json"
    metrics_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()

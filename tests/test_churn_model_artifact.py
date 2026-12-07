from __future__ import annotations

import pandas as pd
import pytest

pytest.importorskip("joblib")
pytest.importorskip("sklearn")

import joblib
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline

from churn_model.train import _save_model_artifact, _score_from_artifact


def test_saved_model_artifact_keeps_pipeline_and_feature_order(tmp_path):
    features = pd.DataFrame(
        {"first_feature": [0.0, 1.0, 2.0, 3.0], "second_feature": [3, 2, 1, 0]}
    )
    model = Pipeline([("classifier", LogisticRegression())])
    model.fit(features, [0, 0, 1, 1])
    feature_columns = ["first_feature", "second_feature"]
    path = tmp_path / "models" / "churn_model.joblib"

    _save_model_artifact(model, feature_columns, path)

    artifact = joblib.load(path)
    assert artifact["feature_columns"] == feature_columns
    assert artifact["model"].predict_proba(features[feature_columns]).shape == (4, 2)


def test_score_only_loads_artifact_without_training_and_uses_requested_date(tmp_path):
    features = pd.DataFrame({"first_feature": [0.0, 1.0, 2.0, 3.0]})
    model = Pipeline([("classifier", LogisticRegression())])
    model.fit(features, [0, 0, 1, 1])
    path = tmp_path / "churn_model.joblib"
    _save_model_artifact(model, ["first_feature"], path)
    scoring = pd.DataFrame(
        {
            "customer_id": ["C1", "C2"],
            "first_feature": [0.5, 2.5],
            "status": ["ACTIVE", "ACTIVE"],
        }
    )

    scores = _score_from_artifact(scoring, path, "2026-09-28")

    assert scores["customer_id"].tolist() == ["C1", "C2"]
    assert scores["score_as_of"].eq(pd.Timestamp("2026-09-28").date()).all()

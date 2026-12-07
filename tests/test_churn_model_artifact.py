from __future__ import annotations

import pandas as pd
import pytest

pytest.importorskip("joblib")
pytest.importorskip("sklearn")

import joblib
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline

from churn_model.train import _save_model_artifact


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

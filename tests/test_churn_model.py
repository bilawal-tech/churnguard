import sys

import pytest

pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Churn model tests run in WSL",
)
pytest.importorskip("pandas")
pytest.importorskip("sklearn")

import pandas as pd

from churn_model.train import fit_churn_models


def test_fit_churn_models_scores_all_rows_and_returns_importance():
    rows = []
    for index in range(100):
        churned = int(index % 5 == 0)
        customer = {
            "customer_id": f"C{index:03d}",
            "activity": float(index % 13),
            "active_days_7d": index % 8,
            "days_since_last_usage": 999 if index % 9 == 0 else index % 7 + 1,
            "zero_usage_7d": int(index % 6 == 0),
            "usage_ratio_7d_30d": float(index % 5),
            "never_recharged": int(index % 4 == 0),
            "dropped_calls_ratio_30d": float(index % 3) / 10,
            "segment": "prepaid" if index % 2 else "postpaid",
        }
        rows.append(
            {
                **customer,
                "cutoff_date": "2026-06-02",
                "churned_60d": 1 - churned,
            }
        )
        rows.append(
            {
                **customer,
                "cutoff_date": "2026-07-28",
                "churned_60d": churned,
            }
        )
    result = fit_churn_models(pd.DataFrame(rows))
    scores = result["scores"]

    assert len(scores) == 100
    assert scores["customer_id"].is_unique
    assert result["class_counts"]["all"] == {"0": 80, "1": 20}
    assert set(scores["split"]) == {"train", "test"}
    assert set(scores["risk_band"]).issubset({"High", "Medium", "Low"})
    assert scores["churn_probability"].between(0, 1).all()
    assert result["selected_model"] in {
        "logistic_regression",
        "hist_gradient_boosting",
    }
    assert len(result["feature_importance"]) <= 15
    assert set(result["feature_importance"]["feature"]).issubset(
        {
            "activity",
            "active_days_7d",
            "days_since_last_usage",
            "zero_usage_7d",
            "usage_ratio_7d_30d",
            "never_recharged",
            "dropped_calls_ratio_30d",
            "segment",
        }
    )

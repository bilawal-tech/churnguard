import sys

import pytest

pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Churn model tests run in WSL",
)
pytest.importorskip("pandas")
pytest.importorskip("sklearn")

import pandas as pd

from churn_model.train import SCORING_CUTOFF_DATE, fit_churn_models


def test_fit_churn_models_uses_all_cutoffs_and_scores_only_active_customers():
    rows = []
    cutoff_dates = (
        "2026-06-02",
        "2026-06-16",
        "2026-06-30",
        "2026-07-14",
        "2026-07-28",
        "2026-08-11",
        "2026-08-25",
        "2026-09-08",
        "2026-09-22",
        "2026-10-06",
    )
    for index in range(60):
        for cutoff_index, cutoff_date in enumerate(cutoff_dates):
            rows.append(
                {
                    "customer_id": f"C{index:03d}",
                    "activity": float((index + cutoff_index) % 13),
                    "active_days_7d": (index + cutoff_index) % 8,
                    "segment": "prepaid" if index % 2 else "postpaid",
                    "churn_reason": "hidden",
                    "at_risk": index % 2,
                    "inactivity_days": index,
                    "cutoff_date": cutoff_date,
                    "churned_60d": int((index + cutoff_index) % 5 == 0),
                }
            )
    scoring_frame = pd.DataFrame(
        [
            {
                "customer_id": "S_ACTIVE_1",
                "activity": 1.0,
                "active_days_7d": 4,
                "segment": "prepaid",
                "status": "ACTIVE",
            },
            {
                "customer_id": "S_ACTIVE_2",
                "activity": 2.0,
                "active_days_7d": 5,
                "segment": "postpaid",
                "status": "ACTIVE",
            },
            {
                "customer_id": "S_INACTIVE",
                "activity": 3.0,
                "active_days_7d": 6,
                "segment": "prepaid",
                "status": "SUSPENDED",
            },
        ]
    )
    result = fit_churn_models(pd.DataFrame(rows), scoring_frame)
    scores = result["scores"]

    assert set(scores["customer_id"]) == {"S_ACTIVE_1", "S_ACTIVE_2"}
    assert scores["score_as_of"].eq(pd.Timestamp(SCORING_CUTOFF_DATE).date()).all()
    assert result["class_counts"]["all"] == {"0": 480, "1": 120}
    assert result["scoring_customer_count"] == 2
    assert result["temporal_holdout"]["train_cutoffs"] == list(cutoff_dates[:-1])
    assert result["temporal_holdout"]["test_cutoff"] == cutoff_dates[-1]
    assert set(
        result["temporal_holdout"]["models"][
            result["selected_model"]
        ]["top_10_percent"]
    ) == {"precision", "recall"}
    split = result["split_customer_ids"]
    assert split["train"].isdisjoint(split["test"])
    assert len(split["train"]) + len(split["test"]) == 60
    assert set(scores["risk_band"]).issubset({"High", "Medium", "Low"})
    ranked_scores = scores.assign(
        rank=scores["churn_probability"].rank(method="first", ascending=False)
    ).sort_values("rank")
    assert ranked_scores["risk_band"].tolist() == ["High", "Low"]
    assert scores["churn_probability"].between(0, 1).all()
    assert scores["churn_prob"].equals(scores["churn_probability"])
    assert result["selected_model"] in {
        "logistic_regression",
        "hist_gradient_boosting",
    }
    assert len(result["feature_importance"]) <= 15
    assert set(result["feature_importance"]["feature"]).isdisjoint(
        {"churn_reason", "at_risk", "inactivity_days", "cutoff_date"}
    )
    for model_metrics in result["models"].values():
        assert 0 <= model_metrics["brier_score"] <= 1
        assert 0 <= model_metrics["average_predicted_probability"] <= 1
        assert 0 <= model_metrics["actual_churn_rate"] <= 1
    assert set(result["feature_importance"]["feature"]).issubset(
        {
            "activity",
            "active_days_7d",
            "segment",
        }
    )

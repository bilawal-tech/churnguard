import pandas as pd
import pytest

from ui.data import (
    filter_city,
    filter_customers,
    load_parquet,
    offers_uplift_table,
    rank_zone,
    team_summary,
)
from ui.zones import zone_probability_summary


def test_rank_zone_uses_scored_active_customer_percentiles():
    customers = pd.DataFrame(
        [
            {
                "customer_id": f"C{i:02}",
                "current_status": "ACTIVE",
                "churn_probability": 1 - i / 100,
                "zone": "RED" if i % 2 else "GREEN",
            }
            for i in range(20)
        ]
        + [
            {
                "customer_id": "SUSPENDED",
                "current_status": "SUSPENDED",
                "churn_probability": 0.99,
                "zone": "OLD",
            },
            {
                "customer_id": "CHURNED",
                "current_status": "CHURNED",
                "churn_probability": 0.98,
                "zone": "OLD",
            },
            {
                "customer_id": "NOT_SCORED",
                "current_status": "ACTIVE",
                "churn_probability": None,
                "zone": "OLD",
            },
        ]
    )

    result = rank_zone(customers)

    assert result.iloc[:20]["zone"].value_counts().to_dict() == {
        "GREEN": 14,
        "AMBER": 4,
        "RED": 2,
    }
    assert result.loc[20:, "zone"].tolist() == [
        "SUSPENDED",
        "CHURNED",
        "NOT_SCORED",
    ]


def test_zone_probability_summary_uses_zone_minima_and_active_mean():
    customers = pd.DataFrame(
        [
            {"current_status": "ACTIVE", "churn_probability": 0.99 - i / 100}
            for i in range(20)
        ]
        + [
            {"current_status": "SUSPENDED", "churn_probability": 0.999},
            {"current_status": "ACTIVE", "churn_probability": None},
        ]
    )

    assert zone_probability_summary(customers) == pytest.approx((0.98, 0.94, 0.895))
    assert zone_probability_summary(pd.DataFrame()) is None


def test_customer_filters_use_recalculated_zone_and_city():
    customers = pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "city": "Karachi",
                "current_status": "ACTIVE",
                "churn_probability": 0.9,
                "zone": "GREEN",
            },
            {
                "customer_id": "C2",
                "city": "Lahore",
                "current_status": "ACTIVE",
                "churn_probability": 0.5,
                "zone": "RED",
            },
        ]
    )

    assert filter_customers(customers, zone="RED")["customer_id"].tolist() == [
        "C1"
    ]
    assert filter_customers(customers, city="Lahore")["customer_id"].tolist() == [
        "C2"
    ]
    assert filter_city(pd.DataFrame({"city": ["Karachi", "Lahore"]}), "Lahore")[
        "city"
    ].tolist() == ["Lahore"]


def test_team_summary_counts_alerts_towers_and_acknowledging_team():
    teams = pd.DataFrame({"team_id": ["FT01", "FT02"]})
    towers = pd.DataFrame(
        {
            "team_id": ["FT01", "FT01", "FT02"],
            "tower_id": ["T1", "T2", "T3"],
        }
    )
    alerts = pd.DataFrame(
        [
            {
                "team_id": "FT01",
                "status": "OPEN",
                "as_of_date": "2026-07-28",
                "acknowledged_by": None,
            },
            {
                "team_id": "FT01",
                "status": "ACKNOWLEDGED",
                "as_of_date": "2026-07-27",
                "acknowledged_at": "2026-07-29T10:00:00Z",
                "acknowledged_by": "MG01",
            },
            {
                "team_id": "FT02",
                "status": "RESOLVED",
                "as_of_date": "2026-07-26",
                "acknowledged_by": "FT02",
            },
        ]
    )

    result = team_summary(teams, towers, alerts).set_index("team_id")

    assert result.loc["FT01", ["open", "acknowledged", "resolved"]].tolist() == [
        1,
        1,
        0,
    ]
    assert result.loc["FT01", "assigned_towers"] == 2
    assert result.loc["FT01", "acknowledged_by"] == "MG01"
    assert result.loc["FT02", "resolved"] == 1


def test_offers_uplift_table_uses_summary_group_sizes():
    analysis = {
        "by_offer_type": [
            {
                "offer_type": "DATA",
                "acceptance_rate": 0.2,
                "uplift_churned_30d": -0.01,
            }
        ]
    }
    summary = pd.DataFrame(
        [
            {
                "offer_type": "DATA",
                "n_treatment": 80,
                "n_control": 20,
            }
        ]
    )

    result = offers_uplift_table(analysis, summary)

    assert result.loc[0, "n_treatment"] == 80
    assert result.loc[0, "n_control"] == 20
    assert result.loc[0, "uplift_churned_30d"] == -0.01


def test_missing_parquet_returns_empty_dataframe(tmp_path):
    result = load_parquet("customer_overview", tmp_path)

    assert isinstance(result, pd.DataFrame)
    assert result.empty


def test_load_parquet_reads_partitioned_directory(tmp_path):
    parquet_dir = tmp_path / "tower_status.parquet"
    parquet_dir.mkdir()
    pd.DataFrame({"tower_id": ["T1"]}).to_parquet(
        parquet_dir / "part-00000.parquet",
        index=False,
    )

    result = load_parquet("tower_status", tmp_path)

    assert result["tower_id"].tolist() == ["T1"]

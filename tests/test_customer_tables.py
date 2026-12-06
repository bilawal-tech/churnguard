from __future__ import annotations

from datetime import date

import pandas as pd

from ui.customer_tables import _build_overview, build_customer_tables


def _write_inputs(root):
    silver = root / "silver"
    ui = root / "ui"
    silver.mkdir()
    ui.mkdir()

    pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "city": "Karachi",
                "segment": "prepaid",
                "arpu_band": "mid",
                "device_type": "4G",
                "signup_date": date(2025, 1, 1),
                "home_tower_id": "T1",
            },
            {
                "customer_id": "C2",
                "city": "Lahore",
                "segment": "postpaid",
                "arpu_band": "high",
                "device_type": "5G",
                "signup_date": date(2025, 2, 1),
                "home_tower_id": "T2",
            },
            {
                "customer_id": "C3",
                "city": "Karachi",
                "segment": "prepaid",
                "arpu_band": "low",
                "device_type": "3G",
                "signup_date": date(2025, 3, 1),
                "home_tower_id": "T3",
            },
        ]
    ).to_parquet(silver / "dim_customer", engine="pyarrow", index=False)
    pd.DataFrame(
        [
            {"customer_id": "C1", "status": "ACTIVE", "churn_date": None},
            {
                "customer_id": "C2",
                "status": "CHURNED",
                "churn_date": date(2026, 6, 20),
            },
            {"customer_id": "C3", "status": "ACTIVE", "churn_date": None},
        ]
    ).to_parquet(silver / "customers_current", engine="pyarrow", index=False)
    pd.DataFrame(
        [
            {"customer_id": "C1", "valid_from": date(2025, 1, 1)},
            {"customer_id": "C2", "valid_from": date(2025, 2, 1)},
            {"customer_id": "C3", "valid_from": date(2025, 3, 1)},
        ]
    ).to_parquet(
        silver / "customer_status_history", engine="pyarrow", index=False
    )
    pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "from_status": "ACTIVE",
                "to_status": "SUSPENDED",
                "event_date": date(2026, 6, 1),
            },
            {
                "customer_id": "C1",
                "from_status": "SUSPENDED",
                "to_status": "REACTIVATED",
                "event_date": date(2026, 6, 10),
            },
            {
                "customer_id": "C1",
                "from_status": "ACTIVE",
                "to_status": "SUSPENDED",
                "event_date": date(2026, 6, 15),
            },
            {
                "customer_id": "C2",
                "from_status": "SUSPENDED",
                "to_status": "CHURNED",
                "event_date": date(2026, 6, 20),
            },
        ]
    ).to_parquet(
        silver / "fact_lifecycle_events", engine="pyarrow", index=False
    )
    usage_rows = {
        "2026-08-28": [
            {
                "customer_id": "C1",
                "tower_id": "T1",
                "band": "Night",
                "total_data_mb": 100,
                "total_call_min": 10,
                "sms_count": 1,
                "total_spend": 99,
                "dropped_calls": 1,
            }
        ],
        "2026-08-29": [
            {
                "customer_id": "C1",
                "tower_id": "T1",
                "band": "Morning",
                "total_data_mb": 20,
                "total_call_min": 2,
                "sms_count": 1,
                "total_spend": 2,
                "dropped_calls": 0,
            }
        ],
        "2026-09-27": [
            {
                "customer_id": "C1",
                "tower_id": "T1",
                "band": "Evening",
                "total_data_mb": 30,
                "total_call_min": 3,
                "sms_count": 2,
                "total_spend": 3,
                "dropped_calls": 1,
            },
            {
                "customer_id": "C1",
                "tower_id": "T2",
                "band": "Evening",
                "total_data_mb": 10,
                "total_call_min": 1,
                "sms_count": 0,
                "total_spend": 1,
                "dropped_calls": 0,
            },
        ],
    }
    for event_date, rows in usage_rows.items():
        partition = silver / "fact_usage" / f"event_date={event_date}"
        partition.mkdir(parents=True)
        frame = pd.DataFrame(rows)
        frame["event_date"] = event_date
        frame.drop(columns="event_date").to_parquet(
            partition / "part-0.parquet", engine="pyarrow", index=False
        )
    pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "event_date": date(2026, 9, 27),
                "amount_pkr": 100,
            },
            {
                "customer_id": "C1",
                "event_date": date(2026, 8, 28),
                "amount_pkr": 500,
            },
        ]
    ).to_parquet(silver / "fact_recharge", engine="pyarrow", index=False)
    pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "offer_id": "O1",
                "offer_type": "DATA_BOOST",
                "group": "treatment",
                "sent_date": date(2026, 9, 1),
                "final_action": "ACCEPTED",
            }
        ]
    ).to_parquet(silver / "offers", engine="pyarrow", index=False)
    pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "churn_probability": 0.8,
                "risk_band": "High",
                "score_as_of": date(2026, 9, 27),
            },
            {
                "customer_id": "C2",
                "churn_probability": 0.7,
                "risk_band": "High",
                "score_as_of": date(2026, 9, 27),
            },
        ]
    ).to_parquet(ui / "churn_scores.parquet", engine="pyarrow", index=False)
    return silver, ui


def test_customer_tables_filter_window_and_hide_leakage(tmp_path):
    silver, ui = _write_inputs(tmp_path)

    tables = build_customer_tables(silver, ui)

    overview = tables["customer_overview"].set_index("customer_id")
    assert len(overview) == 3
    assert overview.loc["C1", "zone"] == "RED"
    assert overview.loc["C2", "zone"] == "CHURNED"
    assert pd.isna(overview.loc["C2", "churn_probability"])
    assert overview.loc["C3", "zone"] == "NOT_SCORED"
    assert overview["score_as_of"].eq(date(2026, 9, 27)).all()

    daily = tables["customer_daily_30d"]
    c1_latest = daily.loc[
        (daily["customer_id"] == "C1")
        & (daily["event_date"] == date(2026, 9, 27))
    ].iloc[0]
    assert c1_latest["data_mb"] == 40
    assert c1_latest["spend"] == 4
    assert c1_latest["recharge_amount"] == 100
    assert date(2026, 8, 28) not in set(daily["event_date"])

    journey = tables["customer_journey"].set_index("customer_id")
    assert journey.loc["C1", "times_suspended"] == 2
    assert journey.loc["C1", "times_reactivated"] == 1
    assert journey.loc["C1", "is_reactivated"]
    assert journey.loc["C2", "churned_date"] == pd.Timestamp("2026-06-20")

    serving = tables["customer_tower_serving"].set_index("tower_id")
    assert serving.loc["T1", "bands_served_30d"] == 2
    assert serving.loc["T1", "share"] == 2 / 3
    assert serving.loc["T2", "share"] == 1 / 3

    cities = tables["customer_city_summary"].set_index("city")
    assert cities.loc["Karachi", "customers"] == 2
    assert cities.loc["Karachi", "reactivated"] == 1
    assert cities.loc["Karachi", "red"] == 1
    assert cities.loc["Lahore", "churn_rate"] == 1

    assert tables["customer_offers"]["offer_id"].tolist() == ["O1"]
    forbidden = {"churn_reason", "at_risk", "inactivity_days"}
    for frame in tables.values():
        assert forbidden.isdisjoint(frame.columns)
    for table_name in tables:
        assert (ui / f"{table_name}.parquet").is_file()


def test_customer_overview_ranks_100_active_customers_by_probability():
    customer_ids = [f"C{index:03d}" for index in range(100)]
    dim_customer = pd.DataFrame(
        {
            "customer_id": customer_ids,
            "city": "Karachi",
            "segment": "prepaid",
            "arpu_band": "mid",
            "device_type": "4G",
            "signup_date": date(2025, 1, 1),
            "home_tower_id": "T1",
        }
    )
    customers_current = pd.DataFrame(
        {"customer_id": customer_ids, "status": "ACTIVE"}
    )
    churn_scores = pd.DataFrame(
        {
            "customer_id": customer_ids,
            "churn_probability": [1 - index / 100 for index in range(100)],
            "risk_band": "Low",
            "score_as_of": date(2026, 9, 27),
        }
    )

    overview = _build_overview(dim_customer, customers_current, churn_scores)

    assert overview["zone"].value_counts().to_dict() == {
        "GREEN": 70,
        "AMBER": 20,
        "RED": 10,
    }

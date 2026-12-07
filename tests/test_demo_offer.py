from __future__ import annotations

import json
import random
from datetime import date

import pandas as pd
import pytest

from demo.cleanup import cleanup
from demo.customer_offer import FINAL_LINE, customer_offer


def _write(frame: pd.DataFrame, path) -> None:
    frame.to_parquet(path, index=False)


def _make_data(data_dir) -> dict[str, pd.DataFrame]:
    data_dir.mkdir()
    overview = pd.DataFrame(
        {
            "customer_id": ["C1", "C2", "C3", "C4"],
            "current_status": ["ACTIVE", "ACTIVE", "ACTIVE", "SUSPENDED"],
            "zone": ["RED", "AMBER", "RED", "RED"],
            "churn_probability": [0.9, 0.2, 0.8, None],
            "risk_band": ["High", "Medium", "High", None],
        }
    )
    offers = pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "offer_id": "OFR-C1-ORIGINAL",
                "offer_type": "DATA_BOOST",
                "group": "treatment",
                "sent_date": date(2026, 9, 1),
                "final_action": "OPEN",
            }
        ],
        columns=[
            "customer_id",
            "offer_id",
            "offer_type",
            "group",
            "sent_date",
            "final_action",
        ],
    )
    summary = pd.DataFrame(
        [
            {
                "offer_type": "RECHARGE_BONUS",
                "trigger_rule": "balance",
                "n_treatment": 100.0,
                "n_control": 10.0,
                "acceptance_rate": 0.5,
                "uplift_recharge_amount_7d": 12.0,
                "ci_recharge_amount_7d_low": 1.0,
                "ci_recharge_amount_7d_high": 23.0,
                "uplift_spend_14d": -3.0,
                "ci_spend_14d_low": -7.0,
                "ci_spend_14d_high": 1.0,
                "uplift_churned_30d": 0.01,
                "ci_churned_30d_low": -0.01,
                "ci_churned_30d_high": 0.03,
            },
            {
                "offer_type": "DATA_BOOST",
                "trigger_rule": "usage_mix",
                "n_treatment": 20.0,
                "n_control": 2.0,
                "acceptance_rate": 0.25,
                "uplift_recharge_amount_7d": 0.0,
                "ci_recharge_amount_7d_low": -1.0,
                "ci_recharge_amount_7d_high": 1.0,
                "uplift_spend_14d": 0.0,
                "ci_spend_14d_low": -1.0,
                "ci_spend_14d_high": 1.0,
                "uplift_churned_30d": 0.0,
                "ci_churned_30d_low": -0.1,
                "ci_churned_30d_high": 0.1,
            },
        ]
    )
    _write(overview, data_dir / "customer_overview.parquet")
    _write(offers, data_dir / "customer_offers.parquet")
    _write(summary, data_dir / "offers_summary.parquet")
    return {"customer_overview": overview, "customer_offers": offers}


@pytest.mark.parametrize("outcome", ["auto", "accepted", "expired"])
def test_customer_offer_send_result_and_cleanup_restore_rows(
    tmp_path, capsys, outcome
):
    data_dir = tmp_path / "ui"
    original = _make_data(data_dir)

    customer_offer("C3", stage="send", data_dir=data_dir)

    sent = pd.read_parquet(data_dir / "customer_offers.parquet")
    demo_offer = sent.loc[sent["offer_id"].eq("OFR-C3-DEMO-RECHARGE_BONUS")]
    assert len(demo_offer) == 1
    sent_row = demo_offer.iloc[0]
    assert sent_row["group"] == "treatment"
    assert sent_row["sent_date"] == date(2026, 9, 27)
    assert sent_row["final_action"] == "OPEN"
    assert sent.dtypes.equals(original["customer_offers"].dtypes)

    customer_offer("C3", stage="result", outcome=outcome, data_dir=data_dir)

    result = pd.read_parquet(data_dir / "customer_offers.parquet")
    demo_row = result.loc[result["offer_id"].eq("OFR-C3-DEMO-RECHARGE_BONUS")]
    if outcome == "auto":
        expected = (
            "ACCEPTED"
            if random.Random("C3RECHARGE_BONUS").random() < 0.5
            else "EXPIRED"
        )
    else:
        expected = "ACCEPTED" if outcome == "accepted" else "EXPIRED"
    assert demo_row["final_action"].item() == expected
    assert len(result) == len(original["customer_offers"]) + 1
    assert result.dtypes.equals(original["customer_offers"].dtypes)
    output = capsys.readouterr().out
    assert "Acceptance rate (RECHARGE_BONUS): 50.00%" in output
    assert "Recharge (7 days) difference vs control: +12.000000" in output
    assert "verdict: clear" in output
    assert output.rstrip().endswith(FINAL_LINE)

    state = json.loads(
        (data_dir / "_demo_backup" / "demo_state.json").read_text(encoding="utf-8")
    )
    assert state["customer_id"] == "C3"
    cleanup(data_dir)
    restored = pd.read_parquet(data_dir / "customer_offers.parquet")
    pd.testing.assert_frame_equal(
        restored, original["customer_offers"], check_dtype=True
    )
    assert not (data_dir / "_demo_backup").exists()


def test_default_offer_customer_skips_open_and_non_red_customers(tmp_path, capsys):
    data_dir = tmp_path / "ui"
    _make_data(data_dir)

    customer_offer(stage="send", data_dir=data_dir)

    output = capsys.readouterr().out
    assert "Customer ID: C3" in output
    assert "OFR-C3-DEMO-RECHARGE_BONUS" in output
    cleanup(data_dir)


def test_offer_result_without_send_fails_clearly(tmp_path):
    data_dir = tmp_path / "ui"
    _make_data(data_dir)

    with pytest.raises(ValueError, match="run stage send first"):
        customer_offer("C3", stage="result", data_dir=data_dir)

    assert not (data_dir / "_demo_backup").exists()


def test_unknown_offer_type_is_rejected(tmp_path):
    data_dir = tmp_path / "ui"
    _make_data(data_dir)

    with pytest.raises(ValueError, match="Unknown offer type"):
        customer_offer("C3", offer_type="NOT_AN_OFFER", stage="send", data_dir=data_dir)

    assert not (data_dir / "_demo_backup").exists()

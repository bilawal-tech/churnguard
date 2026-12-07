from __future__ import annotations

import argparse
import random
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

from demo.common import (
    append_records,
    ensure_backup,
    read_parquet,
    read_state,
    restore_dtypes,
    write_customer_state,
    write_parquet,
)

DEFAULT_OFFER_TYPE = "RECHARGE_BONUS"
DEFAULT_DATA_DIR = Path("data/ui")
SEND_DATE = date(2026, 9, 27)
FINAL_LINE = (
    "Churn probability aur zone nahi badle, kyunke data se sabit nahi ke offer churn kam karta hai."
)
REQUIRED_OFFER_COLUMNS = (
    "customer_id",
    "offer_id",
    "offer_type",
    "group",
    "sent_date",
    "final_action",
)
OFFER_OUTCOMES = (
    (
        "Recharge (7 days)",
        "uplift_recharge_amount_7d",
        "ci_recharge_amount_7d_low",
        "ci_recharge_amount_7d_high",
    ),
    (
        "Spend (14 days)",
        "uplift_spend_14d",
        "ci_spend_14d_low",
        "ci_spend_14d_high",
    ),
    (
        "Churn (30 days)",
        "uplift_churned_30d",
        "ci_churned_30d_low",
        "ci_churned_30d_high",
    ),
)


def _require_columns(frame: pd.DataFrame, columns: tuple[str, ...], name: str) -> None:
    missing = set(columns).difference(frame.columns)
    if missing:
        raise ValueError(f"{name} is missing required columns: {sorted(missing)}")


def _offer_analysis_row(
    summary: pd.DataFrame,
    offer_type: str,
) -> tuple[pd.Series, list[str]]:
    outcome_columns = tuple(
        column for _, *columns in OFFER_OUTCOMES for column in columns
    )
    _require_columns(
        summary,
        ("offer_type", "acceptance_rate", *outcome_columns),
        "offers_summary",
    )
    offer_types = sorted(summary["offer_type"].dropna().astype(str).unique())
    if offer_type not in offer_types:
        raise ValueError(
            f"Unknown offer type {offer_type!r}; available types: {offer_types}"
        )

    acceptance_rates = pd.to_numeric(summary["acceptance_rate"], errors="coerce")
    rows = summary.loc[
        summary["offer_type"].eq(offer_type) & acceptance_rates.notna()
    ]
    if len(rows) != 1:
        raise ValueError(
            f"Expected one analysis row for offer type {offer_type}, found {len(rows)}"
        )
    return rows.iloc[0], offer_types


def _numeric_value(row: pd.Series, column: str) -> float | None:
    value = pd.to_numeric(row.get(column), errors="coerce")
    if pd.isna(value):
        return None
    return float(value)


def _format_number(value: float | None) -> str:
    return "N/A" if value is None else f"{value:+.6f}"


def _verdict(low: float | None, high: float | None) -> str:
    if low is None or high is None:
        return "no clear effect"
    if (low > 0 and high > 0) or (low < 0 and high < 0):
        return "clear"
    return "no clear effect"


def _print_analysis(offer_type: str, row: pd.Series) -> None:
    acceptance_rate = _numeric_value(row, "acceptance_rate")
    acceptance_text = (
        "N/A" if acceptance_rate is None else f"{acceptance_rate:.2%}"
    )
    print(f"Acceptance rate ({offer_type}): {acceptance_text}")
    for label, uplift_column, low_column, high_column in OFFER_OUTCOMES:
        uplift = _numeric_value(row, uplift_column)
        low = _numeric_value(row, low_column)
        high = _numeric_value(row, high_column)
        print(
            f"{label} difference vs control: {_format_number(uplift)}; "
            f"95% range [{_format_number(low)}, {_format_number(high)}]; "
            f"verdict: {_verdict(low, high)}"
        )
    print(FINAL_LINE)


def _default_customer(
    overview: pd.DataFrame,
    offers: pd.DataFrame,
) -> str:
    _require_columns(
        overview,
        ("customer_id", "current_status", "zone"),
        "customer_overview",
    )
    _require_columns(offers, ("customer_id", "final_action"), "customer_offers")
    open_customers = set(
        offers.loc[offers["final_action"].eq("OPEN"), "customer_id"].dropna()
    )
    candidates = overview.loc[
        overview["current_status"].eq("ACTIVE")
        & overview["zone"].eq("RED")
        & ~overview["customer_id"].isin(open_customers),
        "customer_id",
    ].dropna()
    customer_ids = sorted(candidates.astype(str).unique())
    if not customer_ids:
        raise ValueError(
            "No ACTIVE RED customer without an OPEN offer is available"
        )
    return customer_ids[0]


def _result_customer(
    customer_id: str | None,
    offer_type: str,
    offers: pd.DataFrame,
    data_dir: Path,
) -> str:
    if customer_id is not None:
        return customer_id
    _require_columns(offers, REQUIRED_OFFER_COLUMNS, "customer_offers")
    state_customer = read_state(data_dir).get("customer_id")
    if state_customer is not None:
        state_offer_id = f"OFR-{state_customer}-DEMO-{offer_type}"
        if offers["offer_id"].eq(state_offer_id).any():
            return str(state_customer)

    matching = offers.loc[
        offers["offer_type"].eq(offer_type)
        & offers["offer_id"].astype(str).str.endswith(f"-DEMO-{offer_type}"),
        "customer_id",
    ].dropna()
    customer_ids = sorted(matching.astype(str).unique())
    if len(customer_ids) == 1:
        return customer_ids[0]
    if len(customer_ids) > 1:
        raise ValueError(
            f"Multiple demo offers exist for {offer_type}; specify --customer"
        )
    raise ValueError(
        f"No sent demo offer found for {offer_type}; run stage send first"
    )


def _validate_active_customer(
    overview: pd.DataFrame,
    customer_id: str,
) -> None:
    _require_columns(
        overview,
        ("customer_id", "current_status"),
        "customer_overview",
    )
    rows = overview.loc[overview["customer_id"].eq(customer_id)]
    if len(rows) != 1:
        raise ValueError(
            f"Expected one customer {customer_id} in customer_overview, found {len(rows)}"
        )
    if rows.iloc[0]["current_status"] != "ACTIVE":
        raise ValueError(f"Customer is not ACTIVE: {customer_id}")


def customer_offer(
    customer_id: str | None = None,
    offer_type: str = DEFAULT_OFFER_TYPE,
    stage: str = "send",
    outcome: str = "auto",
    data_dir: Path = DEFAULT_DATA_DIR,
) -> str:
    if stage not in {"send", "result"}:
        raise ValueError("stage must be 'send' or 'result'")
    if outcome not in {"accepted", "expired", "auto"}:
        raise ValueError("outcome must be 'accepted', 'expired' or 'auto'")

    data_dir = Path(data_dir)
    offers_original = read_parquet(data_dir, "customer_offers.parquet")
    summary = read_parquet(data_dir, "offers_summary.parquet")
    analysis_row, _ = _offer_analysis_row(summary, offer_type)
    _require_columns(offers_original, REQUIRED_OFFER_COLUMNS, "customer_offers")
    offer_id = None

    if stage == "send":
        overview = read_parquet(data_dir, "customer_overview.parquet")
        selected_customer = (
            customer_id
            if customer_id is not None
            else _default_customer(overview, offers_original)
        )
        _validate_active_customer(overview, selected_customer)
        existing_open_offer = (
            offers_original["customer_id"].eq(selected_customer)
            & offers_original["final_action"].eq("OPEN")
        )
        if existing_open_offer.any():
            raise ValueError(
                f"Customer {selected_customer} already has an OPEN offer"
            )
        offer_id = f"OFR-{selected_customer}-DEMO-{offer_type}"
        if offers_original["offer_id"].eq(offer_id).any():
            raise ValueError(f"Demo offer already exists: {offer_id}")

        ensure_backup(data_dir, required_files=())
        updated = append_records(
            offers_original.copy(),
            [
                {
                    "customer_id": selected_customer,
                    "offer_id": offer_id,
                    "offer_type": offer_type,
                    "group": "treatment",
                    "sent_date": SEND_DATE,
                    "final_action": "OPEN",
                }
            ],
        )
        write_parquet(
            restore_dtypes(updated, offers_original),
            data_dir / "customer_offers.parquet",
        )
    else:
        selected_customer = _result_customer(
            customer_id, offer_type, offers_original, data_dir
        )
        offer_id = f"OFR-{selected_customer}-DEMO-{offer_type}"
        matches = offers_original.index[offers_original["offer_id"].eq(offer_id)]
        if len(matches) != 1:
            raise ValueError(
                f"No sent demo offer found for customer {selected_customer} "
                f"and type {offer_type}; run stage send first"
            )
        offer_index = matches[0]
        if offers_original.at[offer_index, "offer_type"] != offer_type:
            raise ValueError(f"Demo offer type does not match: {offer_id}")

        acceptance_rate = _numeric_value(analysis_row, "acceptance_rate")
        if outcome == "auto":
            if acceptance_rate is None or not 0 <= acceptance_rate <= 1:
                raise ValueError(
                    f"Acceptance rate is unavailable for offer type {offer_type}"
                )
            seed = f"{selected_customer}{offer_type}"
            action = (
                "ACCEPTED"
                if random.Random(seed).random() < acceptance_rate
                else "EXPIRED"
            )
        else:
            action = "ACCEPTED" if outcome == "accepted" else "EXPIRED"

        ensure_backup(data_dir, required_files=())
        updated = offers_original.copy()
        updated.at[offer_index, "final_action"] = action
        write_parquet(
            restore_dtypes(updated, offers_original),
            data_dir / "customer_offers.parquet",
        )

    write_customer_state(data_dir, selected_customer)
    print(f"Customer ID: {selected_customer}")
    print(f"Offer ID: {offer_id}")
    if stage == "send":
        print("Offer sent; final_action: OPEN")
    else:
        print(f"Offer result; final_action: {action}")
    _print_analysis(offer_type, analysis_row)
    return selected_customer


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Create or complete a reversible customer offer demo"
    )
    parser.add_argument("--customer", help="Customer ID; defaults to an eligible ACTIVE RED customer")
    parser.add_argument("--offer-type", default=DEFAULT_OFFER_TYPE)
    parser.add_argument("--stage", choices=("send", "result"), required=True)
    parser.add_argument(
        "--outcome",
        choices=("accepted", "expired", "auto"),
        default="auto",
    )
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    args = parser.parse_args()
    customer_offer(
        args.customer,
        args.offer_type,
        args.stage,
        args.outcome,
        args.data_dir,
    )


if __name__ == "__main__":
    main()

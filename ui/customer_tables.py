from __future__ import annotations

import argparse
from datetime import date, timedelta
from pathlib import Path
from typing import Iterable

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds

from live.atomic import write_parquet_atomic
from live.io import read_silver_parquet, silver_table_paths
from ui.zones import rank_zone

SILVER_DIR = Path("data/silver")
UI_DIR = Path("data/ui")
USAGE_COLUMNS = (
    "customer_id",
    "tower_id",
    "event_date",
    "band",
    "total_data_mb",
    "total_call_min",
    "sms_count",
    "total_spend",
    "dropped_calls",
)


def _require_columns(
    columns: Iterable[str], required: Iterable[str], table_name: str
) -> None:
    missing = set(required).difference(columns)
    if missing:
        raise ValueError(f"{table_name} is missing required columns: {sorted(missing)}")


def _read_parquet(
    path: Path, columns: Iterable[str], table_name: str
) -> pd.DataFrame:
    frame = pd.read_parquet(path, columns=list(columns), engine="pyarrow")
    _require_columns(frame.columns, columns, table_name)
    return frame


def _max_usage_date(silver_dir: Path) -> date:
    dates = []
    for usage_path in silver_table_paths(silver_dir, "fact_usage"):
        for partition in usage_path.glob("event_date=*"):
            if partition.is_dir():
                dates.append(date.fromisoformat(partition.name.split("=", 1)[1]))
    if not dates:
        raise ValueError(
            f"{silver_dir / 'fact_usage'} contains no event_date partitions"
        )
    return max(dates)


def _read_recent_usage(usage_path: Path, start_date: date, end_date: date) -> pd.DataFrame:
    dataset = ds.dataset(
        str(usage_path),
        format="parquet",
        partitioning="hive",
    )
    _require_columns(dataset.schema.names, USAGE_COLUMNS, "fact_usage")
    event_date_type = dataset.schema.field("event_date").type
    event_date_field = ds.field("event_date")
    if pa.types.is_string(event_date_type) or pa.types.is_large_string(event_date_type):
        lower_bound = start_date.isoformat()
        upper_bound = end_date.isoformat()
    elif pa.types.is_date(event_date_type):
        lower_bound = start_date
        upper_bound = end_date
    else:
        raise ValueError(
            "fact_usage.event_date must be a string or date partition column"
        )

    table = dataset.to_table(
        columns=list(USAGE_COLUMNS),
        filter=(event_date_field >= lower_bound) & (event_date_field <= upper_bound),
    )
    return table.to_pandas()


def _build_overview(
    dim_customer: pd.DataFrame,
    customers_current: pd.DataFrame,
    churn_scores: pd.DataFrame,
) -> pd.DataFrame:
    customer_columns = [
        "customer_id",
        "city",
        "segment",
        "arpu_band",
        "device_type",
        "signup_date",
        "home_tower_id",
    ]
    _require_columns(dim_customer.columns, customer_columns, "dim_customer")
    _require_columns(
        customers_current.columns,
        ["customer_id", "status"],
        "customers_current",
    )
    _require_columns(
        churn_scores.columns,
        ["customer_id", "churn_probability", "risk_band", "score_as_of"],
        "churn_scores",
    )

    customers = dim_customer[customer_columns].copy()
    current = customers_current[["customer_id", "status"]].rename(
        columns={"status": "current_status"}
    )
    if customers["customer_id"].duplicated().any():
        raise ValueError("dim_customer contains duplicate customer_id values")
    if current["customer_id"].duplicated().any():
        raise ValueError("customers_current contains duplicate customer_id values")
    if churn_scores["customer_id"].duplicated().any():
        raise ValueError("churn_scores contains duplicate customer_id values")
    score_dates = pd.to_datetime(churn_scores["score_as_of"], errors="raise")
    if score_dates.isna().any() or score_dates.dt.normalize().nunique() != 1:
        raise ValueError("churn_scores must contain one non-null score_as_of date")
    score_as_of = score_dates.iloc[0].date()

    overview = customers.merge(current, on="customer_id", how="left", validate="one_to_one")
    if overview["current_status"].isna().any():
        raise ValueError("customers_current is missing customer status values")
    allowed_statuses = {"ACTIVE", "SUSPENDED", "CHURNED"}
    invalid_statuses = set(overview["current_status"]) - allowed_statuses
    if invalid_statuses:
        raise ValueError(f"Unexpected customer statuses: {sorted(invalid_statuses)}")

    scores = churn_scores[
        ["customer_id", "churn_probability", "risk_band"]
    ].copy()
    if scores["churn_probability"].isna().any():
        raise ValueError("churn_scores contains null probability values")

    overview = overview.merge(scores, on="customer_id", how="left", validate="one_to_one")
    overview.loc[
        ~overview["current_status"].eq("ACTIVE"), ["churn_probability", "risk_band"]
    ] = None
    overview = rank_zone(overview)
    overview["score_as_of"] = score_as_of
    return overview[
        [
            "customer_id",
            "city",
            "segment",
            "arpu_band",
            "device_type",
            "signup_date",
            "current_status",
            "churn_probability",
            "risk_band",
            "zone",
            "score_as_of",
            "home_tower_id",
        ]
    ]


def _build_journey(
    customer_ids: pd.Series,
    customers_current: pd.DataFrame,
    status_history: pd.DataFrame,
    lifecycle_events: pd.DataFrame,
) -> pd.DataFrame:
    _require_columns(
        status_history.columns,
        ["customer_id", "valid_from"],
        "customer_status_history",
    )
    _require_columns(
        lifecycle_events.columns,
        ["customer_id", "from_status", "to_status", "event_date"],
        "fact_lifecycle_events",
    )

    history = status_history.copy()
    history["valid_from"] = pd.to_datetime(history["valid_from"], errors="raise")
    first_status = history.groupby("customer_id")["valid_from"].min().rename(
        "first_status_date"
    )

    lifecycle = lifecycle_events.copy()
    lifecycle["event_date"] = pd.to_datetime(
        lifecycle["event_date"], errors="raise"
    )
    times_suspended = (
        lifecycle.loc[lifecycle["to_status"].eq("SUSPENDED")]
        .groupby("customer_id")
        .size()
        .rename("times_suspended")
    )
    reactivation_events = lifecycle.loc[
        lifecycle["from_status"].eq("SUSPENDED")
        & lifecycle["to_status"].eq("REACTIVATED")
    ]
    times_reactivated = (
        reactivation_events.groupby("customer_id")
        .size()
        .rename("times_reactivated")
    )
    churned_dates = (
        lifecycle.loc[lifecycle["to_status"].eq("CHURNED")]
        .groupby("customer_id")["event_date"]
        .min()
        .rename("churned_date")
    )

    journey = pd.DataFrame({"customer_id": customer_ids.drop_duplicates()})
    journey = journey.join(first_status, on="customer_id")
    journey = journey.join(times_suspended, on="customer_id")
    journey = journey.join(times_reactivated, on="customer_id")
    journey = journey.join(churned_dates, on="customer_id")
    journey["times_suspended"] = journey["times_suspended"].fillna(0).astype(int)
    journey["times_reactivated"] = journey["times_reactivated"].fillna(0).astype(int)
    journey["is_reactivated"] = journey["times_reactivated"].gt(0)
    journey = journey.merge(
        customers_current[["customer_id", "status"]].rename(
            columns={"status": "current_status"}
        ),
        on="customer_id",
        how="left",
        validate="one_to_one",
    )
    return journey[
        [
            "customer_id",
            "times_suspended",
            "times_reactivated",
            "is_reactivated",
            "churned_date",
            "first_status_date",
            "current_status",
        ]
    ]


def _build_daily_usage(
    usage: pd.DataFrame, recharge: pd.DataFrame
) -> pd.DataFrame:
    _require_columns(usage.columns, USAGE_COLUMNS, "fact_usage")
    _require_columns(
        recharge.columns,
        ["customer_id", "event_date", "amount_pkr"],
        "fact_recharge",
    )
    usage = usage.copy()
    recharge = recharge.copy()
    usage["event_date"] = pd.to_datetime(usage["event_date"], errors="raise").dt.date
    recharge["event_date"] = pd.to_datetime(
        recharge["event_date"], errors="raise"
    ).dt.date

    daily_usage = (
        usage.groupby(["customer_id", "event_date"], as_index=False)
        .agg(
            data_mb=("total_data_mb", "sum"),
            call_min=("total_call_min", "sum"),
            sms=("sms_count", "sum"),
            spend=("total_spend", "sum"),
            dropped_calls=("dropped_calls", "sum"),
        )
    )
    daily_recharge = (
        recharge.groupby(["customer_id", "event_date"], as_index=False)
        .agg(recharge_amount=("amount_pkr", "sum"))
    )
    daily = daily_usage.merge(
        daily_recharge,
        on=["customer_id", "event_date"],
        how="outer",
        validate="one_to_one",
    )
    measure_columns = [
        "data_mb",
        "call_min",
        "sms",
        "spend",
        "dropped_calls",
        "recharge_amount",
    ]
    daily[measure_columns] = daily[measure_columns].fillna(0)
    return daily[
        ["customer_id", "event_date", *measure_columns]
    ].sort_values(["customer_id", "event_date"], kind="stable").reset_index(drop=True)


def _build_tower_serving(usage: pd.DataFrame) -> pd.DataFrame:
    columns = ["customer_id", "tower_id", "bands_served_30d", "share"]
    if usage.empty:
        return pd.DataFrame(columns=columns)
    served = usage.dropna(subset=["customer_id", "tower_id", "band"])
    serving = (
        served.groupby(["customer_id", "tower_id"], as_index=False)
        .agg(bands_served_30d=("band", "nunique"))
    )
    totals = serving.groupby("customer_id")["bands_served_30d"].transform("sum")
    serving["share"] = serving["bands_served_30d"] / totals
    return serving[columns].sort_values(
        ["customer_id", "tower_id"], kind="stable"
    ).reset_index(drop=True)


def _build_city_summary(
    overview: pd.DataFrame,
    journey: pd.DataFrame,
    daily: pd.DataFrame,
) -> pd.DataFrame:
    spend = daily.groupby("customer_id")["spend"].sum().rename("_spend_30d")
    customers = overview.merge(
        journey[["customer_id", "is_reactivated"]],
        on="customer_id",
        how="left",
        validate="one_to_one",
    ).join(spend, on="customer_id")
    customers["_spend_30d"] = customers["_spend_30d"].fillna(0)
    summary = (
        customers.groupby("city", dropna=False)
        .agg(
            customers=("customer_id", "nunique"),
            active=("current_status", lambda values: values.eq("ACTIVE").sum()),
            suspended=(
                "current_status",
                lambda values: values.eq("SUSPENDED").sum(),
            ),
            churned=("current_status", lambda values: values.eq("CHURNED").sum()),
            reactivated=("is_reactivated", "sum"),
            red=("zone", lambda values: values.eq("RED").sum()),
            amber=("zone", lambda values: values.eq("AMBER").sum()),
            green=("zone", lambda values: values.eq("GREEN").sum()),
            avg_spend_30d=("_spend_30d", "mean"),
        )
        .reset_index()
    )
    summary["churn_rate"] = summary["churned"] / summary["customers"]
    return summary[
        [
            "city",
            "customers",
            "active",
            "suspended",
            "churned",
            "reactivated",
            "churn_rate",
            "red",
            "amber",
            "green",
            "avg_spend_30d",
        ]
    ].sort_values("city", na_position="last", kind="stable").reset_index(drop=True)


def build_customer_tables(
    silver_dir: Path = SILVER_DIR,
    ui_dir: Path = UI_DIR,
    as_of_date: date | str | None = None,
) -> dict[str, pd.DataFrame]:
    silver_dir = Path(silver_dir)
    ui_dir = Path(ui_dir)
    if isinstance(as_of_date, str):
        as_of_date = date.fromisoformat(as_of_date)
    if as_of_date is None:
        as_of_date = _max_usage_date(silver_dir)
    window_start = as_of_date - timedelta(days=29)
    has_incremental_sidecar = (silver_dir / "_incremental").exists()

    dim_customer = _read_parquet(
        silver_dir / "dim_customer",
        [
            "customer_id",
            "city",
            "segment",
            "arpu_band",
            "device_type",
            "signup_date",
            "home_tower_id",
        ],
        "dim_customer",
    )
    customers_current = _read_parquet(
        silver_dir / "customers_current",
        ["customer_id", "status", "churn_date"],
        "customers_current",
    )
    status_history = _read_parquet(
        silver_dir / "customer_status_history",
        ["customer_id", "valid_from"],
        "customer_status_history",
    )
    if has_incremental_sidecar:
        lifecycle_events = read_silver_parquet(
            silver_dir,
            "fact_lifecycle_events",
            columns=["customer_id", "from_status", "to_status", "event_date"],
        )
    else:
        lifecycle_events = _read_parquet(
            silver_dir / "fact_lifecycle_events",
            ["customer_id", "from_status", "to_status", "event_date"],
            "fact_lifecycle_events",
        )
    churn_scores = _read_parquet(
        ui_dir / "churn_scores.parquet",
        ["customer_id", "churn_probability", "risk_band", "score_as_of"],
        "churn_scores",
    )
    if has_incremental_sidecar:
        usage = read_silver_parquet(
            silver_dir,
            "fact_usage",
            columns=USAGE_COLUMNS,
            start_date=window_start,
            end_date=as_of_date,
        )
    else:
        usage = _read_recent_usage(
            silver_dir / "fact_usage",
            window_start,
            as_of_date,
        )
    _require_columns(usage.columns, USAGE_COLUMNS, "fact_usage")
    if has_incremental_sidecar:
        recharge = read_silver_parquet(
            silver_dir,
            "fact_recharge",
            columns=["customer_id", "event_date", "amount_pkr"],
            start_date=window_start,
            end_date=as_of_date,
        )
    else:
        recharge = _read_parquet(
            silver_dir / "fact_recharge",
            ["customer_id", "event_date", "amount_pkr"],
            "fact_recharge",
        )
    recharge["event_date"] = pd.to_datetime(
        recharge["event_date"], errors="raise"
    ).dt.date
    recharge = recharge.loc[
        recharge["event_date"].between(window_start, as_of_date)
    ]
    offers = _read_parquet(
        silver_dir / "offers",
        [
            "customer_id",
            "offer_id",
            "offer_type",
            "group",
            "sent_date",
            "final_action",
        ],
        "offers",
    )

    overview = _build_overview(dim_customer, customers_current, churn_scores)
    journey = _build_journey(
        dim_customer["customer_id"],
        customers_current,
        status_history,
        lifecycle_events,
    )
    daily = _build_daily_usage(usage, recharge)
    tower_serving = _build_tower_serving(usage)
    city_summary = _build_city_summary(overview, journey, daily)
    customer_offers = offers[
        [
            "customer_id",
            "offer_id",
            "offer_type",
            "group",
            "sent_date",
            "final_action",
        ]
    ].sort_values(
        ["customer_id", "sent_date", "offer_id"], na_position="last", kind="stable"
    ).reset_index(drop=True)

    tables = {
        "customer_overview": overview,
        "customer_city_summary": city_summary,
        "customer_journey": journey,
        "customer_daily_30d": daily,
        "customer_tower_serving": tower_serving,
        "customer_offers": customer_offers,
    }
    ui_dir.mkdir(parents=True, exist_ok=True)
    for table_name, frame in tables.items():
        write_parquet_atomic(
            frame,
            ui_dir / f"{table_name}.parquet",
            engine="pyarrow",
            index=False,
        )
    return tables


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build customer UI tables")
    parser.add_argument("--as-of-date")
    args = parser.parse_args(argv)
    requested_date = date.fromisoformat(args.as_of_date) if args.as_of_date else None
    build_customer_tables(
        silver_dir=SILVER_DIR,
        ui_dir=UI_DIR,
        as_of_date=requested_date,
    )


if __name__ == "__main__":
    main()

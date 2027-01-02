from __future__ import annotations

import math

import numpy as np
import pandas as pd


def rank_zone(customers: pd.DataFrame) -> pd.DataFrame:
    result = customers.copy()
    status = (
        result["current_status"].astype("string").str.upper().fillna("")
        if "current_status" in result.columns
        else pd.Series("", index=result.index, dtype="string")
    )
    probability = (
        pd.to_numeric(result["churn_probability"], errors="coerce")
        if "churn_probability" in result.columns
        else pd.Series(np.nan, index=result.index, dtype=float)
    )
    zones = pd.Series("NOT_SCORED", index=result.index, dtype="string")
    zones.loc[status.eq("SUSPENDED")] = "SUSPENDED"
    zones.loc[status.eq("CHURNED")] = "CHURNED"

    scored = status.eq("ACTIVE") & probability.notna()
    positions = np.flatnonzero(scored.to_numpy())
    if len(positions):
        ranks = probability.iloc[positions].rank(
            method="first",
            ascending=False,
        ).to_numpy()
        red_limit = math.ceil(len(positions) * 0.10)
        amber_limit = math.ceil(len(positions) * 0.30)
        zones.iloc[positions] = np.where(
            ranks <= red_limit,
            "RED",
            np.where(ranks <= amber_limit, "AMBER", "GREEN"),
        )
    result["zone"] = zones
    return result


def zone_probability_summary(
    customers: pd.DataFrame,
) -> tuple[float, float, float] | None:
    """Return RED/AMBER probability minima and the scored-active mean."""
    required = {"current_status", "churn_probability"}
    if customers.empty or not required.issubset(customers.columns):
        return None

    ranked = rank_zone(customers)
    status = customers["current_status"].astype("string").str.upper().fillna("")
    probability = pd.to_numeric(customers["churn_probability"], errors="coerce")
    active_scored = status.eq("ACTIVE") & probability.notna()
    red = probability.loc[active_scored & ranked["zone"].eq("RED")]
    amber = probability.loc[active_scored & ranked["zone"].eq("AMBER")]
    if red.empty or amber.empty:
        return None

    return (
        float(red.min()),
        float(amber.min()),
        float(probability.loc[active_scored].mean()),
    )

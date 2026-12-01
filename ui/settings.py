"""Shared UI configuration. apni site ke paths yahin badlo."""
from __future__ import annotations

import os
from pathlib import Path

API_BASE_URL = os.getenv("API_BASE_URL", "http://127.0.0.1:8000").rstrip("/")
UI_DATA_DIR = Path("data/ui")

PARQUET_FILES = {
    "tower_status": "tower_status.parquet",
    "tower_performance": "tower_performance.parquet",
    "tower_profile": "tower_profile.parquet",
    "tower_profile_daily": "tower_profile_daily.parquet",
    "tower_alert_report": "tower_alert_report.parquet",
    "tower_alert_impact": "tower_alert_impact.parquet",
    "tower_alerts_combined": "tower_alerts_combined.parquet",
    "tower_alerts_history": "tower_alerts_history.parquet",
    "tower_risk": "tower_risk.parquet",
    "tower_risk_ml": "tower_risk_ml.parquet",
    "towers": "towers.parquet",
    "tower_metrics": "tower_metrics.parquet",
    "customers": "customers.parquet",
    "status_history": "status_history.parquet",
    "customer_overview": "customer_overview.parquet",
    "customer_city_summary": "customer_city_summary.parquet",
    "customer_journey": "customer_journey.parquet",
    "customer_daily_30d": "customer_daily_30d.parquet",
    "customer_tower_serving": "customer_tower_serving.parquet",
    "customer_offers": "customer_offers.parquet",
    "churn_scores": "churn_scores.parquet",
    "offers_summary": "offers_summary.parquet",
    "group_churn": "group_churn.parquet",
    "outages": "outages.parquet",
    "alert_context": "alert_context.parquet",
    "pipeline": "pipeline.parquet",
    "usage_daily": "usage_daily.parquet",
    "teams": "teams.parquet",
}

RED = HIGH = "#c0392b"
AMBER = MEDIUM = "#e08e0b"
GREEN = LOW = "#2e8b57"
NEUTRAL = SLATE = "#64748b"

STATUS_COLORS = {
    "DOWN": RED,
    "ALERT_HIGH": RED,
    "HIGH": HIGH,
    "ALERT_MEDIUM": AMBER,
    "MEDIUM": MEDIUM,
    "ALERT_LOW": GREEN,
    "LOW": LOW,
    "WORKING": GREEN,
    "OPEN": RED,
    "ACKNOWLEDGED": AMBER,
    "RESOLVED": GREEN,
}

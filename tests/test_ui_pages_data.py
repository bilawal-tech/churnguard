import os
from datetime import datetime

import pandas as pd

from ui.data import (
    aggregate_tower_status_counts,
    data_as_of_caption,
    filter_alerts,
    filter_towers,
    load_parquet,
)
from ui.settings import LOW, LOW_ALERT, STATUS_COLORS as SETTINGS_STATUS_COLORS
from ui.views._components import BADGE_ICONS
from ui.views.alerts import alert_kpi_values
from ui.views.overview import (
    SEVERITY_COLORS,
    STATUS_COLORS as OVERVIEW_STATUS_COLORS,
)
from ui.views.towers import STATUS_COLORS as TOWER_STATUS_COLORS, tower_kpi_values


def test_tower_status_colors_are_distinct_and_severity_low_stays_green():
    tower_statuses = ("WORKING", "ALERT_LOW", "ALERT_MEDIUM", "ALERT_HIGH", "DOWN")
    for colors in (
        SETTINGS_STATUS_COLORS,
        TOWER_STATUS_COLORS,
        OVERVIEW_STATUS_COLORS,
    ):
        assert colors["ALERT_LOW"] == LOW_ALERT
        assert len({colors[status] for status in tower_statuses}) == len(tower_statuses)
    assert SEVERITY_COLORS["LOW"] == LOW
    assert BADGE_ICONS["ALERT_LOW"] == "\U0001F7E1"


def test_tower_filters_apply_city_zone_and_status():
    towers = pd.DataFrame(
        [
            {"tower_id": "T1", "city": "Karachi", "zone": "South", "status": "WORKING"},
            {"tower_id": "T2", "city": "Karachi", "zone": "North", "status": "DOWN"},
            {"tower_id": "T3", "city": "Lahore", "zone": "South", "status": "WORKING"},
        ]
    )

    result = filter_towers(towers, city="Karachi", zone="North", status="DOWN")

    assert result["tower_id"].tolist() == ["T2"]


def test_field_alert_filter_exposes_only_own_team():
    alerts = pd.DataFrame(
        [
            {"alert_id": "A1", "team_id": "FT0101", "status": "OPEN", "severity": "HIGH"},
            {"alert_id": "A2", "team_id": "FT0202", "status": "OPEN", "severity": "HIGH"},
        ]
    )

    result = filter_alerts(alerts, role="field", team_id="FT0101")

    assert result["alert_id"].tolist() == ["A1"]


def test_alert_filters_apply_status_and_severity():
    alerts = pd.DataFrame(
        [
            {"alert_id": "A1", "status": "OPEN", "severity": "HIGH"},
            {"alert_id": "A2", "status": "OPEN", "severity": "LOW"},
            {"alert_id": "A3", "status": "RESOLVED", "severity": "HIGH"},
        ]
    )

    result = filter_alerts(alerts, status="OPEN", severity="HIGH")

    assert result["alert_id"].tolist() == ["A1"]


def test_field_alert_filter_without_team_returns_no_alerts():
    alerts = pd.DataFrame([{"alert_id": "A1", "team_id": "FT0101"}])

    assert filter_alerts(alerts, role="field").empty


def test_tower_status_aggregate_includes_zero_count_statuses():
    towers = pd.DataFrame({"status": ["WORKING", "DOWN", "WORKING"]})

    result = aggregate_tower_status_counts(towers).set_index("status")["count"]

    assert result["WORKING"] == 2
    assert result["DOWN"] == 1
    assert result["ALERT_HIGH"] == 0


def test_tower_kpis_count_towers_by_status_and_format_values():
    towers = pd.DataFrame(
        {
            "tower_id": [f"T{i}" for i in range(1002)],
            "status": ["WORKING"] * 1000 + ["ALERT_HIGH", "DOWN"],
            "uptime_pct": [97.0] * 1002,
        }
    )

    assert tower_kpi_values(towers) == {
        "Total towers": "1,002",
        "Working": "1,000",
        "On alert": "1",
        "Down": "1",
        "Average uptime": "97.0%",
    }


def test_tower_average_uptime_is_na_when_missing():
    towers = pd.DataFrame(
        [{"tower_id": "T1", "status": "WORKING", "uptime_pct": None}]
    )

    assert tower_kpi_values(towers)["Average uptime"] == "N/A"


def test_tower_average_uptime_is_the_mean():
    towers = pd.DataFrame(
        [
            {"tower_id": "T1", "status": "WORKING", "uptime_pct": 98.2},
            {"tower_id": "T2", "status": "DOWN", "uptime_pct": 99.0},
        ]
    )

    assert tower_kpi_values(towers)["Average uptime"] == "98.6%"


def test_alert_kpis_count_high_severity_only_when_open():
    alerts = pd.DataFrame(
        [
            {"status": "OPEN", "severity": "HIGH"},
            {"status": "OPEN", "severity": "LOW"},
            {"status": "ACKNOWLEDGED", "severity": "HIGH"},
            {"status": "RESOLVED", "severity": "HIGH"},
        ]
    )

    assert alert_kpi_values(alerts) == {
        "Open": "2",
        "Acknowledged": "1",
        "Resolved": "1",
        "High severity open": "1",
    }


def test_alert_kpis_show_na_when_source_column_is_missing():
    values = alert_kpi_values(pd.DataFrame({"status": ["OPEN"]}))

    assert values["Open"] == "1"
    assert values["High severity open"] == "N/A"


def test_missing_parquet_returns_empty_dataframe(tmp_path):
    result = load_parquet("tower_status", tmp_path)

    assert isinstance(result, pd.DataFrame)
    assert result.empty


def test_data_as_of_caption_uses_score_date_and_file_mtime(tmp_path):
    overview_path = tmp_path / "customer_overview.parquet"
    pd.DataFrame({"score_as_of": ["2026-12-10"]}).to_parquet(
        overview_path, index=False
    )
    modified_at = pd.Timestamp("2026-12-14 15:02").timestamp()
    os.utime(overview_path, (modified_at, modified_at))

    result = data_as_of_caption(tmp_path)

    expected_update = datetime.fromtimestamp(modified_at).astimezone()
    assert result == (
        f"Data as of 2026-12-10 · files updated "
        f"{expected_update:%Y-%m-%d %H:%M}"
    )


def test_data_as_of_caption_is_hidden_when_overview_is_missing(tmp_path):
    assert data_as_of_caption(tmp_path) is None

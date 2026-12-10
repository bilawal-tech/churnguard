import json

from live.report import load_metrics, print_report


def test_report_handles_legacy_lines_and_summarizes_new_cycle_metrics(
    tmp_path, capsys
):
    metrics_path = tmp_path / "metrics.jsonl"
    records = [
        {
            "cycle": 1,
            "stage": "ui_data",
            "seconds": 0.0,
            "events_count": 100,
            "events_per_sec": None,
            "event_to_ui_seconds": 6_220_800,
        },
        {
            "cycle": 2,
            "stage": "ui_data",
            "seconds": 0.0,
            "events_count": 100,
            "events_per_sec": None,
            "latency_seconds": 2.0,
            "total_cycle_seconds": 10.0,
            "simulator_generation_seconds": 3.0,
            "intentional_wait_seconds": 4.0,
        },
        {
            "cycle": 3,
            "stage": "ui_data",
            "seconds": 0.0,
            "events_count": 100,
            "events_per_sec": None,
            "latency_seconds": 4.0,
            "total_cycle_seconds": 14.0,
            "simulator_generation_seconds": 5.0,
            "intentional_wait_seconds": 8.0,
        },
    ]
    metrics_path.write_text(
        "".join(json.dumps(record) + "\n" for record in records),
        encoding="utf-8",
    )

    print_report(load_metrics(metrics_path))

    output = capsys.readouterr().out
    assert "latency_seconds (simulator end to ui_data end): median=3.00, max=4.00" in output
    assert "total_cycle_seconds (simulator start to ui_data end): median=12.00, max=14.00" in output
    assert "simulator generation (sleep ke bina) seconds: median=4.00, max=5.00" in output
    assert "intentional wait seconds: median=6.00, max=8.00" in output
    assert "6220800" not in output
    ui_line = next(line for line in output.splitlines() if line.startswith("ui_data"))
    assert "n/a" in ui_line

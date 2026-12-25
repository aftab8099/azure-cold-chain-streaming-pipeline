import json
from pathlib import Path

from src.generate_events import generate_events
from src.run_pipeline import run

ROOT = Path(__file__).resolve().parent.parent


def test_generator_is_deterministic():
    assert generate_events(seed=42) == generate_events(seed=42)


def test_full_run_reconciles():
    summary = run()
    accounted = (
        summary["silver_readings"]
        + summary["duplicates_dropped"]
        + summary["late_dropped_beyond_watermark"]
        + summary["quarantined_malformed"]
    )
    assert accounted == summary["events_generated"]


def test_full_run_expected_counts():
    summary = run()
    assert summary["events_generated"] == 3640
    assert summary["silver_readings"] == 3565
    assert summary["duplicates_dropped"] == 40
    assert summary["late_accepted_within_watermark"] == 30
    assert summary["late_dropped_beyond_watermark"] == 15
    assert summary["quarantined_malformed"] == 20
    assert summary["temperature_breach_alerts"] == 3
    assert summary["sensor_dropout_alerts"] == 1
    assert summary["overall_compliance_pct"] == 97.95
    assert summary["gold_window_rows"] == 716


def test_alerts_file_written():
    run()
    alerts = json.loads((ROOT / "data" / "alerts" / "alerts.json").read_text())
    assert len(alerts) == 4
    assert {a["truck_id"] for a in alerts} == {"T03", "T04", "T05", "T07"}

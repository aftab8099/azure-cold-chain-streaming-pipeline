"""Run the local cold-chain streaming simulation end to end.

Writes medallion-style outputs under data/:
  bronze/events.jsonl        every event as it arrived (raw)
  silver/readings.csv        validated, deduplicated, on-time readings
  gold/window_aggregates.csv 5-minute tumbling-window aggregates per truck
  gold/truck_summary.csv     per-truck compliance summary
  quarantine/events.csv      malformed readings with reasons
  alerts/alerts.json         breach + dropout alerts
  run_log.json               counts for the whole run

In Azure the same flow is: sensors -> Event Hubs -> Stream Analytics or
Databricks Structured Streaming -> ADLS Gen2 (bronze/silver/gold) +
Azure SQL alert store. See docs/architecture.md.
"""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from pathlib import Path

from src.generate_events import generate_events
from src.stream_processor import StreamProcessor, is_breach

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
MICRO_BATCH_SIZE = 100


def _write_csv(path: Path, rows: list[dict], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def run() -> dict:
    events = generate_events(seed=42)

    bronze_path = DATA / "bronze" / "events.jsonl"
    bronze_path.parent.mkdir(parents=True, exist_ok=True)
    with bronze_path.open("w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event) + "\n")

    processor = StreamProcessor()
    for start in range(0, len(events), MICRO_BATCH_SIZE):
        processor.process_batch(events[start : start + MICRO_BATCH_SIZE])
    processor.flush()

    silver = sorted(processor.silver, key=lambda e: (e["event_time"], e["truck_id"]))
    _write_csv(
        DATA / "silver" / "readings.csv",
        silver,
        ["event_id", "device_id", "truck_id", "event_time", "arrival_time",
         "temperature_c", "humidity_pct", "latitude", "longitude", "battery_pct"],
    )
    windows = sorted(
        processor.emitted_windows, key=lambda w: (w["window_start"], w["truck_id"])
    )
    _write_csv(
        DATA / "gold" / "window_aggregates.csv",
        windows,
        ["truck_id", "window_start", "window_end", "reading_count",
         "avg_temperature_c", "min_temperature_c", "max_temperature_c",
         "breach_reading_count", "compliance_pct"],
    )
    _write_csv(
        DATA / "quarantine" / "events.csv",
        processor.quarantine,
        ["event_id", "device_id", "truck_id", "event_time", "temperature_c",
         "humidity_pct", "battery_pct", "quarantine_reason"],
    )

    per_truck: dict[str, dict] = defaultdict(
        lambda: {"readings": 0, "breach_readings": 0, "alerts": 0}
    )
    for event in silver:
        stats = per_truck[event["truck_id"]]
        stats["readings"] += 1
        if is_breach(float(event["temperature_c"])):
            stats["breach_readings"] += 1
    for alert in processor.alerts:
        per_truck[alert["truck_id"]]["alerts"] += 1
    truck_summary = [
        {
            "truck_id": truck,
            "readings": stats["readings"],
            "breach_readings": stats["breach_readings"],
            "compliance_pct": round(
                100.0 * (stats["readings"] - stats["breach_readings"])
                / stats["readings"],
                2,
            ),
            "alerts": stats["alerts"],
        }
        for truck, stats in sorted(per_truck.items())
    ]
    _write_csv(
        DATA / "gold" / "truck_summary.csv",
        truck_summary,
        ["truck_id", "readings", "breach_readings", "compliance_pct", "alerts"],
    )

    alerts_path = DATA / "alerts" / "alerts.json"
    alerts_path.parent.mkdir(parents=True, exist_ok=True)
    alerts_path.write_text(
        json.dumps(processor.alerts, indent=2), encoding="utf-8"
    )

    total_silver = len(silver)
    breach_readings = sum(
        1 for e in silver if is_breach(float(e["temperature_c"]))
    )
    summary = {
        "events_generated": len(events),
        "micro_batches_processed": processor.batches_processed,
        "silver_readings": total_silver,
        "duplicates_dropped": processor.duplicates_dropped,
        "late_accepted_within_watermark": processor.late_accepted,
        "late_dropped_beyond_watermark": processor.late_dropped,
        "quarantined_malformed": len(processor.quarantine),
        "alerts_raised": len(processor.alerts),
        "temperature_breach_alerts": sum(
            1 for a in processor.alerts if a["alert_type"] == "temperature_breach"
        ),
        "sensor_dropout_alerts": sum(
            1 for a in processor.alerts if a["alert_type"] == "sensor_dropout"
        ),
        "breach_readings": breach_readings,
        "overall_compliance_pct": round(
            100.0 * (total_silver - breach_readings) / total_silver, 2
        ),
        "gold_window_rows": len(windows),
        "trucks": len(per_truck),
    }
    (DATA / "run_log.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    return summary


if __name__ == "__main__":
    result = run()
    for key, value in result.items():
        print(f"{key}: {value}")

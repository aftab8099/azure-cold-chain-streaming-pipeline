"""Seeded synthetic cold-chain sensor event generator.

Simulates IoT temperature sensors in 10 refrigerated trucks carrying
vaccines/medicines. The safe range for most vaccines is 2-8 °C.

Every event carries two timestamps:
  * event_time   -- when the sensor took the reading (event time)
  * arrival_time -- when the reading reaches the pipeline (processing time)

Keeping both lets the local simulation reproduce real streaming problems:
late / out-of-order events, duplicates, sensor dropouts and malformed
readings. All data is synthetic; no real truck or medicine data is used.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

START = datetime(2026, 1, 15, 8, 0, tzinfo=timezone.utc)
MINUTES = 360  # 6 hours, one reading per truck per minute
TRUCKS = [f"T{index:02d}" for index in range(1, 11)]
SAFE_MIN_C = 2.0
SAFE_MAX_C = 8.0

# Sustained breach episodes: truck -> (start_minute, end_minute, kind)
BREACH_EPISODES = {
    "T03": (90, 119, "high"),    # refrigeration failure, warms up
    "T07": (210, 234, "high"),   # door left open / compressor issue
    "T05": (150, 164, "low"),    # over-cooling, freeze risk for vaccines
}
# Short spikes that must NOT raise an alert (sustained-breach rule).
SPIKES = {
    "T02": [50],          # single spike
    "T09": [300, 301],    # two consecutive spikes
}
DROPOUT = ("T04", 180, 199)  # sensor silent for 20 minutes


def _temperature(rng: random.Random, truck: str, minute: int) -> float:
    episode = BREACH_EPISODES.get(truck)
    if episode and episode[0] <= minute <= episode[1]:
        if episode[2] == "high":
            return round(rng.uniform(8.6, 11.5), 2)
        return round(rng.uniform(0.4, 1.8), 2)
    if minute in SPIKES.get(truck, []):
        return round(rng.uniform(8.8, 9.6), 2)
    # Normal refrigerated range, comfortably inside 2-8 °C.
    return round(min(7.4, max(3.0, rng.gauss(5.2, 0.7))), 2)


def generate_events(seed: int = 42) -> list[dict]:
    """Return the full event stream sorted by arrival_time."""
    rng = random.Random(seed)
    events: list[dict] = []

    for truck_index, truck in enumerate(TRUCKS):
        base_lat = 28.55 + truck_index * 0.04   # around Delhi, drifting north
        base_lon = 77.20 + truck_index * 0.03
        battery = rng.uniform(88, 100)
        for minute in range(MINUTES):
            if truck == DROPOUT[0] and DROPOUT[1] <= minute <= DROPOUT[2]:
                continue  # sensor dropout: no reading at all
            event_time = START + timedelta(minutes=minute)
            battery = max(5.0, battery - rng.uniform(0.02, 0.06))
            events.append(
                {
                    "event_id": f"{truck}-{event_time:%Y%m%d%H%M}",
                    "device_id": f"sensor-{truck.lower()}",
                    "truck_id": truck,
                    "event_time": event_time.isoformat(),
                    "arrival_time": event_time.isoformat(),
                    "temperature_c": _temperature(rng, truck, minute),
                    "humidity_pct": round(rng.uniform(42, 66), 1),
                    "latitude": round(base_lat + minute * 0.0011, 5),
                    "longitude": round(base_lon + minute * 0.0009, 5),
                    "battery_pct": round(battery, 1),
                }
            )

    by_id = {event["event_id"]: event for event in events}

    # --- Late / out-of-order events -------------------------------------
    # 30 events delayed 3 minutes: inside the 5-minute allowed lateness,
    # so the watermark logic must still accept them.
    late_ok_ids = [f"T01-{START + timedelta(minutes=m):%Y%m%d%H%M}"
                   for m in range(30, 60)]
    for event_id in late_ok_ids:
        event = by_id[event_id]
        arrival = datetime.fromisoformat(event["event_time"]) + timedelta(minutes=3)
        event["arrival_time"] = arrival.isoformat()

    # 15 events delayed 20 minutes: beyond the watermark, must be dropped
    # as too late (counted, never silently merged into closed windows).
    # Scattered (every 4th minute) so the truck itself never looks silent;
    # only the individual readings are too late.
    late_bad_ids = [f"T06-{START + timedelta(minutes=m):%Y%m%d%H%M}"
                    for m in range(30, 90, 4)]
    for event_id in late_bad_ids:
        event = by_id[event_id]
        arrival = datetime.fromisoformat(event["event_time"]) + timedelta(minutes=20)
        event["arrival_time"] = arrival.isoformat()

    # --- Duplicate events (at-least-once delivery retries) ---------------
    duplicate_ids = [f"T08-{START + timedelta(minutes=m):%Y%m%d%H%M}"
                     for m in range(100, 140)]
    for event_id in duplicate_ids:
        copy = dict(by_id[event_id])
        arrival = datetime.fromisoformat(copy["event_time"]) + timedelta(minutes=1)
        copy["arrival_time"] = arrival.isoformat()
        events.append(copy)

    # --- Malformed readings (must be quarantined with a reason) ----------
    malformed_templates = [
        {"temperature_c": None},
        {"temperature_c": "ERR"},
        {"humidity_pct": 150.0},
        {"temperature_c": 85.0},       # physically impossible for a fridge
        {"battery_pct": -4.0},
    ]
    for index in range(20):
        minute = 20 + index * 15
        event_time = START + timedelta(minutes=minute)
        bad = {
            "event_id": f"BAD-{index:02d}",
            "device_id": "sensor-t10",
            "truck_id": "T10",
            "event_time": event_time.isoformat(),
            "arrival_time": event_time.isoformat(),
            "temperature_c": 5.0,
            "humidity_pct": 50.0,
            "latitude": 28.91,
            "longitude": 77.47,
            "battery_pct": 80.0,
        }
        bad.update(malformed_templates[index % len(malformed_templates)])
        events.append(bad)

    events.sort(key=lambda e: (e["arrival_time"], e["event_id"]))
    return events


if __name__ == "__main__":
    stream = generate_events()
    print(f"generated {len(stream)} events")

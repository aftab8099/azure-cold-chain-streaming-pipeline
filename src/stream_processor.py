"""Local streaming processor: micro-batches, watermark, dedup, alerts.

This mirrors what Azure Stream Analytics / Databricks Structured Streaming
do in the cloud, using only the Python standard library so it runs anywhere:

  * events are consumed in arrival order, in micro-batches;
  * a watermark (max event time seen - allowed lateness) decides which
    late events are still accepted and which are dropped as too late;
  * duplicate event_ids are dropped (at-least-once delivery safety);
  * malformed readings go to quarantine with a reason;
  * a temperature alert fires only after 3 CONSECUTIVE out-of-range
    readings for the same truck (sustained breach), once per episode,
    so single spikes do not create false alarms;
  * a sensor-dropout alert fires when a truck is silent > 5 minutes;
  * 5-minute tumbling-window aggregates are emitted once the watermark
    passes the window end.
"""

from __future__ import annotations

from datetime import datetime, timedelta

SAFE_MIN_C = 2.0
SAFE_MAX_C = 8.0
ALLOWED_LATENESS = timedelta(minutes=5)
WINDOW = timedelta(minutes=5)
SUSTAINED_READINGS = 3
DROPOUT_GAP = timedelta(minutes=5)


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value)


def validate_event(event: dict) -> str | None:
    """Return a quarantine reason, or None if the event is usable."""
    if not event.get("event_id") or not event.get("truck_id"):
        return "missing_identity"
    temp = event.get("temperature_c")
    if not isinstance(temp, (int, float)) or isinstance(temp, bool):
        return "temperature_not_numeric"
    if temp < -30 or temp > 40:
        return "temperature_out_of_sensor_range"
    humidity = event.get("humidity_pct")
    if not isinstance(humidity, (int, float)) or not 0 <= humidity <= 100:
        return "humidity_out_of_range"
    battery = event.get("battery_pct")
    if not isinstance(battery, (int, float)) or not 0 <= battery <= 100:
        return "battery_out_of_range"
    try:
        parse_time(event["event_time"])
    except (KeyError, TypeError, ValueError):
        return "invalid_event_time"
    return None


def is_breach(temperature_c: float) -> bool:
    return temperature_c < SAFE_MIN_C or temperature_c > SAFE_MAX_C


class StreamProcessor:
    def __init__(self) -> None:
        self.seen_event_ids: set[str] = set()
        self.max_event_time: datetime | None = None
        self.silver: list[dict] = []
        self.quarantine: list[dict] = []
        self.alerts: list[dict] = []
        self.duplicates_dropped = 0
        self.late_dropped = 0
        self.late_accepted = 0
        self.batches_processed = 0
        # per-truck breach state machine
        self._consecutive_breach: dict[str, int] = {}
        self._episode_alerted: dict[str, bool] = {}
        self._episode_start: dict[str, datetime] = {}
        self._last_event_time: dict[str, datetime] = {}
        self._dropout_alerted_for: dict[str, datetime] = {}
        # window aggregates: (truck_id, window_start) -> stats dict
        self._windows: dict[tuple[str, datetime], dict] = {}
        self.emitted_windows: list[dict] = []

    @property
    def watermark(self) -> datetime | None:
        if self.max_event_time is None:
            return None
        return self.max_event_time - ALLOWED_LATENESS

    # ------------------------------------------------------------------
    def process_batch(self, batch: list[dict]) -> None:
        self.batches_processed += 1
        for event in batch:
            self._process_event(event)
        self._emit_ready_windows()

    def flush(self) -> None:
        """End of stream: emit every remaining window."""
        for key in sorted(self._windows):
            self.emitted_windows.append(self._window_row(key))
        self._windows.clear()

    # ------------------------------------------------------------------
    def _process_event(self, event: dict) -> None:
        reason = validate_event(event)
        if reason is not None:
            self.quarantine.append({**event, "quarantine_reason": reason})
            return

        event_id = event["event_id"]
        if event_id in self.seen_event_ids:
            self.duplicates_dropped += 1
            return

        event_time = parse_time(event["event_time"])
        arrival_time = parse_time(event["arrival_time"])
        watermark = self.watermark
        if watermark is not None and event_time < watermark:
            # Too late: its window may already be emitted. Count it,
            # never silently merge it into a closed window.
            self.late_dropped += 1
            self.seen_event_ids.add(event_id)
            return
        if arrival_time > event_time:
            self.late_accepted += 1

        self.seen_event_ids.add(event_id)
        if self.max_event_time is None or event_time > self.max_event_time:
            self.max_event_time = event_time

        truck = event["truck_id"]
        self._check_dropout(truck, event_time)
        self._last_event_time[truck] = max(
            event_time, self._last_event_time.get(truck, event_time)
        )
        self._update_breach_state(event, event_time)
        self._add_to_window(event, event_time)
        self.silver.append(event)

    def _check_dropout(self, truck: str, event_time: datetime) -> None:
        previous = self._last_event_time.get(truck)
        if previous is None or event_time <= previous:
            return
        if event_time - previous > DROPOUT_GAP:
            if self._dropout_alerted_for.get(truck) == previous:
                return
            self._dropout_alerted_for[truck] = previous
            self.alerts.append(
                {
                    "alert_id": f"DROPOUT-{truck}-{previous:%Y%m%d%H%M}",
                    "alert_type": "sensor_dropout",
                    "truck_id": truck,
                    "episode_start": previous.isoformat(),
                    "detected_at": event_time.isoformat(),
                    "detail": (
                        f"No reading from {truck} for "
                        f"{(event_time - previous).total_seconds() / 60:.0f} minutes"
                    ),
                }
            )

    def _update_breach_state(self, event: dict, event_time: datetime) -> None:
        truck = event["truck_id"]
        temp = float(event["temperature_c"])
        if is_breach(temp):
            if self._consecutive_breach.get(truck, 0) == 0:
                self._episode_start[truck] = event_time
            self._consecutive_breach[truck] = (
                self._consecutive_breach.get(truck, 0) + 1
            )
            if (
                self._consecutive_breach[truck] >= SUSTAINED_READINGS
                and not self._episode_alerted.get(truck, False)
            ):
                self._episode_alerted[truck] = True
                direction = "above" if temp > SAFE_MAX_C else "below"
                self.alerts.append(
                    {
                        "alert_id": (
                            f"BREACH-{truck}-"
                            f"{self._episode_start[truck]:%Y%m%d%H%M}"
                        ),
                        "alert_type": "temperature_breach",
                        "truck_id": truck,
                        "episode_start": self._episode_start[truck].isoformat(),
                        "detected_at": event_time.isoformat(),
                        "detail": (
                            f"{truck} temperature {direction} safe range "
                            f"({SAFE_MIN_C}-{SAFE_MAX_C} °C) for "
                            f"{SUSTAINED_READINGS} consecutive readings; "
                            f"latest {temp:.1f} °C"
                        ),
                    }
                )
        else:
            # Back in range: episode over, next breach can alert again.
            self._consecutive_breach[truck] = 0
            self._episode_alerted[truck] = False

    def _add_to_window(self, event: dict, event_time: datetime) -> None:
        window_start = event_time.replace(
            minute=(event_time.minute // 5) * 5, second=0, microsecond=0
        )
        key = (event["truck_id"], window_start)
        stats = self._windows.setdefault(
            key,
            {
                "reading_count": 0,
                "temp_sum": 0.0,
                "temp_min": float("inf"),
                "temp_max": float("-inf"),
                "breach_count": 0,
            },
        )
        temp = float(event["temperature_c"])
        stats["reading_count"] += 1
        stats["temp_sum"] += temp
        stats["temp_min"] = min(stats["temp_min"], temp)
        stats["temp_max"] = max(stats["temp_max"], temp)
        if is_breach(temp):
            stats["breach_count"] += 1

    def _window_row(self, key: tuple[str, datetime]) -> dict:
        truck, window_start = key
        stats = self._windows[key]
        count = stats["reading_count"]
        return {
            "truck_id": truck,
            "window_start": window_start.isoformat(),
            "window_end": (window_start + WINDOW).isoformat(),
            "reading_count": count,
            "avg_temperature_c": round(stats["temp_sum"] / count, 2),
            "min_temperature_c": stats["temp_min"],
            "max_temperature_c": stats["temp_max"],
            "breach_reading_count": stats["breach_count"],
            "compliance_pct": round(
                100.0 * (count - stats["breach_count"]) / count, 2
            ),
        }

    def _emit_ready_windows(self) -> None:
        watermark = self.watermark
        if watermark is None:
            return
        ready = [
            key for key in self._windows if key[1] + WINDOW <= watermark
        ]
        for key in sorted(ready):
            self.emitted_windows.append(self._window_row(key))
            del self._windows[key]

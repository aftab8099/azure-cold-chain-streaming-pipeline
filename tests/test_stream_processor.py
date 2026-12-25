from datetime import datetime, timedelta, timezone

from src.stream_processor import StreamProcessor, validate_event

BASE = datetime(2026, 1, 15, 8, 0, tzinfo=timezone.utc)


def make_event(minute, temp=5.0, truck="T01", arrival_delay=0, event_id=None):
    event_time = BASE + timedelta(minutes=minute)
    return {
        "event_id": event_id or f"{truck}-{minute}",
        "device_id": f"sensor-{truck.lower()}",
        "truck_id": truck,
        "event_time": event_time.isoformat(),
        "arrival_time": (event_time + timedelta(minutes=arrival_delay)).isoformat(),
        "temperature_c": temp,
        "humidity_pct": 50.0,
        "latitude": 28.55,
        "longitude": 77.20,
        "battery_pct": 90.0,
    }


def feed(processor, events):
    processor.process_batch(events)
    processor.flush()
    return processor


def test_single_spike_raises_no_alert():
    p = feed(StreamProcessor(), [make_event(0), make_event(1, temp=9.5),
                                 make_event(2)])
    assert p.alerts == []


def test_two_consecutive_breaches_raise_no_alert():
    p = feed(StreamProcessor(), [make_event(0, temp=9.0),
                                 make_event(1, temp=9.2),
                                 make_event(2)])
    assert p.alerts == []


def test_three_consecutive_breaches_raise_one_alert():
    events = [make_event(m, temp=9.0 + m * 0.1) for m in range(6)]
    p = feed(StreamProcessor(), events)
    breach = [a for a in p.alerts if a["alert_type"] == "temperature_breach"]
    assert len(breach) == 1  # once per episode, not per reading
    assert breach[0]["detected_at"] == make_event(2)["event_time"]


def test_low_temperature_breach_alerts():
    events = [make_event(m, temp=1.0) for m in range(3)]
    p = feed(StreamProcessor(), events)
    assert len(p.alerts) == 1
    assert "below" in p.alerts[0]["detail"]


def test_new_episode_after_recovery_alerts_again():
    events = ([make_event(m, temp=9.5) for m in range(3)]
              + [make_event(3)]  # back in range: episode resets
              + [make_event(m, temp=9.5) for m in range(4, 7)])
    p = feed(StreamProcessor(), events)
    assert len(p.alerts) == 2


def test_duplicate_event_dropped():
    event = make_event(0)
    p = feed(StreamProcessor(), [event, dict(event)])
    assert len(p.silver) == 1
    assert p.duplicates_dropped == 1


def test_late_event_within_watermark_accepted():
    # Advance the stream to minute 20, then deliver minute 17 (3 min late,
    # inside the 5-minute allowed lateness).
    events = [make_event(m) for m in range(21) if m != 17]
    events.append(make_event(17, arrival_delay=3))
    p = feed(StreamProcessor(), events)
    assert p.late_accepted == 1
    assert p.late_dropped == 0
    assert len(p.silver) == 21


def test_event_beyond_watermark_dropped_as_too_late():
    # Minute 0 delivered when the stream is already at minute 20:
    # watermark is minute 15, so it is too late.
    events = [make_event(m) for m in range(1, 21)]
    events.append(make_event(0, arrival_delay=20))
    p = feed(StreamProcessor(), events)
    assert p.late_dropped == 1
    assert len(p.silver) == 20


def test_malformed_events_quarantined_with_reason():
    bad_temp = make_event(0, temp="ERR")
    bad_humidity = make_event(1)
    bad_humidity["humidity_pct"] = 150.0
    p = feed(StreamProcessor(), [bad_temp, bad_humidity, make_event(2)])
    assert len(p.silver) == 1
    reasons = {row["quarantine_reason"] for row in p.quarantine}
    assert reasons == {"temperature_not_numeric", "humidity_out_of_range"}


def test_validate_event_accepts_normal_reading():
    assert validate_event(make_event(0)) is None


def test_tumbling_window_aggregation():
    events = [make_event(m, temp=4.0 + m) for m in range(5)]  # 4,5,6,7,8
    events.append(make_event(5, temp=9.0))  # next window, breach
    p = feed(StreamProcessor(), events)
    first = p.emitted_windows[0]
    assert first["reading_count"] == 5
    assert first["avg_temperature_c"] == 6.0
    assert first["min_temperature_c"] == 4.0
    assert first["max_temperature_c"] == 8.0
    assert first["compliance_pct"] == 100.0
    second = p.emitted_windows[1]
    assert second["reading_count"] == 1
    assert second["breach_reading_count"] == 1
    assert second["compliance_pct"] == 0.0


def test_sensor_dropout_alert():
    events = [make_event(0), make_event(1), make_event(25)]  # 24-min gap
    p = feed(StreamProcessor(), events)
    dropouts = [a for a in p.alerts if a["alert_type"] == "sensor_dropout"]
    assert len(dropouts) == 1


def test_no_dropout_alert_for_normal_cadence():
    p = feed(StreamProcessor(), [make_event(m) for m in range(10)])
    assert p.alerts == []

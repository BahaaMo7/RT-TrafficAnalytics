import json

from alerts import alert_consumer


def test_format_alert_variants():
    congestion = {
        "alert_type": "CONGESTION",
        "severity": "HIGH",
        "road": "Road_C",
        "avg_speed": 18.2,
        "vehicle_count": 14,
        "window_start": "2026-12-01T10:00:00",
        "window_end": "2026-12-01T10:01:00",
        "detected_at": "2026-12-01T10:03:00",
    }
    msg = alert_consumer.format_alert(congestion)
    assert "Traffic Congestion" in msg
    assert "[HIGH]" in msg
    assert "Road_C" in msg
    assert "18.2 km/h" in msg

    high_speed = {
        "alert_type": "HIGH_SPEED",
        "severity": "CRITICAL",
        "road": "Road_A",
        "vehicle_id": "V-102",
        "vehicle_type": "Car",
        "speed": 172.5,
        "event_timestamp": "2026-12-01T10:00:10",
        "detected_at": "2026-12-01T10:00:30",
    }
    msg_spd = alert_consumer.format_alert(high_speed)
    assert "High Speed Detected" in msg_spd
    assert "172.5 km/h" in msg_spd

    standstill = {
        "alert_type": "NEAR_STANDSTILL",
        "severity": "WARNING",
        "road": "Road_B",
        "vehicle_id": "V-044",
        "vehicle_type": "Truck",
        "speed": 2.1,
        "event_timestamp": "2026-12-01T10:01:10",
        "detected_at": "2026-12-01T10:01:30",
    }
    msg_std = alert_consumer.format_alert(standstill)
    assert "Near Standstill" in msg_std
    assert "V-044" in msg_std


def test_to_telegram_html_preserves_underscores_and_escapes():
    rendered = alert_consumer._to_telegram_html("🟠 **Traffic Congestion** on **Road_C** <test>")
    assert rendered == "🟠 <b>Traffic Congestion</b> on <b>Road_C</b> &lt;test&gt;"


def test_should_send_cooldown_rate_limiting(monkeypatch):
    monkeypatch.setattr(alert_consumer, "_last_sent", {})
    monkeypatch.setattr(alert_consumer, "COOLDOWN_SECONDS", 120)

    sample = {"alert_type": "CONGESTION", "road": "Road_C", "severity": "HIGH"}
    assert alert_consumer.should_send(sample, 1000.0) is True
    assert alert_consumer.should_send(sample, 1050.0) is False
    assert alert_consumer.should_send(sample, 1125.0) is True


def test_log_alert_creates_jsonl_record(tmp_path, monkeypatch):
    log_file = tmp_path / "nested" / "alerts_log.jsonl"
    monkeypatch.setattr(alert_consumer, "LOG_FILE", str(log_file))

    alert = {"alert_type": "HIGH_SPEED", "severity": "WARNING", "road": "Road_A"}
    alert_consumer.log_alert(alert, "suppressed", [])

    lines = log_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    parsed = json.loads(lines[0])
    assert parsed["status"] == "suppressed"
    assert parsed["channels"] == []
    assert parsed["alert"]["road"] == "Road_A"

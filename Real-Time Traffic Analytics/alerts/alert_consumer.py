"""
Task 6 - Alerts & Integration
Reads alerts from the Kafka topic `traffic-alerts` (produced by the Spark job)
and sends notifications to Discord and/or Telegram.

Features:
  - Rate limiting: one notification per (alert_type, road, severity) per cooldown
  - Every alert is logged to alerts_log.jsonl (evidence for the report)
  - --test mode: send fake alerts without Kafka (to test your channels)

Usage:
  pip install kafka-python-ng requests
  set DISCORD_WEBHOOK_URL=...            (Windows CMD)
  $env:DISCORD_WEBHOOK_URL="..."         (PowerShell)
  python alert_consumer.py               # live from Kafka
  python alert_consumer.py --test        # fake alerts, no Kafka needed
  python alert_consumer.py --ping        # test message to Discord/Telegram
  python alert_consumer.py --find-chat-id  # get your Telegram chat id

Secrets go in a local ".env" file (see .env.example) - never in the code.
"""

import argparse
import html
import json
import os
import sys
import time
from datetime import datetime, timezone

import requests


# ---------------- Load secrets from a local .env file (never committed) ----------------
def _load_env_file(path=".env"):
    """Tiny .env reader: KEY=value lines. Real environment variables win."""
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [os.path.join(here, path), os.path.join(os.path.dirname(here), path)]
    for full in candidates:
        if not os.path.exists(full):
            continue
        with open(full, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))
        break


_load_env_file()

# ---------------- Settings (override with environment variables) ----------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
ALERT_TOPIC = os.getenv("KAFKA_ALERT_TOPIC", "traffic-alerts")
GROUP_ID = os.getenv("ALERT_GROUP_ID", "alert-notifier")

DISCORD_WEBHOOK_URL = os.getenv("DISCORD_WEBHOOK_URL", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

COOLDOWN_SECONDS = int(os.getenv("ALERT_COOLDOWN_SECONDS", "120"))
LOG_FILE = os.getenv("ALERT_LOG_FILE", os.path.join("data", "alerts_log.jsonl"))

SEVERITY_ICON = {"CRITICAL": "🔴", "HIGH": "🟠", "WARNING": "🟡"}
TYPE_TITLE = {
    "CONGESTION": "Traffic Congestion",
    "HIGH_SPEED": "High Speed Detected",
    "NEAR_STANDSTILL": "Near Standstill",
}

# last time we notified for each key -> used for rate limiting
_last_sent = {}


# ---------------- Formatting ----------------
def format_alert(alert: dict) -> str:
    a_type = alert.get("alert_type", "UNKNOWN")
    severity = alert.get("severity", "INFO")
    road = alert.get("road", "?")
    icon = SEVERITY_ICON.get(severity, "⚪")
    title = TYPE_TITLE.get(a_type, a_type)

    lines = [f"{icon} **{title}** [{severity}] on **{road}**"]

    if a_type == "CONGESTION":
        lines.append(f"Average speed: {alert.get('avg_speed')} km/h")
        lines.append(f"Vehicles in window: {alert.get('vehicle_count')}")
        lines.append(f"Window: {alert.get('window_start')} -> {alert.get('window_end')}")
    else:
        lines.append(f"Vehicle: {alert.get('vehicle_id')} ({alert.get('vehicle_type')})")
        lines.append(f"Speed: {alert.get('speed')} km/h")
        lines.append(f"Event time: {alert.get('event_timestamp')}")

    lines.append(f"Detected at: {alert.get('detected_at')}")
    return "\n".join(lines)


# ---------------- Channels ----------------
def send_discord(text: str) -> bool:
    if not DISCORD_WEBHOOK_URL:
        return False
    try:
        r = requests.post(DISCORD_WEBHOOK_URL, json={"content": text}, timeout=10)
        r.raise_for_status()
        return True
    except requests.RequestException as e:
        print(f"[discord] failed: {e}", file=sys.stderr)
        return False


def _to_telegram_html(text: str) -> str:
    """Discord-style **bold** -> Telegram HTML. HTML mode is used because the
    underscores in names like Road_C break Telegram's Markdown mode."""
    safe = html.escape(text, quote=False)
    parts = safe.split("**")
    return "".join(
        (f"<b>{p}</b>" if i % 2 else p) for i, p in enumerate(parts)
    )


def send_telegram(text: str) -> bool:
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        r = requests.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": _to_telegram_html(text),
                "parse_mode": "HTML",
            },
            timeout=10,
        )
        r.raise_for_status()
        return True
    except requests.RequestException as e:
        print(f"[telegram] failed: {e}", file=sys.stderr)
        return False


def notify(text: str) -> list:
    """Send to every configured channel. Returns the list of channels that succeeded."""
    ok = []
    if send_discord(text):
        ok.append("discord")
    if send_telegram(text):
        ok.append("telegram")
    return ok


# ---------------- Core logic ----------------
def should_send(alert: dict, now: float) -> bool:
    key = (alert.get("alert_type"), alert.get("road"), alert.get("severity"))
    last = _last_sent.get(key)
    if last is not None and now - last < COOLDOWN_SECONDS:
        return False
    _last_sent[key] = now
    return True


def log_alert(alert: dict, status: str, channels: list):
    record = {
        "logged_at": datetime.now(timezone.utc).isoformat(),
        "status": status,  # sent | suppressed | no_channel
        "channels": channels,
        "alert": alert,
    }
    parent = os.path.dirname(LOG_FILE)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def handle_alert(alert: dict):
    text = format_alert(alert)

    if not should_send(alert, time.time()):
        log_alert(alert, "suppressed", [])
        print(f"[suppressed] {alert.get('alert_type')} {alert.get('road')} (cooldown)")
        return

    print("\n" + text + "\n" + "-" * 50)
    channels = notify(text)
    if channels:
        log_alert(alert, "sent", channels)
    else:
        log_alert(alert, "no_channel", [])
        if not (DISCORD_WEBHOOK_URL or (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)):
            print("[warn] no channel configured - printed to console only")



def channels_summary() -> str:
    on = []
    if DISCORD_WEBHOOK_URL:
        on.append("Discord")
    if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
        on.append("Telegram")
    return ", ".join(on) if on else "none (console only)"


def run_ping():
    """Send one test message to every configured channel."""
    print(f"Channels configured: {channels_summary()}")
    msg = "✅ **Traffic alert service connected**\nThis is a test message."
    results = {
        "Discord": send_discord(msg) if DISCORD_WEBHOOK_URL else None,
        "Telegram": send_telegram(msg) if (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID) else None,
    }
    for name, ok in results.items():
        status = "not configured" if ok is None else ("OK" if ok else "FAILED")
        print(f"  {name}: {status}")


def run_find_chat_id():
    """Print your Telegram chat id (send any message to your bot first)."""
    if not TELEGRAM_BOT_TOKEN:
        print("Set TELEGRAM_BOT_TOKEN in .env first.")
        return
    try:
        r = requests.get(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates", timeout=10
        )
        r.raise_for_status()
    except requests.RequestException as e:
        print(f"[telegram] failed: {e}")
        return
    seen = {}
    for u in r.json().get("result", []):
        chat = (u.get("message") or u.get("channel_post") or {}).get("chat")
        if chat:
            seen[chat["id"]] = chat.get("first_name") or chat.get("title") or ""
    if not seen:
        print("No messages found. Open your bot in Telegram, press Start, send 'hi', then run this again.")
        return
    for cid, name in seen.items():
        print(f"TELEGRAM_CHAT_ID={cid}   ({name})")

# ---------------- Modes ----------------
def run_test():
    now = datetime.now(timezone.utc).isoformat()
    samples = [
        {"alert_type": "CONGESTION", "severity": "HIGH", "road": "Road_C",
         "vehicle_count": 14, "avg_speed": 18.2,
         "window_start": "2026-01-01T10:00:00", "window_end": "2026-01-01T10:01:00",
         "detected_at": now},
        {"alert_type": "HIGH_SPEED", "severity": "CRITICAL", "road": "Road_A",
         "event_id": "e1", "vehicle_id": "V-102", "vehicle_type": "Car",
         "speed": 172.5, "event_timestamp": now, "detected_at": now},
        {"alert_type": "NEAR_STANDSTILL", "severity": "WARNING", "road": "Road_B",
         "event_id": "e2", "vehicle_id": "V-044", "vehicle_type": "Truck",
         "speed": 2.1, "event_timestamp": now, "detected_at": now},
        # duplicate of the first one -> should be suppressed by the cooldown
        {"alert_type": "CONGESTION", "severity": "HIGH", "road": "Road_C",
         "vehicle_count": 15, "avg_speed": 17.0,
         "window_start": "2026-01-01T10:01:00", "window_end": "2026-01-01T10:02:00",
         "detected_at": now},
    ]
    for s in samples:
        handle_alert(s)
    print(f"\nDone. Check {LOG_FILE} - the 4th alert should be 'suppressed'.")


def run_live():
    from kafka import KafkaConsumer  # imported here so --test works without Kafka
    from kafka.errors import NoBrokersAvailable

    try:
        consumer = KafkaConsumer(
            ALERT_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=GROUP_ID,
            auto_offset_reset="latest",  # only new alerts; use "earliest" to replay old ones
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        )
    except NoBrokersAvailable:
        print(
            f"[error] Cannot reach Kafka at {KAFKA_BOOTSTRAP}.\n"
            "        Is Docker Desktop running and the stack up?  ->  docker compose up -d",
            file=sys.stderr,
        )
        sys.exit(1)
    print(f"Listening on '{ALERT_TOPIC}' @ {KAFKA_BOOTSTRAP} "
          f"(cooldown {COOLDOWN_SECONDS}s). Ctrl+C to stop.")
    print(f"Notifying: {channels_summary()}")
    try:
        for msg in consumer:
            handle_alert(msg.value)
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Traffic alert notifier")
    parser.add_argument("--test", action="store_true", help="send fake alerts (no Kafka)")
    parser.add_argument("--ping", action="store_true", help="send one test message to each channel")
    parser.add_argument("--find-chat-id", action="store_true", help="print your Telegram chat id")
    args = parser.parse_args()
    if args.ping:
        run_ping()
    elif args.find_chat_id:
        run_find_chat_id()
    elif args.test:
        run_test()
    else:
        run_live()

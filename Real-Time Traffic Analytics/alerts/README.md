# Stage 6 - Alerts & Integration

Replaces the Azure Logic Apps block of the original design with a local Python
alert service (the whole pipeline runs locally on Kafka/Spark/MinIO).

```
Spark alert streams -> Kafka topic `traffic-alerts` -> alerts/alert_consumer.py -> Discord + Telegram (push)
                                                                                 -> data/alerts_log.jsonl (audit log)
Spark alert streams -> Data Lake (alerts/) -> lake-api /alerts -> Power BI dashboard (pull)
```

## Alert types (produced by Spark, see `streaming/alert_stream.py`)
| Type | Rule | Severity |
|---|---|---|
| CONGESTION | avg speed < 25 km/h and > 10 vehicles in 1-min window per road | HIGH |
| HIGH_SPEED | speed > 120 / > 160 | WARNING / CRITICAL |
| NEAR_STANDSTILL | speed < 5 km/h (bicycles excluded) | WARNING |

## Setup
1. `pip install -r requirements.txt`
2. Copy `.env.example` to `.env` in the project root (or inside `alerts/`) and fill in your values.
   `.env` is in `.gitignore`, so secrets are **never committed**.
   ```
   DISCORD_WEBHOOK_URL=...        # Channel > Integrations > Webhooks
   TELEGRAM_BOT_TOKEN=...         # from @BotFather (/newbot)
   TELEGRAM_CHAT_ID=...           # run: python alerts/alert_consumer.py --find-chat-id
   ```
   Either channel is optional; every configured channel receives every alert.
3. Verify the channels: `python alerts/alert_consumer.py --ping`

Optional: `ALERT_COOLDOWN_SECONDS` (default 120), `KAFKA_BOOTSTRAP` (default `localhost:9092`), `ALERT_LOG_FILE` (default `data/alerts_log.jsonl`).

## Run
```bash
docker compose up -d                 # Kafka, MinIO, Spark, lake-api
python main.py                       # simulator            (terminal 2)
python alerts/alert_consumer.py      # alert notifier       (terminal 3)
```

## Rate limiting
One notification per `(alert_type, road, severity)` per cooldown window. Suppressed
alerts are still written to `data/alerts_log.jsonl` with status `suppressed`.

## Testing
```bash
python alerts/alert_consumer.py --test     # fake alerts, no Kafka needed
python alerts/inject_test_events.py alert  # fake alert straight into traffic-alerts
python alerts/inject_test_events.py speed  # speed=170 event through Spark -> HIGH_SPEED
python alerts/inject_test_events.py stand  # truck at 2 km/h through Spark -> NEAR_STANDSTILL
```
Note: the simulator's normal ranges (8–110 km/h) never cross the `HIGH_SPEED` or
`NEAR_STANDSTILL` thresholds, so those two types are tested with the injector.

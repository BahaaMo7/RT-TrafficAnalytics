import csv
import io
from typing import List, Optional

from fastapi import FastAPI, Query, Response
from fastapi.middleware.cors import CORSMiddleware

from datalake.lake_client import DataLakeClient
from datalake.query_engine import DataLakeQueryEngine

app = FastAPI(title="Traffic Data Lake Access API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def _get_engine() -> DataLakeQueryEngine:
    return DataLakeQueryEngine()


def _rows_to_csv(rows: List[dict]) -> str:
    if not rows:
        return ""
    fieldnames: List[str] = []
    for row in rows:
        for k in row.keys():
            if k not in fieldnames:
                fieldnames.append(k)
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def _format_output(rows: list, output_format: str):
    if output_format == "csv":
        return Response(content=_rows_to_csv(rows), media_type="text/csv")
    return {"count": len(rows), "data": rows}


@app.get("/health")
def health():
    client = DataLakeClient()
    ok, message = client.check_health()
    return {
        "status": "healthy" if ok else "degraded",
        "minio_connected": ok,
        "bucket": client.bucket,
        "message": message,
    }


@app.get("/lake/stats")
def lake_stats():
    client = DataLakeClient()
    return {
        "bucket": client.bucket,
        "endpoint": client.endpoint,
        "zones": client.get_zone_stats(),
    }


@app.get("/gold/windows")
def gold_windows(
    road: Optional[str] = None,
    limit: int = Query(100, ge=1, le=5000),
    format: str = Query("json", pattern="^(json|csv)$"),
):
    rows = _get_engine().query_gold_windows(road=road, limit=limit)
    return _format_output(rows, format)


@app.get("/gold/summary")
def gold_summary(format: str = Query("json", pattern="^(json|csv)$")):
    rows = _get_engine().query_gold_summary()
    return _format_output(rows, format)


@app.get("/silver/events")
def silver_events(
    road: Optional[str] = None,
    vehicle_type: Optional[str] = None,
    limit: int = Query(100, ge=1, le=5000),
):
    rows = _get_engine().query_silver_events(road=road, vehicle_type=vehicle_type, limit=limit)
    return {"count": len(rows), "data": rows}


@app.get("/alerts")
def alerts(
    alert_type: Optional[str] = None,
    severity: Optional[str] = None,
    limit: int = Query(100, ge=1, le=5000),
    format: str = Query("json", pattern="^(json|csv)$"),
):
    rows = _get_engine().query_alerts(alert_type=alert_type, severity=severity, limit=limit)
    return _format_output(rows, format)

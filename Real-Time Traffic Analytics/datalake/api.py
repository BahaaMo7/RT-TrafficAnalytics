import csv
import io
import os
from typing import Callable, List, Optional

from fastapi import FastAPI, Query, Response
from fastapi.middleware.cors import CORSMiddleware

from datalake.lake_client import DataLakeClient
from datalake.query_engine import DataLakeQueryEngine
from warehouse.db import WarehouseQueryClient, is_warehouse_configured

app = FastAPI(title="Traffic Data Lake & Warehouse Access API", version="1.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def _get_engine() -> DataLakeQueryEngine:
    return DataLakeQueryEngine()


def _get_warehouse() -> Optional[WarehouseQueryClient]:
    if not is_warehouse_configured():
        return None
    if os.getenv("QUERY_SOURCE", "warehouse").strip().lower() == "lake":
        return None
    return WarehouseQueryClient()


def _query_warehouse_or_lake(
    dw_fn: Callable[[WarehouseQueryClient], list],
    lake_fn: Callable[[DataLakeQueryEngine], list],
) -> list:
    dw = _get_warehouse()
    if dw is not None:
        try:
            rows = dw_fn(dw)
            if rows:
                return rows
        except Exception:
            pass
    return lake_fn(_get_engine())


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
    dw = _get_warehouse()
    if dw is not None:
        dw_ok, dw_message = dw.check_health()
    else:
        dw_ok, dw_message = False, "PostgreSQL DW not configured"
    return {
        "status": "healthy" if (ok or dw_ok) else "degraded",
        "minio_connected": ok,
        "warehouse_connected": dw_ok,
        "query_source": "warehouse" if dw_ok else "minio",
        "bucket": client.bucket,
        "message": message,
        "warehouse_message": dw_message,
    }


@app.get("/lake/stats")
def lake_stats():
    client = DataLakeClient()
    return {
        "bucket": client.bucket,
        "endpoint": client.endpoint,
        "zones": client.get_zone_stats(),
    }


@app.get("/warehouse/stats")
def warehouse_stats():
    dw = _get_warehouse()
    if dw is None:
        return {
            "warehouse_connected": False,
            "message": "PostgreSQL DW not configured (set DW_HOST to enable)",
            "stats": {},
        }
    ok, message = dw.check_health()
    if not ok:
        return {
            "warehouse_connected": False,
            "message": message,
            "stats": {},
        }
    return {
        "warehouse_connected": True,
        "host": dw.host,
        "port": dw.port,
        "database": dw.dbname,
        "stats": dw.get_stats(),
    }


@app.get("/gold/windows")
def gold_windows(
    road: Optional[str] = None,
    limit: int = Query(100, ge=1, le=5000),
    format: str = Query("json", pattern="^(json|csv)$"),
):
    rows = _query_warehouse_or_lake(
        lambda dw: dw.query_gold_windows(road=road, limit=limit),
        lambda lake: lake.query_gold_windows(road=road, limit=limit),
    )
    return _format_output(rows, format)


@app.get("/gold/summary")
def gold_summary(format: str = Query("json", pattern="^(json|csv)$")):
    rows = _query_warehouse_or_lake(
        lambda dw: dw.query_gold_summary(),
        lambda lake: lake.query_gold_summary(),
    )
    return _format_output(rows, format)


@app.get("/warehouse/hourly-trends")
def warehouse_hourly_trends(
    road: Optional[str] = None,
    limit: int = Query(200, ge=1, le=5000),
    format: str = Query("json", pattern="^(json|csv)$"),
):
    dw = _get_warehouse()
    rows = dw.query_hourly_trends(road=road, limit=limit) if dw is not None else []
    return _format_output(rows, format)


@app.get("/warehouse/vehicle-mix")
def warehouse_vehicle_mix(
    road: Optional[str] = None,
    format: str = Query("json", pattern="^(json|csv)$"),
):
    dw = _get_warehouse()
    rows = dw.query_vehicle_mix(road=road) if dw is not None else []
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
    rows = _query_warehouse_or_lake(
        lambda dw: dw.query_alerts(alert_type=alert_type, severity=severity, limit=limit),
        lambda lake: lake.query_alerts(alert_type=alert_type, severity=severity, limit=limit),
    )
    return _format_output(rows, format)

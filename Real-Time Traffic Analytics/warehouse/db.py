"""PostgreSQL Data Warehouse connection, helper, and query client utilities."""

from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import os
from typing import Any, Dict, List, Optional, Tuple

try:
    import psycopg2
    from psycopg2.extras import RealDictCursor
except ImportError:  # pragma: no cover
    psycopg2 = None
    RealDictCursor = None


def is_warehouse_configured() -> bool:
    return bool(os.getenv("DW_HOST", "").strip())


def get_dw_config(
    user_default: str = "bi_user",
    password_default: str = "bi_user_pass",
) -> Dict[str, Any]:
    return {
        "host": os.getenv("DW_HOST", "localhost").strip() or "localhost",
        "port": int(os.getenv("DW_PORT", "5432")),
        "dbname": os.getenv("DW_NAME", "traffic_dw"),
        "user": os.getenv("DW_USER", user_default),
        "password": os.getenv("DW_PASSWORD", password_default),
        "connect_timeout": int(os.getenv("DW_CONNECT_TIMEOUT", "3")),
    }


def get_connection(
    host: Optional[str] = None,
    port: Optional[int] = None,
    dbname: Optional[str] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    user_default: str = "bi_user",
    password_default: str = "bi_user_pass",
):
    if psycopg2 is None:
        raise RuntimeError("psycopg2 is required to connect to PostgreSQL Data Warehouse")
    cfg = get_dw_config(user_default=user_default, password_default=password_default)
    if host is not None:
        cfg["host"] = host
    if port is not None:
        cfg["port"] = int(port)
    if dbname is not None:
        cfg["dbname"] = dbname
    if user is not None:
        cfg["user"] = user
    if password is not None:
        cfg["password"] = password
    return psycopg2.connect(**cfg)


def parse_utc_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif hasattr(value, "to_pydatetime"):
        dt = value.to_pydatetime()
    elif isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    else:
        raw = str(value or "").strip()
        if not raw:
            raise ValueError("Empty timestamp value")
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def derive_date_time_keys(ts: Any) -> Tuple[int, int]:
    dt = parse_utc_timestamp(ts)
    date_key = (dt.year * 10000) + (dt.month * 100) + dt.day
    time_key = (dt.hour * 100) + dt.minute
    return date_key, time_key


def build_dim_date_row(ts: Any) -> Tuple[int, date, int, int, int, str, bool]:
    dt = parse_utc_timestamp(ts)
    d = dt.date()
    date_key = (d.year * 10000) + (d.month * 100) + d.day
    return (
        date_key,
        d,
        d.year,
        d.month,
        d.day,
        d.strftime("%A"),
        d.weekday() >= 5,
    )


def compute_alert_hash(alert: Dict[str, Any]) -> str:
    payload = "|".join([
        str(alert.get("alert_type") or "").strip().upper(),
        str(alert.get("road") or "").strip(),
        str(alert.get("event_id") or alert.get("window_start") or "").strip(),
        str(alert.get("vehicle_id") or "").strip(),
        str(alert.get("detected_at") or "").strip(),
    ])
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _normalize_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


def _normalize_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [{k: _normalize_value(v) for k, v in row.items()} for row in rows]


class WarehouseQueryClient:
    """Read-only SQL query interface backed by PostgreSQL Data Warehouse views."""

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        dbname: Optional[str] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
    ):
        cfg = get_dw_config(user_default="bi_user", password_default="bi_user_pass")
        self.host = host or cfg["host"]
        self.port = int(port if port is not None else cfg["port"])
        self.dbname = dbname or cfg["dbname"]
        self.user = user or cfg["user"]
        self.password = password or cfg["password"]

    def _connect(self):
        return get_connection(
            host=self.host,
            port=self.port,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
        )

    def _fetch_all(self, sql: str, params: Tuple[Any, ...] = ()) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(sql, params)
                return _normalize_rows([dict(row) for row in cur.fetchall()])
        finally:
            conn.close()

    def check_health(self) -> Tuple[bool, str]:
        try:
            rows = self._fetch_all("SELECT COUNT(*)::integer AS dim_roads FROM dw.dim_road")
            count = rows[0]["dim_roads"] if rows else 0
            return True, f"Connected to PostgreSQL DW ({self.host}:{self.port}/{self.dbname}, {count} roads)"
        except Exception as exc:
            return False, f"PostgreSQL DW unreachable: {exc}"

    def get_stats(self) -> Dict[str, Any]:
        sql = """
            SELECT
                (SELECT COUNT(*)::integer FROM dw.fact_traffic_windows) AS fact_traffic_windows,
                (SELECT COUNT(*)::integer FROM dw.fact_alerts) AS fact_alerts,
                (SELECT COUNT(*)::integer FROM dw.dim_road) AS dim_road,
                (SELECT COUNT(*)::integer FROM dw.dim_date) AS dim_date,
                (SELECT COUNT(*)::integer FROM dw.dim_time) AS dim_time,
                (SELECT COUNT(*)::integer FROM dw.etl_watermarks) AS etl_watermarks,
                (SELECT MAX(processed_at) FROM dw.etl_watermarks) AS last_sync_at
        """
        rows = self._fetch_all(sql)
        return rows[0] if rows else {}

    def query_gold_windows(
        self,
        road: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        clauses = []
        params: List[Any] = []
        if road:
            clauses.append("road = %s")
            params.append(road)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(int(limit))
        sql = f"""
            SELECT road, window_start, window_end, vehicle_count, avg_speed,
                   min_speed, max_speed, unique_vehicles, car_count, truck_count,
                   bus_count, motorcycle_count, bicycle_count, window_date,
                   road_category, time_of_day_bucket, is_congested
            FROM dw.vw_gold_windows
            {where}
            ORDER BY window_start DESC
            LIMIT %s
        """
        return self._fetch_all(sql, tuple(params))

    def query_gold_summary(self) -> List[Dict[str, Any]]:
        sql = """
            SELECT road, windows_count, total_vehicles, avg_speed, min_speed,
                   max_speed, total_cars, total_trucks, total_buses,
                   total_motorcycles, total_bicycles, congested_windows
            FROM dw.vw_gold_summary
            ORDER BY road ASC
        """
        return self._fetch_all(sql)

    def query_alerts(
        self,
        alert_type: Optional[str] = None,
        severity: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        clauses = []
        params: List[Any] = []
        if alert_type:
            clauses.append("alert_type = %s")
            params.append(alert_type)
        if severity:
            clauses.append("severity = %s")
            params.append(severity)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(int(limit))
        sql = f"""
            SELECT alert_type, severity, road, vehicle_count, avg_speed,
                   window_start, window_end, detected_at,
                   event_id, vehicle_id, vehicle_type, speed
            FROM dw.vw_alerts
            {where}
            ORDER BY detected_at DESC
            LIMIT %s
        """
        return self._fetch_all(sql, tuple(params))

    def query_hourly_trends(
        self,
        road: Optional[str] = None,
        limit: int = 200,
    ) -> List[Dict[str, Any]]:
        clauses = []
        params: List[Any] = []
        if road:
            clauses.append("road = %s")
            params.append(road)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(int(limit))
        sql = f"""
            SELECT road, full_date, hour, time_of_day_bucket,
                   windows_count, total_vehicles, avg_speed, congested_windows
            FROM dw.vw_hourly_traffic_trends
            {where}
            ORDER BY full_date DESC, hour DESC, road ASC
            LIMIT %s
        """
        return self._fetch_all(sql, tuple(params))

    def query_vehicle_mix(self, road: Optional[str] = None) -> List[Dict[str, Any]]:
        clauses = []
        params: List[Any] = []
        if road:
            clauses.append("road = %s")
            params.append(road)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT road, vehicle_type, total_count
            FROM dw.vw_vehicle_mix
            {where}
            ORDER BY road ASC, total_count DESC
        """
        return self._fetch_all(sql, tuple(params))

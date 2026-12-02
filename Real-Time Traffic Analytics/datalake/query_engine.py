from datetime import date, datetime
import math
import os
import tempfile
from typing import Any, Dict, List, Optional
import uuid

from datalake.lake_client import DataLakeClient

try:
    import duckdb
except ImportError:
    duckdb = None


DEFAULT_CACHE_DIR = os.path.join(tempfile.gettempdir(), "lake_cache")


def _to_json_primitive(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, (datetime, date)):
        return val.isoformat()
    if isinstance(val, float) and math.isnan(val):
        return None
    if hasattr(val, "item"):
        val = val.item()
    if isinstance(val, float) and math.isnan(val):
        return None
    return val


def _normalize_records(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [{k: _to_json_primitive(v) for k, v in row.items()} for row in records]


def _sql_uri_list(uris: List[str]) -> str:
    escaped = [u.replace("'", "''") for u in uris]
    return "[" + ", ".join(f"'{u}'" for u in escaped) + "]"


class DataLakeQueryEngine:
    def __init__(
        self,
        client: Optional[DataLakeClient] = None,
        use_duckdb: bool = True,
        cache_dir: Optional[str] = None,
    ):
        self.client = client or DataLakeClient()
        self.use_duckdb = use_duckdb and (duckdb is not None)
        self.cache_dir = cache_dir or DEFAULT_CACHE_DIR

    def _download_local(self, objs: List[Dict[str, Any]]) -> List[str]:
        os.makedirs(self.cache_dir, exist_ok=True)
        paths: List[str] = []
        for obj in objs:
            local_path = os.path.join(self.cache_dir, *obj["key"].split("/"))
            os.makedirs(os.path.dirname(local_path), exist_ok=True)
            if not (os.path.exists(local_path) and os.path.getsize(local_path) == obj["size"]):
                # Atomic temp-file swap prevents torn reads under concurrent Power BI refreshes
                raw = self.client.s3.get_object(Bucket=self.client.bucket, Key=obj["key"])["Body"].read()
                tmp_path = f"{local_path}.{uuid.uuid4().hex}.tmp"
                try:
                    with open(tmp_path, "wb") as fp:
                        fp.write(raw)
                    os.replace(tmp_path, local_path)
                except Exception:
                    if os.path.exists(tmp_path):
                        os.remove(tmp_path)
                    raise
            paths.append(local_path.replace("\\", "/"))
        return paths

    def _query_duckdb(self, sql: str, params: Optional[List[Any]] = None) -> List[Dict[str, Any]]:
        con = duckdb.connect()
        try:
            cursor = con.execute(sql, params or [])
            columns = [desc[0] for desc in cursor.description]
            rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
            return _normalize_records(rows)
        finally:
            con.close()

    def query_gold_windows(self, road: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        objs = self.client.list_data_objects("gold/", ".parquet")
        if not objs:
            return []

        if self.use_duckdb:
            uris = _sql_uri_list(self._download_local(objs))
            where_clause = "WHERE road = ?" if road else ""
            params: List[Any] = [road] if road else []
            params.append(limit)
            sql = f"""
                SELECT *
                FROM read_parquet({uris}, hive_partitioning=true)
                {where_clause}
                ORDER BY window_start DESC
                LIMIT ?
            """
            return self._query_duckdb(sql, params)

        df = self.client.read_parquet_dataframe("gold/")
        if df.empty:
            return []
        if road and "road" in df.columns:
            df = df[df["road"] == road]
        if "window_start" in df.columns:
            df = df.sort_values("window_start", ascending=False)
        return _normalize_records(df.head(limit).to_dict(orient="records"))

    def query_gold_summary(self) -> List[Dict[str, Any]]:
        objs = self.client.list_data_objects("gold/", ".parquet")
        if not objs:
            return []

        if self.use_duckdb:
            uris = _sql_uri_list(self._download_local(objs))
            sql = f"""
                SELECT
                    road,
                    CAST(COUNT(*) AS BIGINT) AS windows_count,
                    CAST(SUM(vehicle_count) AS BIGINT) AS total_vehicles,
                    ROUND(AVG(avg_speed), 1) AS avg_speed,
                    ROUND(MIN(min_speed), 1) AS min_speed,
                    ROUND(MAX(max_speed), 1) AS max_speed,
                    CAST(SUM(car_count) AS BIGINT) AS total_cars,
                    CAST(SUM(truck_count) AS BIGINT) AS total_trucks,
                    CAST(SUM(bus_count) AS BIGINT) AS total_buses,
                    CAST(SUM(motorcycle_count) AS BIGINT) AS total_motorcycles,
                    CAST(SUM(bicycle_count) AS BIGINT) AS total_bicycles
                FROM read_parquet({uris}, hive_partitioning=true)
                GROUP BY road
                ORDER BY road ASC
            """
            return self._query_duckdb(sql)

        df = self.client.read_parquet_dataframe("gold/")
        if df.empty:
            return []

        grouped = (
            df.groupby("road", as_index=False)
            .agg(
                windows_count=("vehicle_count", "count"),
                total_vehicles=("vehicle_count", "sum"),
                avg_speed=("avg_speed", "mean"),
                min_speed=("min_speed", "min"),
                max_speed=("max_speed", "max"),
                total_cars=("car_count", "sum"),
                total_trucks=("truck_count", "sum"),
                total_buses=("bus_count", "sum"),
                total_motorcycles=("motorcycle_count", "sum"),
                total_bicycles=("bicycle_count", "sum"),
            )
            .sort_values("road", ascending=True)
        )
        for col_name in ("avg_speed", "min_speed", "max_speed"):
            grouped[col_name] = grouped[col_name].round(1)
        return _normalize_records(grouped.to_dict(orient="records"))

    def query_silver_events(
        self,
        road: Optional[str] = None,
        vehicle_type: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        objs = self.client.list_data_objects("silver/", ".parquet")
        if not objs:
            return []

        if self.use_duckdb:
            uris = _sql_uri_list(self._download_local(objs))
            clauses: List[str] = []
            params: List[Any] = []
            if road:
                clauses.append("road = ?")
                params.append(road)
            if vehicle_type:
                clauses.append("vehicle_type = ?")
                params.append(vehicle_type)
            where_clause = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            params.append(limit)
            sql = f"""
                SELECT *
                FROM read_parquet({uris}, hive_partitioning=true)
                {where_clause}
                ORDER BY event_timestamp DESC
                LIMIT ?
            """
            return self._query_duckdb(sql, params)

        df = self.client.read_parquet_dataframe("silver/")
        if df.empty:
            return []
        if road and "road" in df.columns:
            df = df[df["road"] == road]
        if vehicle_type and "vehicle_type" in df.columns:
            df = df[df["vehicle_type"] == vehicle_type]
        if "event_timestamp" in df.columns:
            df = df.sort_values("event_timestamp", ascending=False)
        return _normalize_records(df.head(limit).to_dict(orient="records"))

    def query_alerts(
        self,
        alert_type: Optional[str] = None,
        severity: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        folder_map = {
            "CONGESTION": "alerts/congestion/",
            "HIGH_SPEED": "alerts/high_speed/",
            "NEAR_STANDSTILL": "alerts/standstill/",
        }
        if alert_type:
            normalized = alert_type.upper()
            prefixes = [folder_map[normalized]] if normalized in folder_map else []
        else:
            prefixes = list(folder_map.values())

        all_alerts: List[Dict[str, Any]] = []
        for prefix in prefixes:
            objs = self.client.list_data_objects(prefix, ".json")
            if not objs:
                continue
            if self.use_duckdb:
                uris = _sql_uri_list(self._download_local(objs))
                sql = f"SELECT * FROM read_json_auto({uris}, union_by_name=true)"
                rows = self._query_duckdb(sql)
            else:
                rows = _normalize_records(self.client.read_json_records(prefix))
            all_alerts.extend(rows)

        if severity:
            target_sev = severity.upper()
            all_alerts = [a for a in all_alerts if str(a.get("severity", "")).upper() == target_sev]

        all_alerts.sort(key=lambda a: str(a.get("detected_at") or ""), reverse=True)
        return all_alerts[:limit]

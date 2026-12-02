"""Incremental MinIO Data Lake -> PostgreSQL Data Warehouse ETL loader."""

import argparse
import io
import json
import os
import signal
import tempfile
import time
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    import duckdb
except ImportError:  # pragma: no cover
    duckdb = None

try:
    import pandas as pd
except ImportError:  # pragma: no cover
    pd = None

try:
    from psycopg2.extras import execute_values
except ImportError:  # pragma: no cover
    execute_values = None

from datalake.lake_client import DataLakeClient
from warehouse.db import (
    build_dim_date_row,
    compute_alert_hash,
    derive_date_time_keys,
    get_connection,
    parse_utc_timestamp,
)


def filter_unprocessed_objects(
    objects: List[Dict[str, Any]],
    loaded_keys: Set[str],
) -> List[Dict[str, Any]]:
    return [obj for obj in objects if obj.get("key") and obj["key"] not in loaded_keys]


def _read_parquet_bytes(payload: bytes) -> List[Dict[str, Any]]:
    if not payload:
        return []
    if duckdb is not None:
        fd, tmp_path = tempfile.mkstemp(suffix=".parquet")
        os.close(fd)
        try:
            with open(tmp_path, "wb") as handle:
                handle.write(payload)
            con = duckdb.connect()
            try:
                escaped = tmp_path.replace("\\", "/").replace("'", "''")
                rel = con.execute(f"SELECT * FROM read_parquet('{escaped}')")
                cols = [desc[0] for desc in rel.description]
                return [dict(zip(cols, row)) for row in rel.fetchall()]
            finally:
                con.close()
        finally:
            try:
                os.remove(tmp_path)
            except OSError:
                pass

    if pd is not None:
        df = pd.read_parquet(io.BytesIO(payload))
        return df.to_dict(orient="records")

    raise RuntimeError("Either duckdb or pandas/pyarrow is required to read Parquet files")


def _read_json_bytes(payload: bytes) -> List[Dict[str, Any]]:
    if not payload:
        return []
    text = payload.decode("utf-8", errors="ignore").strip()
    if not text:
        return []
    if text.startswith("["):
        parsed = json.loads(text)
        return [item for item in parsed if isinstance(item, dict)]

    records: List[Dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
            if isinstance(obj, dict):
                records.append(obj)
        except json.JSONDecodeError:
            continue
    return records


def _safe_int(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    try:
        if pd is not None and pd.isna(value):
            return default
    except Exception:
        pass
    return int(value)


def _safe_float(value: Any, default: Optional[float] = 0.0) -> Optional[float]:
    if value is None:
        return default
    try:
        if pd is not None and pd.isna(value):
            return default
    except Exception:
        pass
    return float(value)


class WarehouseETLLoader:
    """Incrementally promotes MinIO Gold Parquet and Alert JSON files to PostgreSQL."""

    def __init__(
        self,
        lake_client: Optional[DataLakeClient] = None,
        conn_factory=None,
    ):
        self.lake_client = lake_client or DataLakeClient()
        self.conn_factory = conn_factory or (
            lambda: get_connection(user_default="dw_admin", password_default="dw_admin_pass")
        )

    def _download_object_bytes(self, key: str) -> bytes:
        if self.lake_client.s3 is None:
            raise RuntimeError("MinIO S3 client is not configured")
        resp = self.lake_client.s3.get_object(Bucket=self.lake_client.bucket, Key=key)
        return resp["Body"].read()

    def _get_loaded_keys(self, cur) -> Set[str]:
        cur.execute("SELECT object_key FROM dw.etl_watermarks")
        return {row[0] for row in cur.fetchall()}

    def _load_road_map(self, cur) -> Dict[str, int]:
        cur.execute("SELECT road_id, road_key FROM dw.dim_road")
        return {row[0]: int(row[1]) for row in cur.fetchall()}

    def _load_alert_type_map(self, cur) -> Dict[str, int]:
        cur.execute("SELECT alert_type, alert_type_key FROM dw.dim_alert_type")
        return {row[0]: int(row[1]) for row in cur.fetchall()}

    def _ensure_roads(self, cur, road_ids: Set[str], road_map: Dict[str, int]) -> None:
        missing = sorted(r for r in road_ids if r and r not in road_map)
        if not missing:
            return
        rows = [(r, r.replace("_", " ")) for r in missing]
        execute_values(
            cur,
            """
            INSERT INTO dw.dim_road (road_id, road_name)
            VALUES %s
            ON CONFLICT (road_id) DO NOTHING
            """,
            rows,
        )
        road_map.update(self._load_road_map(cur))

    def _ensure_alert_types(self, cur, alert_types: Set[str], type_map: Dict[str, int]) -> None:
        missing = sorted(t for t in alert_types if t and t not in type_map)
        if not missing:
            return
        rows = [(t, "MEDIUM", f"Auto-registered alert type {t}") for t in missing]
        execute_values(
            cur,
            """
            INSERT INTO dw.dim_alert_type (alert_type, default_severity, description)
            VALUES %s
            ON CONFLICT (alert_type) DO NOTHING
            """,
            rows,
        )
        type_map.update(self._load_alert_type_map(cur))

    def _ensure_dates(self, cur, timestamps: List[Any]) -> None:
        by_key: Dict[int, Tuple[Any, ...]] = {}
        for ts in timestamps:
            row = build_dim_date_row(ts)
            by_key[row[0]] = row
        if not by_key:
            return
        execute_values(
            cur,
            """
            INSERT INTO dw.dim_date (date_key, full_date, year, month, day, day_name, is_weekend)
            VALUES %s
            ON CONFLICT (date_key) DO NOTHING
            """,
            list(by_key.values()),
        )

    def _upsert_gold_file(
        self,
        conn,
        key: str,
        road_map: Dict[str, int],
    ) -> int:
        payload = self._download_object_bytes(key)
        rows = _read_parquet_bytes(payload)

        prepared: List[Tuple[Any, ...]] = []
        timestamps: List[Any] = []
        roads: Set[str] = set()

        for row in rows:
            road_id = str(row.get("road") or "").strip()
            if not road_id or row.get("window_start") is None or row.get("window_end") is None:
                continue
            ws = parse_utc_timestamp(row["window_start"])
            we = parse_utc_timestamp(row["window_end"])
            roads.add(road_id)
            timestamps.append(ws)
            date_key, time_key = derive_date_time_keys(ws)
            prepared.append((
                road_id,
                date_key,
                time_key,
                ws,
                we,
                _safe_int(row.get("vehicle_count")),
                _safe_float(row.get("avg_speed"), 0.0),
                _safe_float(row.get("min_speed"), 0.0),
                _safe_float(row.get("max_speed"), 0.0),
                _safe_int(row.get("unique_vehicles")),
                _safe_int(row.get("car_count")),
                _safe_int(row.get("truck_count")),
                _safe_int(row.get("bus_count")),
                _safe_int(row.get("motorcycle_count")),
                _safe_int(row.get("bicycle_count")),
            ))

        with conn.cursor() as cur:
            if prepared:
                self._ensure_roads(cur, roads, road_map)
                self._ensure_dates(cur, timestamps)

                deduped: Dict[Tuple[int, Any, Any], Tuple[Any, ...]] = {}
                for item in prepared:
                    road_key = road_map[item[0]]
                    deduped[(road_key, item[3], item[4])] = (
                        road_key,
                        item[1],
                        item[2],
                        item[3],
                        item[4],
                        item[5],
                        item[6],
                        item[7],
                        item[8],
                        item[9],
                        item[10],
                        item[11],
                        item[12],
                        item[13],
                        item[14],
                    )

                execute_values(
                    cur,
                    """
                    INSERT INTO dw.fact_traffic_windows (
                        road_key, date_key, time_key, window_start, window_end,
                        vehicle_count, avg_speed, min_speed, max_speed, unique_vehicles,
                        car_count, truck_count, bus_count, motorcycle_count, bicycle_count
                    ) VALUES %s
                    ON CONFLICT (road_key, window_start, window_end) DO UPDATE SET
                        vehicle_count = EXCLUDED.vehicle_count,
                        avg_speed = EXCLUDED.avg_speed,
                        min_speed = EXCLUDED.min_speed,
                        max_speed = EXCLUDED.max_speed,
                        unique_vehicles = EXCLUDED.unique_vehicles,
                        car_count = EXCLUDED.car_count,
                        truck_count = EXCLUDED.truck_count,
                        bus_count = EXCLUDED.bus_count,
                        motorcycle_count = EXCLUDED.motorcycle_count,
                        bicycle_count = EXCLUDED.bicycle_count,
                        loaded_at = NOW()
                    """,
                    list(deduped.values()),
                )

            cur.execute(
                """
                INSERT INTO dw.etl_watermarks (object_key, zone, rows_loaded)
                VALUES (%s, %s, %s)
                ON CONFLICT (object_key) DO UPDATE SET
                    rows_loaded = EXCLUDED.rows_loaded,
                    processed_at = NOW()
                """,
                (key, "gold", len(prepared)),
            )
        conn.commit()
        return len(prepared)

    def _upsert_alert_file(
        self,
        conn,
        key: str,
        road_map: Dict[str, int],
        type_map: Dict[str, int],
    ) -> int:
        payload = self._download_object_bytes(key)
        rows = _read_json_bytes(payload)

        prepared: List[Tuple[Any, ...]] = []
        timestamps: List[Any] = []
        roads: Set[str] = set()
        alert_types: Set[str] = set()

        for row in rows:
            road_id = str(row.get("road") or "").strip()
            alert_type = str(row.get("alert_type") or "").strip().upper()
            detected_raw = row.get("detected_at") or row.get("event_timestamp") or row.get("window_end")
            if not road_id or not alert_type or not detected_raw:
                continue

            detected_at = parse_utc_timestamp(detected_raw)
            window_start = parse_utc_timestamp(row["window_start"]) if row.get("window_start") else None
            window_end = parse_utc_timestamp(row["window_end"]) if row.get("window_end") else None
            date_key, time_key = derive_date_time_keys(detected_at)

            roads.add(road_id)
            alert_types.add(alert_type)
            timestamps.append(detected_at)

            prepared.append((
                compute_alert_hash(row),
                alert_type,
                road_id,
                date_key,
                time_key,
                str(row.get("severity") or "MEDIUM").strip().upper(),
                row.get("event_id"),
                row.get("vehicle_id"),
                row.get("vehicle_type"),
                _safe_float(row.get("speed"), None) if row.get("speed") is not None else None,
                _safe_float(row.get("avg_speed"), None) if row.get("avg_speed") is not None else None,
                _safe_int(row.get("vehicle_count")) if row.get("vehicle_count") is not None else None,
                window_start,
                window_end,
                detected_at,
            ))

        with conn.cursor() as cur:
            if prepared:
                self._ensure_roads(cur, roads, road_map)
                self._ensure_alert_types(cur, alert_types, type_map)
                self._ensure_dates(cur, timestamps)

                deduped: Dict[str, Tuple[Any, ...]] = {}
                for item in prepared:
                    deduped[item[0]] = (
                        item[0],
                        type_map[item[1]],
                        road_map[item[2]],
                        item[3],
                        item[4],
                        item[5],
                        item[6],
                        item[7],
                        item[8],
                        item[9],
                        item[10],
                        item[11],
                        item[12],
                        item[13],
                        item[14],
                    )

                execute_values(
                    cur,
                    """
                    INSERT INTO dw.fact_alerts (
                        alert_hash, alert_type_key, road_key, date_key, time_key,
                        severity, event_id, vehicle_id, vehicle_type,
                        speed, avg_speed, vehicle_count, window_start, window_end, detected_at
                    ) VALUES %s
                    ON CONFLICT (alert_hash) DO NOTHING
                    """,
                    list(deduped.values()),
                )

            cur.execute(
                """
                INSERT INTO dw.etl_watermarks (object_key, zone, rows_loaded)
                VALUES (%s, %s, %s)
                ON CONFLICT (object_key) DO UPDATE SET
                    rows_loaded = EXCLUDED.rows_loaded,
                    processed_at = NOW()
                """,
                (key, "alerts", len(prepared)),
            )
        conn.commit()
        return len(prepared)

    def sync_once(self) -> Dict[str, int]:
        stats = {
            "gold_files_synced": 0,
            "gold_rows_loaded": 0,
            "alert_files_synced": 0,
            "alert_rows_loaded": 0,
        }
        conn = self.conn_factory()
        try:
            with conn.cursor() as cur:
                loaded_keys = self._get_loaded_keys(cur)
                road_map = self._load_road_map(cur)
                type_map = self._load_alert_type_map(cur)

            gold_objects = filter_unprocessed_objects(
                self.lake_client.list_data_objects("gold/", suffix=".parquet"),
                loaded_keys,
            )
            for obj in gold_objects:
                loaded = self._upsert_gold_file(conn, obj["key"], road_map)
                stats["gold_files_synced"] += 1
                stats["gold_rows_loaded"] += loaded

            alert_objects = filter_unprocessed_objects(
                self.lake_client.list_data_objects("alerts/", suffix=".json"),
                loaded_keys,
            )
            for obj in alert_objects:
                loaded = self._upsert_alert_file(conn, obj["key"], road_map, type_map)
                stats["alert_files_synced"] += 1
                stats["alert_rows_loaded"] += loaded

            return stats
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            conn.close()


def run_forever(interval_seconds: int = 30) -> None:
    running = True

    def _stop(_signum, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    loader = WarehouseETLLoader()
    print(f"[warehouse-etl] Starting incremental Lake -> PostgreSQL sync (interval={interval_seconds}s)")

    while running:
        try:
            summary = loader.sync_once()
            total_files = summary["gold_files_synced"] + summary["alert_files_synced"]
            if total_files > 0:
                print(
                    "[warehouse-etl] Synced "
                    f"{summary['gold_files_synced']} gold files ({summary['gold_rows_loaded']} rows), "
                    f"{summary['alert_files_synced']} alert files ({summary['alert_rows_loaded']} rows)"
                )
        except Exception as exc:
            print(f"[warehouse-etl] Sync pass failed (will retry): {exc}")

        for _ in range(max(1, interval_seconds)):
            if not running:
                break
            time.sleep(1)

    print("[warehouse-etl] Shutdown complete.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Incremental MinIO Data Lake -> PostgreSQL Data Warehouse ETL")
    parser.add_argument("--once", action="store_true", help="Run a single sync pass and exit")
    parser.add_argument(
        "--interval",
        type=int,
        default=int(os.getenv("DW_SYNC_INTERVAL_SECONDS", "30")),
        help="Polling interval in seconds for daemon mode (default: 30)",
    )
    args = parser.parse_args()

    if args.once:
        summary = WarehouseETLLoader().sync_once()
        print(json.dumps(summary))
    else:
        run_forever(interval_seconds=args.interval)


if __name__ == "__main__":
    main()

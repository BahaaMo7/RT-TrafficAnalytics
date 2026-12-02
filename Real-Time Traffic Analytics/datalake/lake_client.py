import io
import json
import os
from typing import Any, Dict, List, Optional, Tuple

import boto3
from botocore.client import Config


LAKE_ZONES = (
    ("bronze", "bronze/", ".json"),
    ("silver", "silver/", ".parquet"),
    ("gold", "gold/", ".parquet"),
    ("alerts/congestion", "alerts/congestion/", ".json"),
    ("alerts/high_speed", "alerts/high_speed/", ".json"),
    ("alerts/standstill", "alerts/standstill/", ".json"),
)


def _is_internal_artifact(key: str) -> bool:
    if not key or key.endswith("/"):
        return True
    parts = [p for p in key.split("/") if p]
    return any(p.startswith(("_", ".")) for p in parts)


def _extract_hive_partitions(key: str) -> Dict[str, str]:
    partitions: Dict[str, str] = {}
    for segment in key.split("/")[:-1]:
        if "=" in segment:
            col_name, col_val = segment.split("=", 1)
            if col_name:
                partitions[col_name] = col_val
    return partitions


class DataLakeClient:
    def __init__(
        self,
        endpoint: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        bucket: Optional[str] = None,
        s3_client: Any = None,
    ):
        self.endpoint = endpoint or os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
        self.access_key = access_key or os.getenv("MINIO_ACCESS_KEY", "minioadmin")
        self.secret_key = secret_key or os.getenv("MINIO_SECRET_KEY", "minioadmin123")
        self.bucket = bucket or os.getenv("DATALAKE_BUCKET", "traffic-lake")

        if s3_client is not None:
            self.s3 = s3_client
        else:
            self.s3 = boto3.client(
                "s3",
                endpoint_url=self.endpoint,
                aws_access_key_id=self.access_key,
                aws_secret_access_key=self.secret_key,
                region_name="us-east-1",
                config=Config(
                    signature_version="s3v4",
                    s3={"addressing_style": "path"},
                    connect_timeout=2,
                    read_timeout=5,
                    retries={"max_attempts": 1},
                ),
            )

    def check_health(self) -> Tuple[bool, str]:
        try:
            self.s3.head_bucket(Bucket=self.bucket)
            return True, f"Connected to bucket '{self.bucket}' at {self.endpoint}"
        except Exception as exc:
            return False, str(exc)

    def list_data_objects(self, prefix: str, suffix: str = "") -> List[Dict[str, Any]]:
        clean_prefix = prefix.lstrip("/")
        objects: List[Dict[str, Any]] = []
        continuation_token: Optional[str] = None

        while True:
            kwargs: Dict[str, Any] = {"Bucket": self.bucket, "Prefix": clean_prefix}
            if continuation_token:
                kwargs["ContinuationToken"] = continuation_token

            response = self.s3.list_objects_v2(**kwargs)
            for item in response.get("Contents", []):
                key = item.get("Key", "")
                size = int(item.get("Size", 0))
                if size == 0 or _is_internal_artifact(key):
                    continue
                if suffix and not key.endswith(suffix):
                    continue

                last_mod = item.get("LastModified")
                last_mod_iso = last_mod.isoformat() if hasattr(last_mod, "isoformat") else (
                    str(last_mod) if last_mod is not None else None
                )
                objects.append(
                    {
                        "key": key,
                        "uri": f"s3://{self.bucket}/{key}",
                        "size": size,
                        "last_modified": last_mod_iso,
                    }
                )

            if not response.get("IsTruncated"):
                break
            continuation_token = response.get("NextContinuationToken")

        return objects

    def get_zone_stats(self) -> Dict[str, Dict[str, Any]]:
        stats: Dict[str, Dict[str, Any]] = {}
        for zone_name, prefix, suffix in LAKE_ZONES:
            objs = self.list_data_objects(prefix, suffix)
            latest = max((o["last_modified"] for o in objs if o["last_modified"]), default=None)
            stats[zone_name] = {
                "file_count": len(objs),
                "total_bytes": sum(o["size"] for o in objs),
                "latest_modified": latest,
            }
        return stats

    def read_json_records(self, prefix: str, max_files: Optional[int] = None) -> List[Dict[str, Any]]:
        objs = self.list_data_objects(prefix, ".json")
        objs.sort(key=lambda o: (o.get("last_modified") or "", o["key"]))
        if max_files is not None and max_files > 0:
            objs = objs[-max_files:]

        records: List[Dict[str, Any]] = []
        for obj in objs:
            body = self.s3.get_object(Bucket=self.bucket, Key=obj["key"])["Body"].read()
            for line in body.decode("utf-8").splitlines():
                line = line.strip()
                if line:
                    records.append(json.loads(line))
        return records

    def read_parquet_dataframe(self, prefix: str):
        import pandas as pd

        objs = self.list_data_objects(prefix, ".parquet")
        if not objs:
            return pd.DataFrame()

        frames = []
        for obj in objs:
            raw_bytes = self.s3.get_object(Bucket=self.bucket, Key=obj["key"])["Body"].read()
            part_df = pd.read_parquet(io.BytesIO(raw_bytes))
            for col_name, col_val in _extract_hive_partitions(obj["key"]).items():
                if col_name not in part_df.columns:
                    part_df[col_name] = col_val
            frames.append(part_df)

        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

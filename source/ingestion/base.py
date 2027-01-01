import io
import logging
import os
from abc import ABC, abstractmethod
from datetime import UTC, datetime

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from pydantic import BaseModel, ValidationError

logger = logging.getLogger(__name__)


class BaseExtractor(ABC):
    def __init__(self, source_name: str, schema_model: type[BaseModel]):
        load_dotenv()
        minio_password = os.getenv("MINIO_ROOT_PASSWORD")
        if not minio_password:
            raise ValueError("Missing MINIO_ROOT_PASSWORD in .env")
        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=minio_password,
        )
        self.bucket = os.getenv("MINIO_BUCKET", "vn-techmarket-lakehouse")
        self.schema_model = schema_model
        self.source_name = source_name

    @abstractmethod
    def fetch_jobs(self) -> list[dict]:
        """Platform ingestion"""

    def validate_jobs(self, raw_jobs: list[dict]) -> tuple[list[dict], list[dict]]:
        valid_rows: list[dict] = []
        bad_rows: list[dict] = []
        for job in raw_jobs:
            try:
                valid_job = self.schema_model.model_validate(job)
                valid_rows.append(valid_job.model_dump())
            except ValidationError as e:
                bad_rows.append({"raw": str(job), "reasons": str(e)})
        logger.info(
            "[%s] There are %d valid rows and %d bad rows",
            self.source_name,
            len(valid_rows),
            len(bad_rows),
        )
        if len(bad_rows) > 0:
            logger.warning(
                "[%s] There are %d bad rows!", self.source_name, len(bad_rows)
            )
        return valid_rows, bad_rows

    def send_to_s3(
        self, valid_jobs: list[dict], layer: str = "bronze", dt: str | None = None
    ) -> None:
        if not valid_jobs:
            logger.warning(
                "[%s] There are no available layer=%s", self.source_name, layer
            )
            return
        table = pa.Table.from_pylist(valid_jobs)
        buffer = io.BytesIO()
        pq.write_table(table, buffer)
        buffer.seek(0)
        partition_dt = dt or datetime.now(UTC).strftime("%Y-%m-%d")
        key = f"{layer}/source={self.source_name}/dt={partition_dt}/jobs.parquet"
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buffer.getvalue(),
        )
        logger.info(
            "[%s] Uploaded %d jobs -> %s", self.source_name, len(valid_jobs), key
        )

    def run(self, *args, dt: str | None = None, **kwargs):
        raws = self.fetch_jobs(*args, **kwargs)
        vj, bj = self.validate_jobs(raws)
        self.send_to_s3(vj, "bronze", dt)
        if bj:
            self.send_to_s3(bj, "quarantine", dt)

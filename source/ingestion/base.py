import io
import os
from abc import ABC, abstractmethod
from datetime import UTC, datetime

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from pydantic import BaseModel, ValidationError


class BaseExtractor(ABC):
    def __init__(self, source_name: str, schema_model: type[BaseModel]):
        load_dotenv()
        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"),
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
        return valid_rows, bad_rows

    def send_to_s3(self, valid_jobs: list[dict], layer: str = "bronze") -> None:
        if not valid_jobs:
            return
        table = pa.Table.from_pylist(valid_jobs)
        buffer = io.BytesIO()
        pq.write_table(table, buffer)
        buffer.seek(0)
        today = datetime.now(UTC).strftime("%Y-%m-%d")
        self.s3.put_object(
            Bucket=self.bucket,
            Key=f"{layer}/source={self.source_name}/dt={today}/jobs.parquet",
            Body=buffer.getvalue(),
        )

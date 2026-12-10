import io
import os
from datetime import UTC, datetime
from typing import Any

import boto3
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from tenacity import retry, stop_after_attempt, wait_exponential


class VietnamWorksModel(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    source_name: str = "vietnamworks"
    ingested_at_utc: datetime = Field(default_factory=lambda: datetime.now(UTC))

    job_id: int = Field(alias="jobId")
    job_title: str = Field(alias="jobTitle")
    job_url: str = Field(alias="jobUrl")
    company_id: int | None = Field(default=None, alias="companyId")
    company_name: str = Field(alias="companyName")

    is_salary_visible: bool = Field(default=False, alias="isSalaryVisible")
    salary_min: int | None = Field(default=None, alias="salaryMin")
    salary_max: int | None = Field(default=None, alias="salaryMax")
    salary_currency: str | None = Field(default=None, alias="salaryCurrency")
    pretty_salary: str | None = Field(default=None, alias="prettySalary")

    working_locations: list[str] = Field(default_factory=list, alias="workingLocations")
    skills: list[str] = Field(default_factory=list, alias="skills")
    job_level: str | None = Field(default=None, alias="jobLevel")
    years_of_experience: int | None = Field(default=None, alias="yearsOfExperience")
    job_description: str | None = Field(default=None, alias="jobDescription")
    job_requirement: str | None = Field(default=None, alias="jobRequirement")

    created_on: datetime = Field(alias="createdOn")
    approved_on: datetime | None = Field(default=None, alias="approvedOn")
    expired_on: datetime | None = Field(default=None, alias="expiredOn")

    is_reposted: bool = Field(default=False, alias="isReposted")
    is_refresh_job: bool = Field(default=False, alias="isRefreshJob")
    refresh_info: list[str] = Field(default_factory=list, alias="refreshInfo")

    @field_validator("company_name", mode="before")
    @classmethod
    def strip_company(cls, v: Any) -> Any:
        return v.strip() if isinstance(v, str) else v

    @field_validator("working_locations", mode="before")
    @classmethod
    def extract_cities(cls, v: Any) -> Any:
        if not isinstance(v, list):
            return []
        return [
            loc.get("cityName", "")
            for loc in v
            if isinstance(loc, dict) and loc.get("cityName")
        ]

    @field_validator("skills", mode="before")
    @classmethod
    def extract_skills(cls, v: Any) -> Any:
        if not isinstance(v, list):
            return []
        return [
            s.get("skillName", "")
            for s in v
            if isinstance(s, dict) and s.get("skillName")
        ]

    @field_validator("refresh_info", mode="before")
    @classmethod
    def extract_refreshes(cls, v: Any) -> Any:
        if not isinstance(v, list):
            return []
        return [
            r.get("refreshOn", "")
            for r in v
            if isinstance(r, dict) and r.get("refreshOn")
        ]


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=2, min=2, max=10))
def fetch_jobs(url: str, payload: dict) -> list[dict]:
    with httpx.Client(
        timeout=15.0, headers={"User-Agent": "vn-techmarket-radar/0.1"}
    ) as client:
        resp = client.post(url, json=payload)
        resp.raise_for_status()
        return resp.json()["data"]


def validate_jobs(raw_jobs: list[dict]) -> tuple[list[dict], list[dict]]:
    valid_rows: list[dict] = []
    bad_rows: list[dict] = []
    for item in raw_jobs:
        try:
            job = VietnamWorksModel.model_validate(item)
            valid_rows.append(job.model_dump())
        except ValidationError as e:
            bad_rows.append({"raw": item, "failure_reason": str(e)})
    return valid_rows, bad_rows


def send_to_s3(
    endpoint_url: str,
    aws_access_key_id: str,
    aws_secret_access_key: str,
    valid_rows: list[dict],
):
    if not valid_rows:
        return

    table = pa.Table.from_pylist(valid_rows)
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=aws_access_key_id,
        aws_secret_access_key=aws_secret_access_key,
    )

    today = datetime.now(UTC).strftime("%Y-%m-%d")
    s3.put_object(
        Bucket="vn-techmarket-lakehouse",
        Key=f"bronze/source=vietnamworks/dt={today}/jobs.parquet",
        Body=buffer.getvalue(),
    )


if __name__ == "__main__":
    load_dotenv()

    endpoint_url = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    aws_access_key_id = os.getenv("MINIO_ROOT_USER", "minioadmin")
    aws_secret_access_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
    bucket = os.getenv("MINIO_BUCKET", "vn-techmarket-lakehouse")

    payload = {
        "userId": 0,
        "query": "",
        "filter": [
            {"field": "jobFunction", "value": '[{"parentId":5,"childrenIds":[-1]}]'}
        ],
        "hitsPerPage": 50,
        "page": 0,
    }

    raws = fetch_jobs(
        url="https://ms.vietnamworks.com/job-search/v1.0/search", payload=payload
    )
    vj, bj = validate_jobs(raws)
    send_to_s3(
        "http://localhost:9000", aws_access_key_id, aws_secret_access_key, valid_rows=vj
    )
    print(f"Uploaded {len(vj)} jobs to MinIO! (Quarantined: {len(bj)})")

import time
from datetime import UTC, datetime
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator
from tenacity import retry, stop_after_attempt, wait_exponential

from source.ingestion.base import BaseExtractor

TECH_CATEGORIES = ["software-dev", "data", "devops"]


class RemotiveModel(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)
    source_name: str = "remotive"
    ingested_at_utc: datetime = Field(default_factory=lambda: datetime.now(UTC))
    id: int
    title: str
    url: str
    company_name: str
    category: str | None = None
    tags: list[str] | None = Field(default_factory=list)
    job_type: str | None = None
    publication_date: datetime
    candidate_required_location: str | None = None
    salary: str | None = None
    description: str | None = None

    @field_validator("company_name", mode="before")
    @classmethod
    def strip_company(cls, v: Any) -> Any:
        return v.strip() if isinstance(v, str) else v

    @field_validator("publication_date", mode="after")
    @classmethod
    def parse_remotive_datetime(cls, v: Any) -> Any:
        if v is None:
            return None
        return v.astimezone(UTC) if v.tzinfo else v.replace(tzinfo=UTC)


class RemotiveIngestion(BaseExtractor):
    @retry(
        stop=stop_after_attempt(3), wait=wait_exponential(multiplier=2, min=2, max=10)
    )
    def fetch_jobs(self, url: str, category: list[str]) -> list[dict]:
        jobs: list[dict] = []
        seen_jobs: set[int] = set()
        with httpx.Client(
            timeout=15.0, headers={"User-Agent": "vn-techmarket-radar/0.1"}
        ) as client:
            for tech_cat in category:
                resp = client.get(url, params={"category": tech_cat})
                resp.raise_for_status()

                batch = resp.json().get("jobs", [])
                for job in batch:
                    job_id = job.get("id")
                    if job_id not in seen_jobs:
                        seen_jobs.add(job_id)
                        jobs.append(job)
                time.sleep(1.5)
        return jobs


if __name__ == "__main__":
    url = "https://remotive.com/api/remote-jobs"
    ri = RemotiveIngestion("remotive", RemotiveModel)
    raw_jobs = ri.fetch_jobs(url, TECH_CATEGORIES)
    vj, bj = ri.validate_jobs(raw_jobs=raw_jobs)
    ri.send_to_s3(vj, layer="bronze")
    ri.send_to_s3(bj, layer="quarantine")
    print(f"Uploaded {len(vj)} jobs to MinIO! (Quarantined: {len(bj)})")

import logging
import time
from datetime import UTC, datetime
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator
from tenacity import retry, stop_after_attempt, wait_exponential

from source.ingestion.base import BaseExtractor

TECH_CATEGORIES = ["software-dev", "data", "devops"]
logger = logging.getLogger(__name__)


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
        logger.info("[%s] Starting to fetch the jobs!", self.source_name)
        all_jobs: list[dict] = []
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
                        all_jobs.append(job)
                time.sleep(1.5)
            logger.info("[%s] Fetched %d jobs", self.source_name, len(all_jobs))
        return all_jobs


def run_remotive(dt: str | None = None) -> None:
    vni = RemotiveIngestion("remotive", RemotiveModel)
    vni.run(url="https://remotive.com/api/remote-jobs", dt=dt, category=TECH_CATEGORIES)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )
    run_remotive()

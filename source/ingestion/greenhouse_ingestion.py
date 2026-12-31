import logging
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import yaml
from pydantic import AliasPath, BaseModel, ConfigDict, Field, field_validator
from tenacity import retry, stop_after_attempt, wait_exponential

from source.ingestion.base import BaseExtractor

logger = logging.getLogger(__name__)


class GreenhouseModel(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)
    source_name: str = "greenhouse_ats"
    ingested_at_utc: datetime = Field(default_factory=lambda: datetime.now(UTC))
    id: int
    internal_job_id: int | None = None
    requisition_id: str | None = None
    title: str
    company_name: str
    absolute_url: str
    location: str | None = Field(
        default=None, validation_alias=AliasPath("location", "name")
    )
    first_published: datetime
    updated_at: datetime
    application_deadline: datetime | None = None
    content: str | None = None
    metadata: list[str] | None = None

    @field_validator("company_name", mode="before")
    @classmethod
    def strip_company(cls, v: Any) -> Any:
        return v.strip() if isinstance(v, str) else ""

    @field_validator("metadata", mode="before")
    @classmethod
    def extract_metadata(cls, v: Any) -> Any:
        if not isinstance(v, list):
            return []
        return [
            item.get("name", "")
            for item in v
            if isinstance(item, dict) and item.get("name")
        ]

    @field_validator(
        "first_published", "updated_at", "application_deadline", mode="after"
    )
    @classmethod
    def parse_greenhouse_datetime(cls, v: Any) -> Any:
        if v is None:
            return None
        return v.astimezone(UTC) if v.tzinfo else v.replace(tzinfo=UTC)


class GreenhouseIngestion(BaseExtractor):
    @retry(
        stop=stop_after_attempt(3), wait=wait_exponential(multiplier=2, min=2, max=10)
    )
    def fetch_jobs(self, companies: list[str]) -> list[dict]:
        logger.info("[%s] Starting to fetch the jobs!", self.source_name)
        vn_loc: list[str] = [
            "vietnam",
            "viet nam",
            "ho chi minh",
            "hcmc",
            "hanoi",
            "ha noi",
            "da nang",
            "danang",
        ]
        all_jobs: list[dict] = []
        with httpx.Client(
            timeout=15.0, headers={"User-Agent": "vn-techmarket-radar/0.1"}
        ) as client:
            for board_token in companies:
                resp = client.get(
                    f"https://boards-api.greenhouse.io/v1/boards/{board_token}/jobs?content=true"
                )
                resp.raise_for_status()
                body = resp.json()
                batch = body.get("jobs") or []
                for job in batch:
                    job_loc = ((job.get("location") or {}).get("name") or "").lower()
                    if any(kw in job_loc for kw in vn_loc):
                        all_jobs.append(job)
                time.sleep(1.5)
            logger.info("[%s] Fetched %d jobs", self.source_name, len(all_jobs))
        return all_jobs


def run_greenhouse_ats(
    config_path: str | Path = "config/vn_companies.yml", dt: str | None = None
) -> None:
    with open(config_path, encoding="utf-8") as file:
        cfg = yaml.safe_load(file)
    tokens = [c["board_token"] for c in cfg["greenhouse"]]
    vni = GreenhouseIngestion("greenhouse_ats", GreenhouseModel)
    vni.run(companies=tokens, dt=dt)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )
    run_greenhouse_ats()

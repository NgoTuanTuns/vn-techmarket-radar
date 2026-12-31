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


class SmartrecruitersModel(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)
    source_name: str = "smartrecruiters_ats"
    ingested_at_utc: datetime = Field(default_factory=lambda: datetime.now(UTC))
    id: str
    uuid: str | None = None
    title: str = Field(alias="name")
    company_identifier: str = Field(validation_alias=AliasPath("company", "identifier"))
    company_name: str = Field(validation_alias=AliasPath("company", "name"))
    ref: str
    released_date: datetime = Field(alias="releasedDate")
    city: str | None = Field(
        default=None, validation_alias=AliasPath("location", "city")
    )
    region: str | None = Field(
        default=None, validation_alias=AliasPath("location", "region")
    )
    isremote: bool = Field(
        default=False, validation_alias=AliasPath("location", "remote")
    )
    ishybrid: bool = Field(
        default=False, validation_alias=AliasPath("location", "hybrid")
    )
    function_label: str | None = Field(
        default=None, validation_alias=AliasPath("function", "label")
    )
    industry_label: str | None = Field(
        default=None, validation_alias=AliasPath("industry", "label")
    )
    type_of_employment: str | None = Field(
        default=None, validation_alias=AliasPath("typeOfEmployment", "label")
    )
    experience_level: str | None = Field(
        default=None, validation_alias=AliasPath("experienceLevel", "label")
    )
    visibility: str | None = None
    language_code: str | None = Field(
        default=None, validation_alias=AliasPath("language", "code")
    )

    @field_validator("company_name", mode="before")
    @classmethod
    def strip_company(cls, v: Any) -> Any:
        return v.strip() if isinstance(v, str) else ""

    @field_validator("released_date", mode="after")
    @classmethod
    def parse_smartrecruiters_datetime(cls, v: Any) -> Any:
        if v is None:
            return None
        return v.astimezone(UTC) if v.tzinfo else v.replace(tzinfo=UTC)


class SmartrecruitersIngestion(BaseExtractor):
    @retry(
        stop=stop_after_attempt(3), wait=wait_exponential(multiplier=2, min=2, max=10)
    )
    def fetch_jobs(self, companies: list[str], max_pages: int = 50) -> list[dict]:
        logger.info("[%s] Starting to fetch the jobs!", self.source_name)
        seen_jobs: set[str] = set()
        all_jobs: list[dict] = []
        with httpx.Client(
            timeout=15.0, headers={"User-Agent": "vn-techmarket-radar/0.1"}
        ) as client:
            for company_id in companies:
                for page in range(max_pages):
                    resp = client.get(
                        f"https://api.smartrecruiters.com/v1/companies/{company_id}/postings",
                        params={"country": "vn", "limit": 100, "offset": page * 100},
                    )
                    resp.raise_for_status()
                    body = resp.json()
                    batch = body.get("content") or []
                    if not batch:
                        break
                    for job in batch:
                        job_id = job.get("id", "")
                        if job_id not in seen_jobs:
                            seen_jobs.add(job_id)
                            all_jobs.append(job)

                    if len(batch) < 100 or page * 100 + 100 >= body.get(
                        "totalFound", 0
                    ):
                        break
                    time.sleep(1.5)
                time.sleep(1.5)
            logger.info("[%s] Fetched %d jobs", self.source_name, len(all_jobs))
        return all_jobs


def run_smartrecruiters_ats(
    config_path: str | Path = "config/vn_companies.yml", dt: str | None = None
) -> None:
    with open(config_path, "r", encoding="utf-8") as file:
        cfg = yaml.safe_load(file)
    companies = [c["company_id"] for c in cfg["smartrecruiters"]]
    vni = SmartrecruitersIngestion("smartrecruiters_ats", SmartrecruitersModel)
    vni.run(
        dt=dt,
        companies=companies,
    )


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )

    run_smartrecruiters_ats()

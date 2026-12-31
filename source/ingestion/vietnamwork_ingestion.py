import logging
import time
from datetime import UTC, datetime
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator
from tenacity import retry, stop_after_attempt, wait_exponential

from source.ingestion.base import BaseExtractor

logger = logging.getLogger(__name__)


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

    @field_validator("created_on", "approved_on", "expired_on", mode="after")
    @classmethod
    def parse_vietnamworks_datetime(cls, v: Any) -> Any:
        if v is None:
            return None
        return v.astimezone(UTC) if v.tzinfo else v.replace(tzinfo=UTC)


class VietnamWorkIngestion(BaseExtractor):
    @retry(
        stop=stop_after_attempt(3), wait=wait_exponential(multiplier=2, min=2, max=10)
    )
    def fetch_jobs(
        self, url: str, hits_per_page: int = 50, max_pages: int = 50
    ) -> list[dict]:
        logger.info("[%s] Starting to fetch the jobs!", self.source_name)
        all_jobs: list[dict] = []
        seen_ids: set[int] = set()
        with httpx.Client(
            timeout=15.0, headers={"User-Agent": "vn-techmarket-radar/0.1"}
        ) as client:
            for page in range(max_pages):
                payload = {
                    "userId": 0,
                    "query": "",
                    "filter": [
                        {
                            "field": "jobFunction",
                            "value": '[{"parentId":5,"childrenIds":[-1]}]',
                        }
                    ],
                    "hitsPerPage": hits_per_page,
                    "page": page,
                }
                resp = client.post(url, json=payload)
                resp.raise_for_status()
                body = resp.json()

                batch = body.get("data", [])
                if not batch:
                    break

                for job in batch:
                    job_id = job.get("jobId")
                    if job_id not in seen_ids:
                        seen_ids.add(job_id)
                        all_jobs.append(job)

                nb_pages = body.get("meta", {}).get("nbPages")
                if len(batch) < hits_per_page or (
                    nb_pages is not None and page + 1 >= nb_pages
                ):
                    break

                time.sleep(1.5)
            logger.info("[%s] Fetched %d jobs", self.source_name, len(all_jobs))
        return all_jobs


def run_vietnamworks(dt: str | None = None) -> None:
    vni = VietnamWorkIngestion("vietnamworks", VietnamWorksModel)
    vni.run(url="https://ms.vietnamworks.com/job-search/v1.0/search", dt=dt)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )
    run_vietnamworks()

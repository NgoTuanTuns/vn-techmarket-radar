import logging
import time
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import httpx
from pydantic import AliasPath, BaseModel, ConfigDict, Field, field_validator
from tenacity import retry, stop_after_attempt, wait_exponential

from source.ingestion.base import BaseExtractor

logger = logging.getLogger(__name__)
VN_TZ = timezone(timedelta(hours=7))


class SaraminModel(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)
    source_name: str = "saramin"
    ingested_at_utc: datetime = Field(default_factory=lambda: datetime.now(UTC))
    id: int
    title: str
    detail_url: str
    company_id: int | None = Field(
        default=None, validation_alias=AliasPath("company", "id")
    )
    company_display_name: str = Field(
        validation_alias=AliasPath("company", "display_name")
    )
    company_size: str | None = Field(
        default=None, validation_alias=AliasPath("company", "company_size")
    )

    is_salary_visible: bool = False
    salary_is_negotiable: bool = Field(
        default=True, validation_alias=AliasPath("salary", "is_negotiable")
    )
    salary_min_filter: int | None = Field(
        default=None, validation_alias=AliasPath("salary", "min_filter")
    )
    salary_max_filter: int | None = Field(
        default=None, validation_alias=AliasPath("salary", "max_filter")
    )
    salary_currency: str | None = Field(
        default=None, validation_alias=AliasPath("salary", "currency")
    )
    salary_unit: str | None = Field(
        default=None, validation_alias=AliasPath("salary", "unit")
    )

    address_region: list[str] | None = Field(
        default=None, validation_alias=AliasPath("addresses", "address_region_array")
    )
    skills: list[str] | None = Field(default=None, alias="skills_arr")
    job_levels: list[str] | None = Field(default=None, alias="job_levels_arr")
    job_type: str | None = Field(default=None, alias="job_types_str")
    contract_types: str | None = Field(default=None, alias="contract_types_str")
    experiences: str | None = Field(default=None, alias="experiences_str")
    responsibilities_original: str | None = Field(default=None)
    requirements_original: str | None = Field(default=None)
    benefits_v2: list[str] | None = Field(default=None)
    status_display: str | None = Field(default=None)
    published_datetime: datetime = Field(
        validation_alias=AliasPath("published", "datetime")
    )
    expires_datetime: datetime | None = Field(
        default=None, validation_alias=AliasPath("expires", "datetime")
    )
    refreshed_datetime: datetime | None = Field(
        default=None, validation_alias=AliasPath("refreshed", "datetime")
    )

    @field_validator("company_display_name", mode="before")
    @classmethod
    def strip_company(cls, v: Any) -> Any:
        return v.strip() if isinstance(v, str) else ""

    @field_validator("salary_is_negotiable", mode="before")
    @classmethod
    def parse_negotiable(cls, v: Any) -> Any:
        return str(v) == "1" if v is not None else True

    @field_validator("benefits_v2", mode="before")
    @classmethod
    def benefits_v2_validator(cls, v: Any) -> Any:
        if not isinstance(v, list):
            return []
        return [
            be.get("description", "")
            for be in v
            if isinstance(be, dict) and be.get("description")
        ]

    @field_validator(
        "published_datetime", "expires_datetime", "refreshed_datetime", mode="before"
    )
    @classmethod
    def parse_saramin_datetime(cls, v: Any) -> Any:
        if not isinstance(v, str) or not v.strip():
            return None
        return (
            datetime.strptime(v.strip(), "%H:%M:%S %d-%m-%Y")
            .replace(tzinfo=VN_TZ)
            .astimezone(UTC)
        )


class SaraminIngestion(BaseExtractor):
    @retry(
        stop=stop_after_attempt(3), wait=wait_exponential(multiplier=2, min=2, max=10)
    )
    def fetch_jobs(self, url: str, max_pages: int = 50) -> list[dict]:
        logger.info("[%s] Starting to fetch the jobs!", self.source_name)
        all_jobs: list[dict] = []
        seen_jobs: set[int] = set()
        with httpx.Client(
            timeout=15.0, headers={"User-Agent": "vn-techmarket-radar/0.1"}
        ) as client:
            for page in range(1, max_pages + 1):
                params = {
                    "job_categories_ids": "2,3,4,5,6,7,8,9,10,11,12,13,67",
                    "page": page,
                    "fields[job]": (
                        "id,title,salary,slug,company,expires,extra_skills,skills_str,skills_arr,"
                        "skills_ids,job_types_str,job_levels_str,job_levels_arr,job_levels_ids,"
                        "addresses,status_display,detail_url,job_url,published,refreshed,applied,"
                        "candidate,features,contract_types_ids,is_free,is_basic,is_basic_plus,"
                        "is_distinction,level,contract_types_str,experiences_str,job_category_id,benefits_v2"
                    ),
                    "fields[company]": (
                        "tagline,addresses,skills_arr,industries_arr,industries_ids,industries_str,"
                        "image_cover,num_job_openings,company_size,nationalities_str,skills_str,"
                        "skills_ids,num_employees"
                    ),
                    "locale": "vi_VN",
                }

                resp = client.get(url, params=params)

                resp.raise_for_status()
                body = resp.json()

                batch = body.get("data") or []
                if not batch:
                    break
                for job in batch:
                    id = job.get("id", "")
                    if id not in seen_jobs:
                        seen_jobs.add(id)
                        all_jobs.append(job)

                last_page = body.get("meta", {}).get("last_page")
                if last_page is not None and page >= last_page:
                    break
                time.sleep(1.5)
            logger.info("[%s] Fetched %d jobs", self.source_name, len(all_jobs))
        return all_jobs


def run_saramin(dt: str | None = None) -> None:
    vni = SaraminIngestion("saramin", SaraminModel)
    vni.run(url="https://api.saramin.vn/td/v2/jobs/search/v2", dt=dt)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )

    run_saramin()

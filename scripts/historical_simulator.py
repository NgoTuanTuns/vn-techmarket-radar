import io
import logging
import os
from datetime import UTC, date, datetime, timedelta

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

from source.ingestion.greenhouse_ingestion import GreenhouseModel
from source.ingestion.remotive_ingestion import RemotiveModel
from source.ingestion.saramin_ingestion import SaraminModel
from source.ingestion.smartrecruiters_ingestion import SmartrecruitersModel
from source.ingestion.vietnamwork_ingestion import VietnamWorksModel

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

SIM_DAYS = 60
SIM_PREFIX = "sim_bronze"


def _upload_parquet(
    s3_client,
    bucket: str,
    source_name: str,
    dt: date,
    rows: list[dict],
) -> None:
    if not rows:
        return
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), buf)
    key = f"{SIM_PREFIX}/source={source_name}/dt={dt.isoformat()}/jobs.parquet"
    s3_client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def _build_day_records(
    day_idx: int, snap_date: date, start_date: date
) -> dict[str, list[dict]]:
    """Build validated Bronze records for a single simulated day (day_idx: 0..59)."""
    snap_ts = datetime(
        snap_date.year, snap_date.month, snap_date.day, 2, 0, 0, tzinfo=UTC
    )

    vw_jobs: list[dict] = []
    saramin_jobs: list[dict] = []
    remotive_jobs: list[dict] = []
    gh_jobs: list[dict] = []
    sr_jobs: list[dict] = []

    # 1. ACTIVE HIRING (VN Job Board — opened 10 days before end, disclosed salary)
    if day_idx >= SIM_DAYS - 10:
        posted_dt = datetime.combine(
            start_date + timedelta(days=SIM_DAYS - 10), datetime.min.time(), tzinfo=UTC
        )
        vw_jobs.append(
            VietnamWorksModel(
                ingested_at_utc=snap_ts,
                jobId=900001,
                jobTitle="Senior Data Engineer",
                jobUrl="https://vietnamworks.com/sim-active-de-900001",
                companyId=1001,
                companyName="VNG Corporation",
                isSalaryVisible=True,
                salaryMin=35_000_000,
                salaryMax=50_000_000,
                salaryCurrency="VND",
                prettySalary="35 - 50 triệu",
                workingLocations=[{"cityName": "Ho Chi Minh"}],
                skills=[
                    {"skillName": "Python"},
                    {"skillName": "dbt"},
                    {"skillName": "SQL"},
                ],
                jobLevel="Experienced (non-manager)",
                yearsOfExperience=3,
                jobDescription="<p>Build modern lakehouse with DuckDB, dbt, Airflow, Python, SQL.</p>",
                jobRequirement="<p>3+ years Data Engineering.</p>",
                createdOn=posted_dt,
                expiredOn=posted_dt + timedelta(days=30),
                isReposted=False,
                isRefreshJob=False,
                refreshInfo=[],
            ).model_dump()
        )

    # 2. ACTIVE HIRING (Global Remote — Remotive, opened 12 days before end)
    if day_idx >= SIM_DAYS - 12:
        posted_dt = datetime.combine(
            start_date + timedelta(days=SIM_DAYS - 12), datetime.min.time(), tzinfo=UTC
        )
        remotive_jobs.append(
            RemotiveModel(
                ingested_at_utc=snap_ts,
                id=910001,
                title="Remote Analytics Engineer",
                url="https://remotive.com/sim-remote-ae-910001",
                company_name="DataFlow Global",
                category="Data",
                tags=["dbt", "SQL", "Python"],
                job_type="full_time",
                publication_date=posted_dt,
                candidate_required_location="Worldwide",
                salary="$72k - $96k /year",
                description="<p>Own dbt models, Snowflake, Python, SQL pipelines.</p>",
            ).model_dump()
        )

    # 3. EVERGREEN / TALENT POOL (Direct ATS — open 65 days continuously with Talent Pool title)
    evergreen_posted = datetime.combine(
        start_date - timedelta(days=5), datetime.min.time(), tzinfo=UTC
    )
    gh_jobs.append(
        GreenhouseModel(
            ingested_at_utc=snap_ts,
            id=920001,
            internal_job_id=5001,
            requisition_id="EVG-001",
            title="Backend Engineer - Talent Pool",
            company_name="Axon",
            absolute_url="https://job-boards.greenhouse.io/axon/jobs/920001",
            location={"name": "Ho Chi Minh City, Vietnam"},
            first_published=evergreen_posted,
            updated_at=evergreen_posted,
            content="<p>Always hiring Backend Engineers (Golang, Kubernetes, AWS).</p>",
            metadata=[],
        ).model_dump()
    )

    # 4. SUSPECTED GHOST JOB (Multi-board > 60d, hidden salary, 3 gap-reposts > 3 days, frozen)
    ghost_posted = datetime.combine(
        start_date - timedelta(days=6), datetime.min.time(), tzinfo=UTC
    )
    ghost_gap_days = set(range(10, 15)) | set(range(25, 30)) | set(range(40, 45))
    if day_idx not in ghost_gap_days:
        vw_jobs.append(
            VietnamWorksModel(
                ingested_at_utc=snap_ts,
                jobId=900004,
                jobTitle="Java Backend Developer",
                jobUrl="https://vietnamworks.com/sim-ghost-java-900004",
                companyId=1004,
                companyName="Outsourcing Phantom JSC",
                isSalaryVisible=False,
                salaryMin=0,
                salaryMax=0,
                salaryCurrency="VND",
                prettySalary="Thương lượng",
                workingLocations=[{"cityName": "Ha Noi"}],
                skills=[{"skillName": "Java"}, {"skillName": "Spring Boot"}],
                jobLevel="Experienced (non-manager)",
                yearsOfExperience=2,
                jobDescription="<p>Java Spring Boot Microservices PostgreSQL.</p>",
                jobRequirement="<p>2+ years Java.</p>",
                createdOn=ghost_posted,
                expiredOn=snap_ts + timedelta(days=30),
                isReposted=True,
                isRefreshJob=False,
                refreshInfo=[],
            ).model_dump()
        )
        saramin_jobs.append(
            SaraminModel(
                ingested_at_utc=snap_ts,
                id=930004,
                title="Java Backend Developer",
                detail_url="https://saramin.vn/viec-lam/sim-ghost-java-930004",
                company={
                    "id": 2004,
                    "display_name": "Outsourcing Phantom JSC",
                    "company_size": "50-99",
                },
                is_salary_visible=False,
                salary={
                    "is_negotiable": "1",
                    "min_filter": 0,
                    "max_filter": 0,
                    "currency": "VND",
                    "unit": "MONTH",
                },
                addresses={"address_region_array": ["Thành phố Hà Nội"]},
                skills_arr=["Java", "Spring Boot"],
                job_levels_arr=["Nhân viên"],
                job_types_str="Trực tiếp",
                contract_types_str="Fulltime",
                experiences_str="2 năm",
                responsibilities_original="<p>Develop Java Spring Boot APIs.</p>",
                requirements_original="<p>Java, SQL, Docker.</p>",
                benefits_v2=[],
                status_display="Open",
                published={"datetime": ghost_posted.strftime("00:00:00 %d-%m-%Y")},
                expires={
                    "datetime": (snap_ts + timedelta(days=30)).strftime(
                        "00:00:00 %d-%m-%Y"
                    )
                },
                refreshed={"datetime": ghost_posted.strftime("00:00:00 %d-%m-%Y")},
            ).model_dump()
        )

    zombie_posted = datetime.combine(start_date, datetime.min.time(), tzinfo=UTC)
    vw_jobs.append(
        VietnamWorksModel(
            ingested_at_utc=snap_ts,
            jobId=900005,
            jobTitle="Senior Frontend Engineer",
            jobUrl="https://vietnamworks.com/sim-zombie-fe-900005",
            companyId=1005,
            companyName="NAVER Vietnam",
            isSalaryVisible=False,
            salaryMin=0,
            salaryMax=0,
            salaryCurrency="USD",
            prettySalary="Thương lượng",
            workingLocations=[{"cityName": "Ha Noi"}],
            skills=[{"skillName": "React"}, {"skillName": "TypeScript"}],
            jobLevel="Experienced (non-manager)",
            yearsOfExperience=4,
            jobDescription="<p>Build web apps with React, TypeScript, Next.js.</p>",
            jobRequirement="<p>4+ years Frontend.</p>",
            createdOn=zombie_posted,
            expiredOn=snap_ts + timedelta(days=20),
            isReposted=False,
            isRefreshJob=False,
            refreshInfo=[],
        ).model_dump()
    )
    if day_idx < 45:
        gh_jobs.append(
            GreenhouseModel(
                ingested_at_utc=snap_ts,
                id=920005,
                internal_job_id=5005,
                requisition_id="ZMB-005",
                title="Senior Frontend Engineer",
                company_name="NAVER Vietnam",
                absolute_url="https://job-boards.greenhouse.io/navervietnam/jobs/920005",
                location={"name": "Hanoi, Vietnam"},
                first_published=zombie_posted,
                updated_at=zombie_posted,
                content="<p>Build web apps with React, TypeScript, Next.js.</p>",
                metadata=[],
            ).model_dump()
        )

    if day_idx >= SIM_DAYS - 15:
        sr_posted = datetime.combine(
            start_date + timedelta(days=SIM_DAYS - 15), datetime.min.time(), tzinfo=UTC
        )
        sr_jobs.append(
            SmartrecruitersModel(
                ingested_at_utc=snap_ts,
                id="940001",
                uuid="sim-uuid-940001",
                name="DevOps Engineer",
                company={"identifier": "BoschGroup", "name": "Bosch Group"},
                ref="https://api.smartrecruiters.com/v1/companies/BoschGroup/postings/940001",
                releasedDate=sr_posted,
                location={
                    "city": "Ho Chi Minh",
                    "region": "Ho Chi Minh",
                    "remote": False,
                    "hybrid": True,
                },
                function={"label": "Information Technology"},
                industry={"label": "Information Technology And Services"},
                typeOfEmployment={"label": "Full-time"},
                experienceLevel={"label": "Mid-Senior Level"},
                visibility="PUBLIC",
                language={"code": "en"},
            ).model_dump()
        )

    return {
        "vietnamworks": vw_jobs,
        "saramin": saramin_jobs,
        "remotive": remotive_jobs,
        "greenhouse_ats": gh_jobs,
        "smartrecruiters_ats": sr_jobs,
    }


def run_simulation(days: int = SIM_DAYS) -> None:
    load_dotenv()
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"),
    )
    bucket = os.getenv("MINIO_BUCKET", "vn-techmarket-lakehouse")

    end_date = datetime.now(UTC).date()
    start_date = end_date - timedelta(days=days - 1)
    logger.info(
        "Generating %d days of simulated Bronze data (%s -> %s) into s3://%s/%s/",
        days,
        start_date,
        end_date,
        bucket,
        SIM_PREFIX,
    )

    total_files = 0
    for day_idx in range(days):
        snap_date = start_date + timedelta(days=day_idx)
        by_source = _build_day_records(day_idx, snap_date, start_date)
        for source_name, rows in by_source.items():
            if rows:
                _upload_parquet(s3, bucket, source_name, snap_date, rows)
                total_files += 1

    logger.info(
        "Simulation complete! Uploaded %d Parquet partitions to %s/.",
        total_files,
        SIM_PREFIX,
    )


if __name__ == "__main__":
    run_simulation()

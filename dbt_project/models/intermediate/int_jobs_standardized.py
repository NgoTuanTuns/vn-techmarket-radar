import hashlib
import re
import sys
from pathlib import Path

import pyarrow as pa

ROOT_DIR = next(
    p for p in (Path.cwd(), *Path.cwd().parents) if (p / "pyproject.toml").exists()
)
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))
from source.utils.vn_location_normalizer import (  # noqa: E402
    location_normalizer,
    no_accent_vietnamese,
)
from source.utils.vn_salary_normalizer import load_fx_rates, salary_normalizer  # noqa: E402
from source.utils.vn_skill_extractor import load_taxonomy, skill_extractor  # noqa: E402

LEGAL_TERMS_RE = re.compile(
    r"\b(?:chi nhanh|cong ty co phan|cong ty tnhh|cong ty|cty cp|cty tnhh|"
    r"joint[- ]stock company|company limited|co\.?,?\s*ltd\.?|jsc|ltd|llc|inc|corp|vietnam|viet nam)\b",
    re.IGNORECASE,
)

ROLE_CATEGORIES: dict[str, tuple[str, ...]] = {
    "Analytics Engineer": ("analytics engineer", "dbt engineer", "bi engineer"),
    "Data Engineer": (
        "data engineer",
        "data engineering",
        "ky su du lieu",
        "ki su du lieu",
        "etl developer",
        "big data",
        "data platform",
        "data warehouse",
    ),
    "Data Scientist": ("data scientist", "data science", "khoa hoc du lieu"),
    "Data Analyst": (
        "data analyst",
        "business intelligence",
        "bi analyst",
        "bi developer",
        "phan tich du lieu",
        "product analyst",
    ),
    "AI/ML": (
        "ai",
        "ml",
        "ai engineer",
        "ml engineer",
        "machine learning",
        "deep learning",
        "nlp",
        "computer vision",
        "genai",
        "llm",
        "mlops",
        "tri tue nhan tao",
    ),
    "DevOps/Cloud": (
        "devops",
        "devsecops",
        "sre",
        "site reliability",
        "cloud engineer",
        "cloud architect",
        "infrastructure",
        "system engineer",
        "system admin",
        "sysadmin",
        "quan tri he thong",
        "platform engineer",
    ),
    "Security": (
        "security",
        "cybersecurity",
        "infosec",
        "pentest",
        "soc analyst",
        "an toan thong tin",
        "bao mat",
    ),
    "QA/QC": (
        "qa",
        "qc",
        "qa qc",
        "tester",
        "test engineer",
        "quality assurance",
        "quality control",
        "automation test",
        "kiem thu",
        "dam bao chat luong",
    ),
    "Mobile": (
        "mobile",
        "ios",
        "android",
        "flutter",
        "react native",
        "swift",
        "kotlin",
    ),
    "Fullstack": ("fullstack", "full stack", "full-stack"),
    "Frontend": (
        "frontend",
        "front end",
        "front-end",
        "reactjs",
        "react developer",
        "vuejs",
        "angular",
        "web developer",
    ),
    "Backend": (
        "backend",
        "back end",
        "back-end",
        "software engineer",
        "software developer",
        "lap trinh vien",
        "java developer",
        "python developer",
        "golang",
        "nodejs",
        "dotnet",
        "php developer",
        "ruby developer",
        "embedded",
        "firmware",
    ),
    "ERP/SAP": ("sap", "erp", "odoo", "salesforce", "dynamics 365"),
    "Product/PM": (
        "product manager",
        "product owner",
        "project manager",
        "scrum master",
        "business analyst",
        "brse",
        "quan ly du an",
    ),
}

SENIORITY_LEVELS: dict[str, tuple[str, ...]] = {
    "Intern": ("intern", "internship", "thuc tap"),
    "Fresher": ("fresher", "graduate", "moi ra truong", "entry level"),
    "Junior": ("junior", "jr"),
    "Lead/Staff": (
        "tech lead",
        "team lead",
        "lead",
        "staff",
        "principal",
        "architect",
        "truong nhom",
    ),
    "Manager": (
        "manager",
        "head of",
        "director",
        "vp",
        "cto",
        "truong phong",
        "giam doc",
    ),
    "Senior": ("senior", "sr", "chuyen gia"),
    "Mid": ("middle", "mid", "experienced", "nhan vien", "chuyen vien"),
}


def classify_role(title_normalized: str) -> str:
    for role, keywords in ROLE_CATEGORIES.items():
        if any(re.search(rf"\b{re.escape(kw)}\b", title_normalized) for kw in keywords):
            return role
    return "Other"


def classify_seniority(title_normalized: str, raw_job_level: str | None = None) -> str:
    combined = f"{title_normalized} {no_accent_vietnamese(raw_job_level or '').lower()}"
    for level, keywords in SENIORITY_LEVELS.items():
        if any(re.search(rf"\b{re.escape(kw)}\b", combined) for kw in keywords):
            return level
    return "Unknown"


def company_normalizer(raw_company_name: str | None) -> str:
    base = no_accent_vietnamese(raw_company_name or "").lower()
    cleaned = LEGAL_TERMS_RE.sub(" ", base)
    cleaned = re.sub(r"[^a-z0-9]+", " ", cleaned).strip()
    return cleaned or base.strip()


def title_normalizer(raw_job_title: str | None) -> str:
    base = no_accent_vietnamese(raw_job_title or "").strip().lower()
    base = base.replace("c++", "cpp").replace("c#", "csharp").replace(".net", "dotnet")
    cleaned = re.sub(r"[^a-z0-9]+", " ", base).strip()
    return cleaned


def job_fingerprint(
    company_norm: str | None, title_norm: str | None, city_norm: str | None
):
    return hashlib.sha256(
        f"{company_norm}|{title_norm}|{city_norm}".encode()
    ).hexdigest()


def model(dbt, session):
    dbt.config(materialized="table")
    stg_ref = [
        dbt.ref("stg_vietnamworks"),
        dbt.ref("stg_remotive"),
        dbt.ref("stg_saramin"),
        dbt.ref("stg_greenhouse_ats"),
        dbt.ref("stg_smartrecruiters_ats"),
    ]
    standardized = []

    rows = []
    for ref in stg_ref:
        rows.extend(ref.to_arrow_table().to_pylist())

    dbt.ref("fx_rates")
    fx_rates = load_fx_rates(ROOT_DIR / "dbt_project" / "seeds" / "fx_rates.csv")
    dbt.ref("skills_taxonomy")
    taxonomy = load_taxonomy(ROOT_DIR / "dbt_project" / "seeds" / "skills_taxonomy.csv")

    for row in rows:
        city_norm, market_segment = location_normalizer(
            row["raw_locations"], row["raw_work_mode"], row["source_name"]
        )

        sal = salary_normalizer(
            is_salary_disclosed=row["is_salary_disclosed"],
            raw_salary_min=row["raw_salary_min"],
            raw_salary_max=row["raw_salary_max"],
            raw_salary_currency=row["raw_salary_currency"],
            raw_salary_text=row["raw_salary_text"],
            fx_rates=fx_rates,
        )

        skills = skill_extractor(
            raw_skills=row["raw_skills"],
            raw_description=row["raw_description"],
            taxonomy=taxonomy,
        )
        normalized_title = title_normalizer(row["raw_job_title"])
        normalized_company = company_normalizer(row["raw_company_name"])

        standardized.append(
            {
                "job_fingerprint": job_fingerprint(
                    company_norm=normalized_company,
                    title_norm=normalized_title,
                    city_norm=city_norm,
                ),
                "source_name": row["source_name"],
                "source_job_id": row["source_job_id"],
                "title_raw": row["raw_job_title"],
                "title_normalized": normalized_title,
                "company_name_raw": row["raw_company_name"],
                "company_name_normalized": normalized_company,
                "city_normalized": city_norm,
                "job_url": row["job_url"],
                "market_segment": market_segment,
                "is_salary_disclosed": sal["is_salary_disclosed"],
                "salary_min_vnd_monthly": sal["salary_min_vnd_monthly"],
                "salary_max_vnd_monthly": sal["salary_max_vnd_monthly"],
                "salary_min_usd_monthly": sal["salary_min_usd_monthly"],
                "salary_max_usd_monthly": sal["salary_max_usd_monthly"],
                "salary_text": row["raw_salary_text"],
                "skills": skills,
                "job_description": row["raw_description"],
                "job_level": row["raw_job_level"],
                "role_category": classify_role(normalized_title),
                "seniority_level": classify_seniority(
                    normalized_title, row["raw_job_level"]
                ),
                "posted_at_utc": row["posted_at_utc"],
                "expired_at_utc": row["expired_at_utc"],
                "is_reposted": row["is_reposted"],
                "refresh_count": row["refresh_count"],
                "ingested_at_utc": row["ingested_at_utc"],
                "snapshot_date": row["snapshot_date"],
            }
        )

    return pa.Table.from_pylist(standardized)

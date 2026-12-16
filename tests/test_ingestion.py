import json
from datetime import UTC
from pathlib import Path

import pytest

from source.ingestion.greenhouse_ingestion import GreenhouseModel
from source.ingestion.remotive_ingestion import RemotiveModel
from source.ingestion.saramin_ingestion import SaraminModel
from source.ingestion.smartrecruiters_ingestion import SmartrecruitersModel
from source.ingestion.vietnamwork_ingestion import (
    VietnamWorkIngestion,
    VietnamWorksModel,
)

SAMPLE_DIR = Path("docs/samples")


@pytest.mark.parametrize(
    ("sample_file", "model_cls", "expected_source", "dt_field"),
    [
        ("vietnamworks_samples.json", VietnamWorksModel, "vietnamworks", "created_on"),
        ("remotive_samples.json", RemotiveModel, "remotive", "publication_date"),
        ("saramin_samples.json", SaraminModel, "saramin", "published_datetime"),
        (
            "greenhouse_ats_samples.json",
            GreenhouseModel,
            "greenhouse_ats",
            "first_published",
        ),
        (
            "smartrecruiters_ats_samples.json",
            SmartrecruitersModel,
            "smartrecruiters_ats",
            "released_date",
        ),
    ],
)
def test_models_validate_samples_and_utc(
    sample_file, model_cls, expected_source, dt_field
):
    with open(SAMPLE_DIR / sample_file, encoding="utf-8") as f:
        raw_items = json.load(f)

    assert len(raw_items) > 0
    for item in raw_items:
        parsed = model_cls.model_validate(item)
        assert parsed.source_name == expected_source
        assert getattr(parsed, dt_field).tzinfo == UTC


def test_drop_vietnamworks_pii():
    with open(SAMPLE_DIR / "vietnamworks_samples.json", encoding="utf-8") as f:
        raw_items = json.load(f)

    parsed = VietnamWorksModel.model_validate(raw_items[0])
    dumped_item = parsed.model_dump()
    for pii_col in ("contactName", "emailAddress", "userId", "createdBy"):
        assert pii_col not in dumped_item


def test_strip_remotive_company_name():
    with open(SAMPLE_DIR / "remotive_samples.json", encoding="utf-8") as f:
        raw_items = json.load(f)

    parsed = RemotiveModel.model_validate(raw_items[1])
    assert parsed.company_name == "Coalition Technologies"


def test_saramin_salary_edge_case():
    with open(SAMPLE_DIR / "saramin_samples.json", encoding="utf-8") as f:
        raw_items = json.load(f)

    job_negotiable = SaraminModel.model_validate(raw_items[0])
    job_masked_salary = SaraminModel.model_validate(raw_items[1])

    assert job_negotiable.salary_is_negotiable is True
    assert job_masked_salary.salary_is_negotiable is False
    assert job_masked_salary.salary_min_filter == 6_000_000
    assert job_masked_salary.salary_max_filter == 7_000_000


def test_validate_jobs():
    with open(SAMPLE_DIR / "vietnamworks_samples.json", encoding="utf-8") as f:
        raw_items = json.load(f)
    bad_record = {"jobId": "invalid_int", "companyName": "Broken Corp"}

    vni = VietnamWorkIngestion("vietnamwork", VietnamWorksModel)
    vj, bj = vni.validate_jobs([raw_items[0], bad_record])
    assert len(vj) == 1
    assert len(bj) == 1
    assert "reasons" in bj[0] and bj[0]["reasons"]

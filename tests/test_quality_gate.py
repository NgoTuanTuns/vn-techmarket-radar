from datetime import UTC, datetime

import duckdb
import yaml

from quality.run_quality_gate import run_quality_checks


def _load_cfg() -> dict:
    with open("quality/checks.yml", encoding="utf-8") as f:
        return yaml.safe_load(f)


def _make_memory_db(rows: list[tuple]) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("""
        CREATE TABLE int_jobs_deduped (
            job_fingerprint VARCHAR,
            title_normalized VARCHAR,
            company_name_normalized VARCHAR,
            city_normalized VARCHAR,
            market_segment VARCHAR,
            snapshot_date DATE,
            salary_min_vnd_monthly BIGINT,
            salary_max_vnd_monthly BIGINT,
            ingested_at_utc TIMESTAMPTZ
        )
    """)
    if rows:
        con.executemany(
            "INSERT INTO int_jobs_deduped VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
    return con


def test_quality_gate():
    now = datetime.now(UTC)
    normal_row = [
        (
            "isjdauejr",
            "Senior Date Engineer",
            "Cong ty TNHH ABCD",
            "Ho Chi Minh city",
            "VN_Onsite_Hybrid",
            now.date(),
            25_000_000,
            35_000_000,
            now,
        )
    ]
    contaminated_row = [
        (
            "asefawfdawef",
            "Senior Software Engineer",
            "Cong ty TNHH ABCD",
            "Ho Chi Minh city",
            "VN_Onsite_Hybrid",
            now.date(),
            -5_000_000,
            35_000_000,
            now,
        ),
    ]
    empty_row = []
    cfg = _load_cfg()
    con = _make_memory_db(normal_row)
    assert not run_quality_checks(con, cfg)
    con.close()
    con = _make_memory_db(contaminated_row)
    assert any("Salary Sanity" in i for i in run_quality_checks(con, cfg))
    con.close()
    con = _make_memory_db(empty_row)
    assert any("Volume Anomaly" in f for f in run_quality_checks(con, cfg))
    con.close()

import logging
from datetime import UTC, datetime

import duckdb
import yaml

logger = logging.getLogger(__name__)


def run_quality_checks(
    con: duckdb.DuckDBPyConnection,
    cfg: dict,
    check_freshness: bool = True,
) -> list[str]:
    failures = []
    table = cfg["table"]
    max_drop_pct_vs_7d_avg = cfg["volume"]["max_drop_pct_vs_7d_avg"]
    min_daily_rows = cfg["volume"]["min_daily_rows"]
    timestamp_column = cfg["freshness"]["timestamp_column"]
    max_age_hours = cfg["freshness"]["max_age_hours"]
    min_sal = cfg["salary_sanity"]["min_vnd_monthly"]
    max_sal = cfg["salary_sanity"]["max_vnd_monthly"]
    column_names = [row[0] for row in con.execute(f"DESCRIBE {table}").fetchall()]
    for i in cfg["required_columns"]:
        if i not in column_names:
            failures.append(f"Table did not contain {i} column")

    for col in cfg["required_columns"]:
        if col in column_names:
            null_cnt = (
                con.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE {col} IS NULL"
                ).fetchone()
                or [0]
            )[0]
            if null_cnt > 0:
                failures.append(f"Column '{col}' has {null_cnt} NULL rows in {table}")

    volume_rows = con.execute(
        f"SELECT COUNT(*) FROM {table} GROUP BY snapshot_date ORDER BY snapshot_date DESC LIMIT 8"
    ).fetchall()
    volume_per_day = [row[0] for row in volume_rows]

    if not volume_per_day:
        failures.append(f"Volume Anomaly: There is no rows in the {table}")
    else:
        latest_cnt = volume_per_day[0]
        if latest_cnt < min_daily_rows:
            failures.append("Volume Anomaly: The latest snapshot_date contains no rows")

        if len(volume_per_day) >= 2:
            avg_prev = sum(volume_per_day[1:]) / (len(volume_per_day) - 1)
            drop_pct = (avg_prev - latest_cnt) / avg_prev * 100
            if drop_pct > max_drop_pct_vs_7d_avg:
                failures.append(
                    f"Volume Anomaly: latest={latest_cnt} rows dropped {drop_pct:.1f}% "
                    f"vs 7d avg={avg_prev:.1f} (max allowed={max_drop_pct_vs_7d_avg}%)"
                )

    salary_sanity_cnt = (
        con.execute(
            f"""SELECT COUNT(*) FROM {table}
        WHERE salary_min_vnd_monthly > salary_max_vnd_monthly
        OR salary_min_vnd_monthly < {min_sal}
        OR salary_min_vnd_monthly > {max_sal}
        OR salary_max_vnd_monthly > {max_sal}
        OR salary_min_vnd_monthly < {min_sal}"""
        ).fetchone()
        or [0]
    )[0]

    if salary_sanity_cnt > 0:
        failures.append(
            f"Salary Sanity: {salary_sanity_cnt} row(s) violated min<=max "
            f"or bounds [{min_sal:,}..{max_sal:,}] VND/month"
        )

    if check_freshness:
        max_ts = (
            con.execute(f"SELECT MAX({timestamp_column}) FROM {table}").fetchone()
            or [None]
        )[0]
        if max_ts is None:
            failures.append("Freshness: no timestamp found")
        else:
            if max_ts.tzinfo is None:
                max_ts = max_ts.replace(tzinfo=UTC)
            age_hours = (datetime.now(UTC) - max_ts).total_seconds() / 3600
            if age_hours > max_age_hours:
                failures.append(
                    f"Stale Data: {age_hours:.1f}h old (> {max_age_hours}h)"
                )

    return failures


def run_quality_gate(
    db_path="dbt_project/dev.duckdb",
    checks_path="quality/checks.yml",
    check_freshness=True,
) -> None:
    with open(checks_path, encoding="utf-8") as file:
        cfg = yaml.safe_load(file)
    with duckdb.connect(db_path, read_only=True) as con:
        failures = run_quality_checks(con, cfg, check_freshness)
    if failures:
        for msg in failures:
            logger.error("[QUALITY GATE FAILED] %s", msg)
        raise RuntimeError(f"Quality gate failed with {len(failures)} error(s)")
    logger.info("[QUALITY GATE PASSED] All checks green!")

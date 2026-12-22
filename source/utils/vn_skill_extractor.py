import csv
import html
import re
from pathlib import Path


def compile_taxonomy_rows(rows: list[dict]) -> list[tuple[str, re.Pattern[str]]]:
    compiled: list[tuple[str, re.Pattern[str]]] = []
    for row in rows:
        aliases = [i.strip().lower() for i in row["aliases"].split("|") if i.strip()]
        joined = "|".join(re.escape(a) for a in aliases)
        pattern = re.compile(rf"(?<![a-z0-9])(?:{joined})(?![a-z0-9])")
        compiled.append((row["skill_name"], pattern))
    return compiled


def load_taxonomy(csv_path: str | Path) -> list[tuple[str, re.Pattern[str]]]:
    with open(csv_path, encoding="utf-8") as file:
        return compile_taxonomy_rows(list(csv.DictReader(file)))


def skill_extractor(
    raw_skills: list[str],
    raw_description: str,
    taxonomy: list[tuple[str, re.Pattern[str]]],
):
    text = html.unescape(raw_description or "")
    description = re.sub(r"<[^>]+>", " ", text)
    whole_description = (", ".join(raw_skills or []) + " " + description).lower()

    return sorted(
        [skill for skill, pattern in taxonomy if pattern.search(whole_description)]
    )

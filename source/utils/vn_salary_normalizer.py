import csv
import re
from pathlib import Path

THOUSAND_SEP_RE = re.compile(r"(?<=\d)[,.](?=\d{3}(?!\d))")
NUMBER_RE = re.compile(r"(\d+(?:\.\d+)?)\s*(k|tr|tri[eệ]u|m)?\b", re.IGNORECASE)
HOURLY_RE = re.compile(r"(?:/|\bper\s+|\b)(?:hr|hour|giờ|gio)\b", re.IGNORECASE)
DAILY_RE = re.compile(r"(?:/|\bper\s+|\b)(?:day|ngày|ngay)\b", re.IGNORECASE)
YEARLY_RE = re.compile(
    r"(?:/|\bper\s+|\b)(?:yr|year|annual|annually|năm|nam)\b", re.IGNORECASE
)
NEGOTIABLE_RE = re.compile(
    r"\b(?:thỏa thuận|thoa thuan|thương lượng|thuong luong|negotiable|competitive|tbd)\b",
    re.IGNORECASE,
)
DEFAULT_FX_RATES: dict[str, float] = {
    "VND": 1.0,
    "USD": 25_400.0,
    "EUR": 27_000.0,
    "GBP": 32_000.0,
}
MIN_VND_MONTHLY = 2_000_000
MAX_VND_MONTHLY = 500_000_000


def _empty_result():
    return {
        "is_salary_disclosed": False,
        "salary_min_vnd_monthly": None,
        "salary_max_vnd_monthly": None,
        "salary_min_usd_monthly": None,
        "salary_max_usd_monthly": None,
    }


def load_fx_rates(csv_path: str | Path) -> dict[str, float]:
    with open(csv_path, encoding="utf-8") as file:
        return {
            row["currency_code"]: float(row["rate_to_vnd"])
            for row in csv.DictReader(file)
        }


def _detect_curency(text: str):
    low = text.lower()
    if "$" in low or "usd" in low:
        return "USD"
    if "€" in low or "eur" in low:
        return "EUR"
    if "£" in low or "gbp" in low:
        return "GBP"
    return "VND"


def _parse_salary_text(raw_salary_text: str) -> tuple[float | None, float | None, str]:
    if not raw_salary_text or NEGOTIABLE_RE.search(raw_salary_text):
        return None, None, "VND"

    cleaned = THOUSAND_SEP_RE.sub("", raw_salary_text)
    matches = NUMBER_RE.findall(cleaned)
    if not matches:
        return None, None, "VND"

    shared_suffix = next((suf.lower() for _, suf in reversed(matches) if suf), "")
    values: list[float] = []
    for num_str, suf in matches[:2]:
        val = float(num_str)
        unit = (suf or shared_suffix).lower()
        if unit == "k":
            val *= 1000
        elif unit in ["triệu", "tr", "trieu", "m"]:
            val *= 1_000_000
        values.append(val)

    currency = _detect_curency(raw_salary_text)

    if HOURLY_RE.search(raw_salary_text):
        values = [v * 160 for v in values]
    elif DAILY_RE.search(raw_salary_text):
        values = [v * 22 for v in values]
    elif YEARLY_RE.search(raw_salary_text) or (
        currency in ("USD", "EUR", "GBP") and max(values) >= 15_000
    ):
        values = [v / 12 for v in values]

    if len(values) == 1:
        low = raw_salary_text.lower()
        if any(f in low for f in ("up to", "tới", "toi", "đến", "den", "max")):
            return None, values[0], currency
        if any(f in low for f in ("from", "từ", "tu", "trên", "tren", "min")):
            return values[0], None, currency
        return values[0], values[0], currency

    return values[0], values[1], currency


def salary_normalizer(
    is_salary_disclosed: bool,
    raw_salary_min: int | None,
    raw_salary_max: int | None,
    raw_salary_currency: str | None,
    raw_salary_text: str,
    fx_rates: dict,
) -> dict:
    if is_salary_disclosed and (raw_salary_min or raw_salary_max):
        s_min = float(raw_salary_min) if raw_salary_min else None
        s_max = float(raw_salary_max) if raw_salary_max else None
        currency = (raw_salary_currency or "VND").upper()

    elif raw_salary_text:
        s_min, s_max, currency = _parse_salary_text(raw_salary_text=raw_salary_text)
    else:
        return _empty_result()

    if s_min is None and s_max is None:
        return _empty_result()

    rates = fx_rates or DEFAULT_FX_RATES
    rate = rates.get(currency)
    usd_rate = rates.get("USD", 25_400)
    if not rate:
        return _empty_result()
    s_min_exchanged = round(s_min * rate) if s_min is not None else None
    s_max_exchanged = round(s_max * rate) if s_max is not None else None

    if (
        s_min_exchanged is not None
        and s_max_exchanged is not None
        and s_min_exchanged > s_max_exchanged
    ):
        return _empty_result()
    for v in (s_min_exchanged, s_max_exchanged):
        if v is not None and not (MIN_VND_MONTHLY <= v <= MAX_VND_MONTHLY):
            return _empty_result()

    return {
        "is_salary_disclosed": True,
        "salary_min_vnd_monthly": s_min_exchanged,
        "salary_max_vnd_monthly": s_max_exchanged,
        "salary_min_usd_monthly": round(s_min_exchanged / usd_rate, 2)
        if s_min_exchanged is not None
        else None,
        "salary_max_usd_monthly": round(s_max_exchanged / usd_rate, 2)
        if s_max_exchanged is not None
        else None,
    }

import re

CITY_ALIASES: dict[str, tuple[str, ...]] = {
    "Ho Chi Minh": (
        "ho chi minh",
        "hcmc",
        "tp.hcm",
        "tphcm",
        "hcm",
        "sai gon",
        "saigon",
    ),
    "Hanoi": ("ha noi", "hanoi", "tu liem", "cau giay"),
    "Da Nang": ("da nang", "danang"),
}


def no_accent_vietnamese(s):
    s = re.sub("[áàảãạăắằẳẵặâấầẩẫậ]", "a", s)
    s = re.sub("[ÁÀẢÃẠĂẮẰẲẴẶÂẤẦẨẪẬ]", "A", s)
    s = re.sub("[éèẻẽẹêếềểễệ]", "e", s)
    s = re.sub("[ÉÈẺẼẸÊẾỀỂỄỆ]", "E", s)
    s = re.sub("[óòỏõọôốồổỗộơớờởỡợ]", "o", s)
    s = re.sub("[ÓÒỎÕỌÔỐỒỔỖỘƠỚỜỞỠỢ]", "O", s)
    s = re.sub("[íìỉĩị]", "i", s)
    s = re.sub("[ÍÌỈĨỊ]", "I", s)
    s = re.sub("[úùủũụưứừửữự]", "u", s)
    s = re.sub("[ÚÙỦŨỤƯỨỪỬỮỰ]", "U", s)
    s = re.sub("[ýỳỷỹỵ]", "y", s)
    s = re.sub("[ÝỲỶỸỴ]", "Y", s)
    s = re.sub("đ", "d", s)
    s = re.sub("Đ", "D", s)
    return s


def location_normalizer(
    raw_locations: str, raw_work_mode: str, source_name: str
) -> tuple[str, str]:
    city_normalized = "Other"
    working_locations = no_accent_vietnamese(raw_locations or "").lower()
    if (
        source_name == "remotive"
        and "vietnam" not in working_locations
        and "viet nam" not in working_locations
    ):
        city_normalized = "Remote_Global"
    else:
        for key, val in CITY_ALIASES.items():
            if any(loc in working_locations for loc in val):
                city_normalized = key
                break

    mode_text = no_accent_vietnamese(raw_work_mode or "").strip().lower()
    if source_name == "remotive":
        market_segment = "Global_Remote_APAC"
    elif ("remote" in mode_text or "remote" in working_locations) and (
        city_normalized != "Other"
    ):
        market_segment = "VN_Onsite_Hybrid"
    else:
        market_segment = "VN_Remote"

    return city_normalized, market_segment

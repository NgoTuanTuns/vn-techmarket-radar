from source.utils.vn_location_normalizer import location_normalizer
from source.utils.vn_salary_normalizer import load_fx_rates, salary_normalizer
from source.utils.vn_skill_extractor import load_taxonomy, skill_extractor


def test_salary_normalizer():
    fx_rates = load_fx_rates("dbt_project/seeds/fx_rates.csv")
    existed_salary = salary_normalizer(
        True, 10_000_000, 20_000_000, "VND", "20-25tr", fx_rates
    )
    normal_text_salary = salary_normalizer(
        False, None, None, None, "20 - 25tr", fx_rates
    )
    oob_tex_salary = salary_normalizer(False, None, None, None, "5tr - 600tr", fx_rates)
    up_to_salary = salary_normalizer(False, None, None, None, "up to 2500$", fx_rates)
    per_hour_salary = salary_normalizer(
        False, None, None, None, "$50-$75 /hour", fx_rates
    )
    assert existed_salary["salary_min_vnd_monthly"] == 10_000_000
    assert existed_salary["salary_max_vnd_monthly"] == 20_000_000
    assert normal_text_salary["salary_min_vnd_monthly"] == 20_000_000
    assert normal_text_salary["salary_max_vnd_monthly"] == 25_000_000
    assert oob_tex_salary["salary_min_vnd_monthly"] is None
    assert oob_tex_salary["salary_max_vnd_monthly"] is None
    assert up_to_salary["salary_max_vnd_monthly"] == 2500 * fx_rates["USD"]
    assert per_hour_salary["salary_max_vnd_monthly"] == 75 * 160 * fx_rates["USD"]


def test_skill_extractor():
    raw_skills = ["C#", "SQL", ".NET"]
    raw_description = """<ul>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif; font-size: 15px;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Tham gia khảo s&aacute;t, triển khai, nghiệm thu bộ phần mềm mới; hướng dẫn người d&ugrave;ng, viết quy định sử dụng.</span></span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif; font-size: 15px;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Tiếp nhận b&agrave;n giao phần mềm, cơ sở dữ liệu, t&agrave;i liệu từ nh&agrave; cung cấp; quản l&yacute; phi&ecirc;n bản, cập nhật, n&acirc;ng cấp.</span></span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif; font-size: 15px;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Xử l&yacute; lỗi ph&aacute;t sinh từ c&aacute;c đơn vị; l&agrave;m đầu mối với c&aacute;c nh&agrave; cung cấp phần mềm.</span></span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif; font-size: 15px;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Quản trị, cấu h&igrave;nh, ph&acirc;n quyền c&aacute;c phần mềm d&ugrave;ng chung của Tập đo&agrave;n v&agrave; đơn vị th&agrave;nh vi&ecirc;n.</span></span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif; font-size: 15px;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">X&acirc;y dựng, vận h&agrave;nh kết nối v&agrave; đồng bộ dữ liệu từ c&aacute;c đơn vị về Tập đo&agrave;n.</span></span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif; font-size: 15px;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Hỗ trợ sử dụng phần mềm nghiệp vụ nội bộ; phối hợp nh&agrave; cung cấp chuyển sang phần mềm mới v&agrave; chuyển dữ liệu từ hệ thống cũ.</span></span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif; font-size: 15px;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Sao lưu, phục hồi, theo d&otilde;i hoạt động hệ thống, bảo đảm an to&agrave;n dữ liệu; phối hợp với nh&acirc;n sự quản trị mạng, m&aacute;y chủ.</span></span></li>
    </ul> <ul>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Nam. Độ tuổi từ 24-35 tuổi, sức khỏe tốt.</span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Tốt nghiệp đại học ch&iacute;nh quy chuy&ecirc;n ng&agrave;nh C&ocirc;ng nghệ th&ocirc;ng tin, Hệ thống th&ocirc;ng tin, Khoa học m&aacute;y t&iacute;nh (khối c&aacute;c trường kỹ thuật: Đại học B&aacute;ch Khoa, Đại học Quốc gia H&agrave; Nội, Đại học FPT &hellip;)</span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Tối thiểu 02 năm kinh nghiệm quản trị hệ thống, triển khai/hỗ trợ ph&aacute;t triển phần mềm doanh nghiệp.</span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Th&agrave;nh thạo SQL; c&oacute; kinh nghiệm với một số hệ quản trị cơ sở dữ liệu (SQL Server, MySQL, PostgreSQL, Oracle...).</span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Đọc hiểu, chỉnh sửa được m&atilde; nguồn bằng ng&ocirc;n ngữ phổ biến (C#/.NET, Java, PHP, Python...).</span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Ưu ti&ecirc;n hiểu nghiệp vụ kế to&aacute;n cơ bản, h&oacute;a đơn điện tử, chữ k&yacute; số v&agrave; quy tr&igrave;nh doanh nghiệp.</span></li>
    <li style="text-align: justify;"><span style="font-family: Roboto, Helvetica, Verdana, Arial, sans-serif;">Ưu ti&ecirc;n c&oacute; kinh nghiệm phần mềm kế to&aacute;n, ERP&hellip;</span></li>
    </ul>"""
    taxonomy = load_taxonomy("dbt_project/seeds/skills_taxonomy.csv")
    skills = skill_extractor(raw_skills, raw_description, taxonomy)

    assert ".NET" in skills
    assert "C#" in skills
    assert "PostgreSQL" in skills
    assert "Java" not in skill_extractor([], "JavaScript", taxonomy)


def test_location_normalizer():
    raw_locations = "Remote"
    city_normalized, market_segment = location_normalizer(
        raw_locations=raw_locations, raw_work_mode="remote", source_name="saramin"
    )
    city_normalized_remotive, market_segment_remotive = location_normalizer(
        raw_locations=raw_locations, raw_work_mode="remote", source_name="remotive"
    )
    normal_raw_locations = "Thành phố Hà Nội, Remote"
    normal_city_normalized, normal_market_segment = location_normalizer(
        raw_locations=normal_raw_locations,
        raw_work_mode="Onsite",
        source_name="saramin",
    )

    assert city_normalized == "Other"
    assert market_segment == "VN_Remote"
    assert city_normalized_remotive == "Remote_Global"
    assert market_segment_remotive == "Global_Remote_APAC"
    assert normal_city_normalized == "Hanoi"
    assert normal_market_segment == "VN_Onsite_Hybrid"

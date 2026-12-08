# Data Contract — Vietnam TechMarket & Ghost-Job Radar

- **Version:** `1.0.0`
- **Owner:** Data Engineering Team
- **Status:** Draft (Week 1 — All 5 Sources: VietnamWorks, Saramin, Remotive, Greenhouse ATS, SmartRecruiters ATS)

---

## 1. SLA & Ingestion Policy

| Dimension            | Commitment                                                                               |
| :------------------- | :--------------------------------------------------------------------------------------- |
| **Schedule**         | Daily batch                                                                              |
| **Freshness**        | Bronze data must not be older than **26 hours**                                          |
| **Volume Anomaly**   | Daily record count per source must not be `0` or drop `> 60%` vs. 7-day rolling average  |
| **Idempotency**      | Overwrite by Hive-style partition: `bronze/source=<source>/dt=<YYYY-MM-DD>/jobs.parquet` |
| **Polite Ingestion** | Rate limit 1–2s/request, explicit `User-Agent`, no CAPTCHA bypass, zero PII retention    |

---

## 2. Bronze Layer — Raw Source Schemas

Every Bronze record is enriched with two ingestion metadata columns:

- `source_name` (`string`, NOT NULL): `vietnamworks` | `saramin` | `remotive` | `greenhouse_ats` | `smartrecruiters_ats`
- `ingested_at_utc` (`timestamp`, NOT NULL): Ingestion timestamp in UTC

### Source API Endpoints Summary

| Source | Role | Method | API / URL Endpoint | Config / Pagination |
| :--- | :--- | :---: | :--- | :--- |
| `vietnamworks` | Primary (VN Broad) | `POST` | `https://ms.vietnamworks.com/job-search/v1.0/search` | JSON body: `filter` (`jobFunction.parentId=5`), `hitsPerPage`, `page` |
| `remotive` | Primary (Global Remote) | `GET` | `https://remotive.com/api/remote-jobs` | Query params: `category`, `limit` |
| `saramin` | Primary (VN IT) | `GET` | `https://api.saramin.vn/td/v2/jobs/search/v2` | Query params: `job_categories_ids`, `page`, `fields[job]`, `fields[company]`, `locale=vi_VN` |
| `greenhouse_ats` | Cross-Check (Direct ATS) | `GET` | `https://boards-api.greenhouse.io/v1/boards/{board_token}/jobs?content=true` | `board_token` list in `config/vn_companies.yml` |
| `smartrecruiters_ats` | Cross-Check (Direct ATS) | `GET` | `https://api.smartrecruiters.com/v1/companies/{company_id}/postings?country=vn` | `company_id` list in `config/vn_companies.yml`; query params: `limit`, `offset` |

### 2.1. Source: `vietnamworks`

- **Endpoint:** `POST https://ms.vietnamworks.com/job-search/v1.0/search`
- **Request Payload:** JSON body filtering `jobFunction.parentId = 5` (IT/Telecommunications), paginated via `page` (0-indexed) and `hitsPerPage`
- **Sample Reference:** `docs/samples/vietnamworks_samples.json`

| Raw Field                           | Data Type       | Nullable | Notes / Observed Edge Cases                                                            |
| :---------------------------------- | :-------------- | :------: | :------------------------------------------------------------------------------------- |
| `jobId`                             | `int`           |    No    | Unique job identifier on VietnamWorks                                                  |
| `jobTitle`                          | `string`        |    No    | Job title                                                                              |
| `jobUrl`                            | `string`        |    No    | Canonical job posting URL                                                              |
| `companyId`                         | `int`           |   Yes    | Company identifier                                                                     |
| `companyName`                       | `string`        |    No    | Company name (requires `.strip()`)                                                     |
| `isSalaryVisible`                   | `bool`          |    No    | `false` when salary is hidden (`"Thương lượng"`)                                       |
| `salaryMin` / `salaryMax`           | `int`           |   Yes    | **Edge case:** Returns `0` when salary is hidden → must be coerced to `NULL` in Silver |
| `salaryCurrency`                    | `string`        |   Yes    | e.g., `"USD"`, `"VND"`                                                                 |
| `prettySalary`                      | `string`        |   Yes    | e.g., `"Thương lượng"`, `"1500 - 2500 USD"`                                            |
| `workingLocations`                  | `array<object>` |   Yes    | Nested objects containing `cityName`, `cityNameVI`, `address`, `geoLoc`                |
| `skills`                            | `array<object>` |   Yes    | Nested objects containing `skillName`, `skillWeight`                                   |
| `jobLevel`                          | `string`        |   Yes    | e.g., `"Manager"`, `"Experienced (non-manager)"`                                       |
| `yearsOfExperience`                 | `int`           |   Yes    | Minimum required years of experience                                                   |
| `jobDescription` / `jobRequirement` | `string`        |   Yes    | **HTML** strings (truncated with `...` on the search endpoint)                         |
| `createdOn`                         | `timestamp`     |    No    | ISO-8601 with `+07:00` timezone offset                                                 |
| `approvedOn` / `expiredOn`          | `timestamp`     |   Yes    | ISO-8601 with `+07:00` timezone offset                                                 |
| `isReposted`                        | `bool`          |   Yes    | Direct repost signal for Ghost Job scoring                                             |
| `isRefreshJob`                      | `bool`          |   Yes    | Indicates paid top-refresh usage                                                       |
| `refreshInfo`                       | `array<object>` |   Yes    | History of `refreshOn` timestamps → aggregated into `refresh_count`                    |

### 2.2. Source: `remotive`

- **Endpoint:** `GET https://remotive.com/api/remote-jobs` (filtered to Tech/Data categories)
- **Sample Reference:** `docs/samples/remotive_samples.json`

| Raw Field                     | Data Type       | Nullable | Notes / Observed Edge Cases                                                                          |
| :---------------------------- | :-------------- | :------: | :--------------------------------------------------------------------------------------------------- |
| `id`                          | `int`           |    No    | Unique job identifier on Remotive                                                                    |
| `title`                       | `string`        |    No    | Job title                                                                                            |
| `url`                         | `string`        |    No    | Canonical job posting URL                                                                            |
| `company_name`                | `string`        |    No    | **Edge case:** May contain trailing whitespace (e.g., `"Coalition Technologies "`) → must `.strip()` |
| `category`                    | `string`        |   Yes    | Job category (filter to Software/Data/DevOps)                                                        |
| `tags`                        | `array<string>` |   Yes    | List of skill/topic tags                                                                             |
| `job_type`                    | `string`        |   Yes    | e.g., `"full_time"`, `"freelance"`, `"contract"`                                                     |
| `publication_date`            | `timestamp`     |    No    | Naive ISO-8601 string (**no timezone offset**; assumed UTC)                                          |
| `candidate_required_location` | `string`        |   Yes    | e.g., `"Worldwide"`, `"APAC"`, `"Vietnam"`                                                           |
| `salary`                      | `string`        |   Yes    | Free-text with mixed units & periods: `"$50-$75 /hour"`, `"$20k -$35k"`, `""`                        |
| `description`                 | `string`        |   Yes    | **HTML** string (includes tracking pixel `<img>`; strip HTML before skill extraction)                |

### 2.3. Source: `saramin` (formerly TopDev)

- **Endpoint:** `GET https://api.saramin.vn/td/v2/jobs/search/v2` (query params: `job_categories_ids`, `page`, `fields[job]`, `fields[company]`, `locale=vi_VN`)
- **Sample Reference:** `docs/samples/saramin_samples.json`

| Raw Field                                                     | Data Type       | Nullable | Notes / Observed Edge Cases                                                                                                                                                                                                    |
| :------------------------------------------------------------ | :-------------- | :------: | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id`                                                          | `int`           |    No    | Unique job identifier on Saramin/TopDev                                                                                                                                                                                        |
| `title`                                                       | `string`        |    No    | Job title                                                                                                                                                                                                                      |
| `detail_url`                                                  | `string`        |    No    | Canonical job posting URL (`https://saramin.vn/viec-lam/...`). **Edge case:** `job_url` is empty `""`; always use `detail_url`                                                                                                 |
| `company.id`                                                  | `int`           |   Yes    | Company identifier                                                                                                                                                                                                             |
| `company.display_name`                                        | `string`        |    No    | Company display name (requires `.strip()`)                                                                                                                                                                                     |
| `company.company_size`                                        | `string`        |   Yes    | May be empty `""` or range e.g., `"100-499"`                                                                                                                                                                                   |
| `is_salary_visible`                                           | `bool`          |    No    | Often `false` for unauthenticated requests even when salary exists (UI masks it as `"6******"`) — **do not rely solely on this flag**                                                                                          |
| `salary`                                                      | `object`        |   Yes    | **Critical edge cases:** (1) Use `is_negotiable == "0"` + integer `min_filter`/`max_filter` (e.g., `6000000`/`7000000`), NOT masked `min`/`max` (`"6******"` / `"*"`). (2) Coerce to `NULL` when `is_negotiable == "1"` or both `min_filter`/`max_filter == 0`. (3) `min_estimate`/`max_estimate` have mixed types (`"0"` vs `0`) |
| `addresses.address_region_array`                              | `array<string>` |   Yes    | Job working provinces (e.g., `["Thành phố Hồ Chí Minh"]`, `["Tỉnh Khánh Hòa"]`). **Pitfall:** Use top-level `addresses`, NOT `company.addresses` (which lists all branches and can contain duplicate provinces)                  |
| `skills_arr`                                                  | `array<string>` |   Yes    | Native job skill tags (e.g., `["IT Support", "Network", "Quản lý hệ thống"]`). Note: distinct from `company.skills_arr`                                                                                                        |
| `job_levels_arr`                                              | `array<string>` |   Yes    | Seniority levels (e.g., `["Chuyên viên"]`, `["Nhân viên"]`)                                                                                                                                                                    |
| `job_types_str`                                               | `string`        |   Yes    | Work mode (e.g., `"Trực tiếp"`, `"Remote"`, `"Hybrid"`)                                                                                                                                                                        |
| `contract_types_str`                                          | `string`        |   Yes    | Employment type (e.g., `"Fulltime"`)                                                                                                                                                                                           |
| `experiences_str`                                             | `string`        |   Yes    | Experience range text (e.g., `"1 năm"`, `"Không yêu cầu"`)                                                                                                                                                                     |
| `responsibilities_original` / `requirements_original` / `benefits_v2` | `string` / `array` | Yes | **HTML** with Vietnamese HTML entities (`&iacute;`, `&agrave;`, `&nbsp;`) → run `html.unescape()` + strip tags before skill extraction                                                                                   |
| `status_display`                                              | `string`        |   Yes    | e.g., `"Open"`                                                                                                                                                                                                                 |
| `published.datetime`                                          | `string`        |    No    | **Edge case:** Non-ISO format `"HH:MM:SS DD-MM-YYYY"` (e.g., `"00:00:00 25-11-2026"`, VN `+07:00`) → parse and convert to UTC                                                                                                  |
| `expires.datetime`                                            | `string`        |   Yes    | Non-ISO format `"HH:MM:SS DD-MM-YYYY"` (VN `+07:00`)                                                                                                                                                                           |
| `refreshed.datetime`                                          | `string`        |   Yes    | Non-ISO format `"HH:MM:SS DD-MM-YYYY"` (VN `+07:00`); if `refreshed > published`, signals a job refresh/bump                                                                                                                   |

### 2.4. Source: `greenhouse_ats` (Direct ATS — Source of Truth)

- **Endpoint:** `GET https://boards-api.greenhouse.io/v1/boards/{board_token}/jobs?content=true`
- **Config Reference:** `config/vn_companies.yml` (`greenhouse` list: `axon`, `navervietnam`, `go1vn`, `agoda`)
- **Sample Reference:** `docs/samples/greenhouse_ats_samples.json`

| Raw Field              | Data Type       | Nullable | Notes / Observed Edge Cases                                                                                                              |
| :--------------------- | :-------------- | :------: | :--------------------------------------------------------------------------------------------------------------------------------------- |
| `id`                   | `int`           |    No    | Unique job posting identifier on Greenhouse                                                                                              |
| `internal_job_id`      | `int`           |   Yes    | Internal ATS requisition/job ID                                                                                                          |
| `requisition_id`       | `string`        |   Yes    | Company requisition code (e.g., `"6431"`)                                                                                                |
| `title`                | `string`        |    No    | Job title                                                                                                                                |
| `company_name`         | `string`        |    No    | Company name (e.g., `"Agoda"`)                                                                                                           |
| `absolute_url`         | `string`        |    No    | Canonical public career page URL (`https://job-boards.greenhouse.io/{token}/jobs/{id}`)                                                  |
| `location.name`        | `string`        |   Yes    | Free-text location with inconsistent formats (e.g., `"Ho Chi Minh City, Vietnam"`, `"Ho Chi Minh City, Ho Chi Minh, Vietnam"`). Filter by VN keywords for global boards |
| `first_published`      | `timestamp`     |    No    | ISO-8601 with **US Eastern timezone offset** (`-04:00` / `-05:00`) → must convert to UTC                                                 |
| `updated_at`           | `timestamp`     |   Yes    | ISO-8601 with `-04:00` / `-05:00` offset → convert to UTC                                                                                |
| `application_deadline` | `timestamp`     |   Yes    | Frequently `null`                                                                                                                        |
| `content`              | `string`        |   Yes    | HTML-encoded JD string — **only returned when `?content=true` is passed** (absent in sample fetched without this param)                  |
| `metadata`             | `array<object>` |   Yes    | Company-specific custom fields (`{id, name, value, value_type}`); schema varies per board                                                |
| `language`             | `string`        |   Yes    | e.g., `"en"`                                                                                                                             |

> **Salary note:** Greenhouse public job boards do not expose structured salary fields (`is_salary_disclosed = false`, salary columns `NULL` in Silver).

### 2.5. Source: `smartrecruiters_ats` (Direct ATS — Source of Truth)

- **Endpoint:** `GET https://api.smartrecruiters.com/v1/companies/{company_id}/postings?country=vn&limit=100&offset=0`
- **Config Reference:** `config/vn_companies.yml` (`smartrecruiters` list: `BoschGroup`, `KMSTechnology`, `SmartDev`, `SmartOSC`, `LecleVietnam`, `AristaNetworks`, `NFQ`)
- **Sample Reference:** `docs/samples/smartrecruiters_ats_samples.json`

| Raw Field               | Data Type | Nullable | Notes / Observed Edge Cases                                                                                                                     |
| :---------------------- | :-------- | :------: | :---------------------------------------------------------------------------------------------------------------------------------------------- |
| `id`                    | `string`  |    No    | Unique posting ID (**string**, e.g., `"743999681869777"`, not int)                                                                              |
| `uuid`                  | `string`  |   Yes    | Posting UUID                                                                                                                                    |
| `name`                  | `string`  |    No    | Job title (**Edge case:** field is named `name`, not `title`)                                                                                   |
| `company.identifier`    | `string`  |    No    | Company ID matching `config/vn_companies.yml` (e.g., `"SmartOSC"`)                                                                              |
| `company.name`          | `string`  |    No    | Company display name                                                                                                                            |
| `ref`                   | `string`  |    No    | Detail API URL (`https://api.smartrecruiters.com/v1/companies/{company_id}/postings/{id}`); public web URL is `https://jobs.smartrecruiters.com/{company_id}/{id}` |
| `releasedDate`          | `timestamp` |  No    | ISO-8601 UTC (`"2019-01-10T04:27:36.000Z"`). **Observed:** Some ATS postings stay open for years (2017–2019) — key signal for Evergreen/Zombie analysis |
| `location`              | `object`  |   Yes    | Contains `city`, `region`, `country` (`"vn"`), `remote` (`bool`), `hybrid` (`bool`), `fullLocation`, optional `latitude`/`longitude` (as **strings**). **Pitfall:** `location.city` may contain a **district** (e.g., `"Từ Liêm"`, `"Nam Từ Liêm"`) — prioritize `location.region` for city normalization |
| `function.label`        | `string`  |   Yes    | e.g., `"Information Technology"`                                                                                                                |
| `industry.label`        | `string`  |   Yes    | e.g., `"Information Technology And Services"`                                                                                                   |
| `typeOfEmployment.label`| `string`  |   Yes    | e.g., `"Full-time"`                                                                                                                             |
| `experienceLevel.label` | `string`  |   Yes    | e.g., `"Mid-Senior Level"`                                                                                                                      |
| `visibility`            | `string`  |   Yes    | e.g., `"PUBLIC"`                                                                                                                                |
| `language.code`         | `string`  |   Yes    | e.g., `"en"`                                                                                                                                    |

> **Salary & JD note:** List endpoint does not return salary (`is_salary_disclosed = false`, `NULL` in Silver) or full JD text; fetch detail via `ref` only if JD skill extraction is required.

---

## 3. Silver Layer — Canonical Unified Schema (`int_jobs_standardized`)

| Silver Column             | Data Type       | Nullable | Standardization Rules                                                        |
| :------------------------ | :-------------- | :------: | :--------------------------------------------------------------------------- |
| `source_name`             | `string`        |    No    | `vietnamworks`, `saramin`, `remotive`, `greenhouse_ats`, `smartrecruiters_ats` |
| `source_job_id`           | `string`        |    No    | Cast `jobId` / `id` to `string`                                              |
| `job_fingerprint`         | `string`        |    No    | `sha256(company_normalized + title_normalized + city_normalized)`            |
| `title_normalized`        | `string`        |    No    | Trimmed, lowercased, stripped of noise characters                            |
| `company_name_normalized` | `string`        |    No    | Trimmed, stripped of legal suffixes (`CÔNG TY CỔ PHẦN`, `JSC`, `Ltd`, etc.)  |
| `city_normalized`         | `string`        |    No    | `Ho Chi Minh`, `Hanoi`, `Da Nang`, `Remote_Global`, `Other`                  |
| `market_segment`          | `string`        |    No    | `VN_Onsite_Hybrid` \| `VN_Remote` \| `Global_Remote_APAC`                    |
| `is_salary_disclosed`     | `bool`          |    No    | `false` if hidden / `"Thương lượng"` / `"Negotiable"` / empty                |
| `salary_min_vnd_monthly`  | `bigint`        |   Yes    | Normalized to monthly VND; `NULL` when `is_salary_disclosed = false`         |
| `salary_max_vnd_monthly`  | `bigint`        |   Yes    | Normalized to monthly VND; must satisfy `>= salary_min_vnd_monthly`          |
| `salary_min_usd_monthly`  | `float`         |   Yes    | Converted via `fx_rates.csv`                                                 |
| `salary_max_usd_monthly`  | `float`         |   Yes    | Converted via `fx_rates.csv`                                                 |
| `skills_extracted`        | `array<string>` |   Yes    | Merged from native `skills`/`tags` + JD extraction via `skills_taxonomy.csv` |
| `posted_at_utc`           | `timestamp`     |    No    | Normalized to UTC                                                            |
| `expired_at_utc`          | `timestamp`     |   Yes    | Normalized to UTC (nullable for Remotive)                                    |
| `is_reposted`             | `bool`          |   Yes    | Native `isReposted` (VietnamWorks) or inferred via SCD Type 2                |
| `refresh_count`           | `int`           |   Yes    | `len(refreshInfo)` (defaults to `0` when unavailable)                        |
| `is_active_on_direct_ats` | `bool`          |    No    | Cross-checked against `greenhouse_ats` & `smartrecruiters_ats` via `job_fingerprint` |

---

## 4. Data Quality Rules & Quarantine Policy

- **Hard Rules (violations are routed to `quarantine_jobs` with `failure_reason`):**
  1. Missing required fields: `source_job_id`, `title`, or `company_name`.
  2. `salary_min_vnd_monthly > salary_max_vnd_monthly`.
  3. Normalized monthly salary falls outside sanity bounds (`< 2,000,000 VND` or `> 500,000,000 VND`).
- **Soft Rules (trigger Telegram/Discord operational alert):**
  1. Quarantine rate exceeds `5%` of total batch volume.
  2. Daily job count drops `> 60%` compared to the 7-day rolling average.

---

## 5. PII Policy & Schema Evolution

- **PII Exclusion (Mandatory):** Personal contact/account fields from VietnamWorks (`contactName`, `emailAddress`, `userId`, `createdBy`) must be dropped before or at Silver and never exposed in Gold marts.
- **Schema Evolution:**
  - **Additive changes** (new optional fields from source APIs): Allowed in Bronze without breaking the pipeline.
  - **Breaking changes** (renamed/removed required fields where `Nullable = No`): Caught by Pydantic validation at Ingestion and flagged as **Schema Drift** before Gold models run.

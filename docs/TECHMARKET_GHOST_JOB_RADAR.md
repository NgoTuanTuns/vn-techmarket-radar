# Vietnam TechMarket & Ghost-Job Radar
> **Hệ thống Data Lakehouse & Near Real-Time Alerting phân tích thị trường tuyển dụng IT Việt Nam, so sánh mặt bằng lương (VN vs Remote) và phát hiện "Tin tuyển dụng ma" (Ghost & Zombie Jobs)**

---

## 1. Câu chuyện dự án & Vấn đề cần giải quyết

### 1.1. Bối cảnh & Nỗi đau thực tế tại thị trường IT Việt Nam
Người tìm việc công nghệ tại Việt Nam (Data Engineer, Backend, AI/ML, DevOps...) và các đội ngũ nhân sự (TA/HR) đang gặp 3 vấn đề lớn:

1. **Ghost Jobs & Zombie Jobs xảy ra khác nhau giữa các phân khúc công ty:**
   - **Nhóm SME / Outsourcing / Headhunt trên sàn đại chúng:** Thường gặp **Ghost Job** — đăng đi đăng lại (repost) cùng một JD để đẩy top, ẩn lương (*"Thỏa thuận"*), treo tin dài ngày để gom CV dự phòng.
   - **Nhóm công ty Product / Enterprise lớn:** Ít tin rác nhưng hay có **Evergreen / Talent Pool** (tuyển quanh năm) và **Zombie Listing** (công ty đã đóng vị trí trên trang Career gốc nhưng tin đó vẫn treo cả tháng trên sàn tuyển dụng bên thứ 3 do chưa đồng bộ).
2. **Dữ liệu tuyển dụng Việt Nam cực kỳ nhiễu và phân mảnh:**
   - Cùng một vị trí được đăng trùng lặp trên nhiều sàn tuyển dụng và trang Career của công ty.
   - Mức lương ghi đủ kiểu: `"20 - 35 triệu"`, `"Up to $2,500"`, `"Thỏa thuận"`, lương tháng vs lương năm.
   - Địa điểm không đồng nhất (`TP.HCM`, `Hồ Chí Minh`, `Ho Chi Minh City`, `Quận 1, HCM`), kỹ năng nằm rải rác trong JD song ngữ Anh–Việt.
3. **Thiếu bức tranh tổng quan & cảnh báo kịp thời:** Khó biết kỹ năng nào đang tăng trưởng thực sự tại TP.HCM / Hà Nội / Đà Nẵng, chênh lệch lương giữa **làm tại VN** và **làm Remote cho công ty quốc tế (APAC/Worldwide)**, cũng như dễ bỏ lỡ job tốt mới đăng.

### 1.2. Mục tiêu dự án
Xây dựng hệ thống **Data Engineering End-to-End** theo **chuẩn phát triển phần mềm (SDLC)**, kết hợp **Batch Lakehouse** và **Near Real-Time Alerting** nhằm:
- Thu thập, chuẩn hóa và hợp nhất dữ liệu tuyển dụng IT Việt Nam có độ phủ cao từ **2–3 sàn tuyển dụng + API Remote**, kết hợp đối chiếu với **ATS trực tiếp** của các công ty Tech lớn.
- Theo dõi **vòng đời biến động** của từng tin tuyển dụng theo ngày (mở mới, đổi lương, đóng tin, đăng lại) bằng **SCD Type 2**.
- Phân loại minh bạch 4 nhóm trạng thái: **Active Hiring**, **Evergreen / Talent Pool**, **Suspected Ghost Job** và **Confirmed Zombie Job**.
- Cung cấp **Dashboard phân tích thị trường IT Việt Nam** và **Telegram/Discord Bot** cảnh báo tức thì khi có job mới phù hợp.

### 1.3. Các câu hỏi nghiệp vụ hệ thống trả lời được
- Top 15 kỹ năng Data/Tech được tuyển nhiều nhất tại **TP.HCM, Hà Nội, Đà Nẵng** trong 30 ngày qua là gì?
- Mức lương trung vị (VND/tháng & USD/tháng) theo cấp bậc (**Fresher / Junior / Mid / Senior**) tại Việt Nam chênh lệch bao nhiêu so với **Global Remote (APAC/Worldwide)**?
- Tỷ lệ **Suspected Ghost Job** ở nhóm sàn đại chúng (SME/Outsourcing) khác gì so với nhóm công ty Product/Enterprise dùng ATS trực tiếp?
- Những tin tuyển dụng nào đã đóng trên trang Career gốc nhưng vẫn còn treo trên sàn tuyển dụng (**Confirmed Zombie Job**)?

---

## 2. Kiến trúc hệ thống (System Architecture)

### 2.1. Sơ đồ kiến trúc tổng thể

```mermaid
flowchart LR
    subgraph Sources["1. Data Sources (High-Coverage VN + Cross-Check)"]
        S1["VN Job Boards (Nguồn chính - Phủ rộng)<br/>VietnamWorks + TopDev / Glints (Public JSON)"]
        S2["Global Remote APIs (APAC/VN)<br/>Remotive + Himalayas Public API"]
        S3["VN Tech ATS (Nguồn đối chiếu - Source of Truth)<br/>Greenhouse / Lever / SmartRecruiters (~10-20 cty)"]
    end

    subgraph Orchestration["Orchestration (Airflow / Dagster)"]
        ORCH["Scheduled DAGs<br/>(Daily Batch + Backfill)"]
    end

    subgraph Ingestion["2. Ingestion Layer (Python)"]
        ING["Modular Extractors<br/>(Polite Rate Limit, Retry, Pydantic Check)"]
    end

    subgraph Streaming["3. Near Real-Time Path"]
        MQ["Redpanda (Kafka API)<br/>Topic: vn_new_job_events"]
        CONS["Python Consumer<br/>(Match Role, City, Skills)"]
        BOT["Telegram / Discord Bot<br/>(Instant Job & Pipeline Alerts)"]
    end

    subgraph Lakehouse["4. Lakehouse & Warehouse (Medallion)"]
        B["Bronze Layer (MinIO / S3)<br/>Raw Immutable Parquet (source/dt)"]
        Q["Quarantine Table<br/>(Invalid Schema / Salary Outlier)"]
        S["Silver Layer (dbt + DuckDB/Postgres)<br/>VN City, VND/USD Salary, Skills, Dedup"]
        G["Gold Layer (Star Schema + SCD2)<br/>Job Lifecycle, 4-Label Ghost/Zombie Mart, Salary Mart"]
    end

    subgraph Quality["5. Data Quality & CI/CD"]
        DQ["dbt Tests + Soda Core<br/>(Freshness, Volume, Schema Drift)"]
        GH["GitHub Actions<br/>(Ruff, Pytest, SQLFluff, dbt CI)"]
    end

    subgraph Serving["6. Serving Layer"]
        BI["Metabase / Apache Superset<br/>(VN TechMarket & Ghost-Job Dashboard)"]
    end

    Sources --> ING
    ORCH --> ING
    ING --> B
    ING --> MQ
    MQ --> CONS --> BOT
    B --> S
    B -.->|"Bad Records"| Q
    S --> G
    S -.-> DQ
    G -.-> DQ
    DQ -.->|"Alert on Failure"| BOT
    G --> BI
```

### 2.2. Tech Stack (100% Open-Source / Chi phí ~0đ)

| Thành phần | Công nghệ chính | Phương án thay thế | Vai trò |
| :--- | :--- | :--- | :--- |
| **Package & Dev Tools** | `uv` (hoặc `poetry`), `Makefile`, `pre-commit` | `pip` | Quản lý thư viện, lint tự động trước mỗi commit |
| **Containerization** | Docker & Docker Compose | - | Chạy toàn bộ hạ tầng nhất quán bằng 1 lệnh |
| **Ingestion** | Python (`httpx`, `pydantic`, `tenacity`, `pyyaml`) | `dlt` | Gọi API, polite rate limit, retry, validate schema |
| **Object Storage (Bronze)** | **MinIO** (S3-compatible) | Cloudflare R2 / GCS | Lưu trữ dữ liệu thô phân vùng theo nguồn & ngày |
| **Streaming / Event Bus** | **Redpanda** (Kafka-compatible) | Apache Kafka | Phát sự kiện job mới theo thời gian thực |
| **Compute & Warehouse** | **DuckDB** (hoặc **PostgreSQL**) | ClickHouse / BigQuery | Truy vấn OLAP nhanh, nhẹ trên máy cá nhân |
| **Transformation** | **dbt Core** | SQLMesh | Silver/Gold modeling, **SCD Type 2** (`dbt snapshot`), Lineage |
| **Orchestration** | **Apache Airflow** (hoặc **Dagster**) | Prefect | Lập lịch, dependency, retry, backfill |
| **Data Quality** | **dbt tests** + **Soda Core** | Great Expectations | Kiểm tra chất lượng dữ liệu, phát hiện schema drift & anomaly |
| **BI & Visualization** | **Metabase** | Apache Superset | Dashboard tương tác |
| **Alerting** | Telegram Bot API / Discord Webhook | Slack Webhook | Cảnh báo job mới phù hợp & cảnh báo lỗi pipeline |
| **CI/CD** | **GitHub Actions** | - | Tự động lint Python/SQL, chạy unit test & dbt CI |

### 2.3. Các quyết định đánh đổi kiến trúc (Architecture Trade-offs)
- **Tại sao chọn 2–3 sàn tuyển dụng làm nguồn chính và ATS làm nguồn đối chiếu (thay vì chỉ dùng ATS)?**
  - Nếu chỉ dùng ATS (Greenhouse/Lever) sẽ phải dò từng `board_token`, độ phủ thấp và chủ yếu chỉ thấy công ty lớn (nơi ít Ghost Job thực thụ).
  - Dùng **2–3 sàn tuyển dụng VN (VietnamWorks + TopDev/Glints) + Remotive/Himalayas** làm nguồn chính giúp thu được **hàng nghìn job IT mỗi ngày** trên toàn thị trường (cả SME/Outsourcing) chỉ qua vài endpoint. Kết hợp thêm một danh sách nhỏ (~10–20 công ty Tech lớn tại VN trên Greenhouse/SmartRecruiters) làm **Source of Truth** để đối chiếu phát hiện **Confirmed Zombie Job**.
- **Tại sao dùng DuckDB + MinIO thay vì Apache Spark?**
  Khối lượng vài chục nghìn tin tuyển dụng/tháng nằm gọn trong vài trăm MB – vài GB. DuckDB xử lý Parquet trực tiếp trên MinIO cực nhanh mà không tốn RAM cho cụm JVM của Spark; toàn bộ logic nằm ở SQL trong **dbt** nên dễ dàng chuyển sang BigQuery/Snowflake khi mở rộng.
- **Tại sao dùng Redpanda thay vì Kafka truyền thống?**
  Tương thích 100% Kafka API nhưng không cần ZooKeeper/JVM, chạy cực nhẹ trong Docker Compose trên laptop 16GB RAM.

---

## 3. Chiến lược thu thập dữ liệu (High-Coverage VN + Cross-Check)

### 3.1. Nhóm 1 — Nguồn chính (Phủ rộng toàn thị trường IT Việt Nam)
1. **VietnamWorks (Public Search JSON):**
   - Khảo sát endpoint tìm kiếm công khai cho ngành IT/Software/Data (trả về JSON đầy đủ `jobId`, `jobTitle`, `companyName`, `salaryMin`, `salaryMax`, `prettySalary`, `workingLocations`, `skills`, `createdOn`, `expiredOn`).
   - Độ phủ lớn nhất, bao gồm đầy đủ cả SME, Outsourcing lẫn Enterprise tại Việt Nam.
2. **Sàn IT Việt Nam thứ 2 (TopDev hoặc Glints VN — Public JSON/GraphQL):**
   - Bổ sung góc nhìn chuyên sâu cho nhóm kỹ sư IT/Data, tạo bài toán **khử trùng lặp đa sàn (Cross-Board Deduplication)** thực thụ.
   - *Nguyên tắc chọn lọc:* Chỉ lấy các sàn trả JSON công khai sạch; không phụ thuộc vào các trang chặn gắt bằng Cloudflare/CAPTCHA/Login Wall (như ITviec, TopCV, LinkedIn).
3. **Remotive / Himalayas Public API (Remote APAC / Worldwide):**
   - `GET https://remotive.com/api/remote-jobs`
   - `GET https://himalayas.app/jobs/api`
   - 100% Public REST API chính thức, không cần key; lọc khu vực `Worldwide / APAC / Vietnam` để so sánh mặt bằng lương **VN vs Global Remote**.

### 3.2. Nhóm 2 — Nguồn đối chiếu (Source of Truth — Direct ATS)
- Danh sách chọn lọc **10–20 công ty Tech lớn tại Việt Nam** dùng Public ATS JSON API (lưu trong `config/vn_companies.yml`, đọc bằng `PyYAML + Pydantic`):
  - **Greenhouse:** `GET https://boards-api.greenhouse.io/v1/boards/{token}/jobs?content=true` (VD: `go1vn`, `navervietnam`, `agoda`...).
  - **SmartRecruiters:** `GET https://api.smartrecruiters.com/v1/companies/{company_id}/postings?country=vn`.
  - **Lever:** `GET https://api.lever.co/v0/postings/{slug}?mode=json`.
- *(Tùy chọn mở rộng)* Script `discover_boards.py` (dùng `ddgs` hoặc Search API không vướng giới hạn `site:` + bước **Auto-Verify** gọi thẳng vào ATS API lọc `vn_job_count > 0`) để tự động làm mới danh sách và loại bỏ token rác/sandbox.

### 3.3. Quy tắc "Polite Ingestion" & Chuẩn kỹ thuật
- **Tuân thủ:** Kiểm tra `robots.txt`, chỉ lấy metadata công khai của tin tuyển dụng (tuyệt đối không thu thập PII cá nhân), giới hạn tốc độ `1–2 giây/request`, có `User-Agent` rõ ràng, không vượt CAPTCHA.
- **Hive-style Partitioning trên MinIO (Bronze):**
  ```text
  s3://vn-techmarket-lakehouse/bronze/
    ├── source=vietnamworks/dt=2026-12-07/jobs.parquet
    ├── source=glints_or_topdev/dt=2026-12-07/jobs.parquet
    ├── source=remotive/dt=2026-12-07/jobs.parquet
    └── source=greenhouse_ats/dt=2026-12-07/jobs.parquet
  ```
- **Idempotency & Resilience:** Ghi đè đúng partition `source=.../dt=...`; retry có Exponential Backoff (`tenacity`); validate đầu vào bằng `Pydantic`, bản ghi lỗi đẩy sang **Quarantine** kèm `failure_reason`.

---

## 4. Thiết kế Data Model (Medallion + Star Schema + SCD Type 2)

### 4.1. Lớp Silver — Chuẩn hóa đặc thù Việt Nam
1. **Chuẩn hóa địa điểm (`city_normalized`):**
   - `"TP.HCM"`, `"Hồ Chí Minh"`, `"Ho Chi Minh City"`, `"HCMC"`, `"Quận 1, HCM"` → `Ho Chi Minh`.
   - `"Hà Nội"`, `"Ha Noi"`, `"HN"` → `Hanoi`; `"Đà Nẵng"`, `"Da Nang"` → `Da Nang`.
   - Gắn `market_segment`: `VN_Onsite_Hybrid` | `VN_Remote` | `Global_Remote_APAC`.
2. **Chuẩn hóa lương đa định dạng (`vn_salary_normalizer.py`):**
   - `"20 - 35 triệu"`, `"20-35tr"` → `20,000,000 – 35,000,000 VND/tháng`.
   - `"$1,500 - $2,500"`, `"Up to 3000 USD"` → quy đổi về cả `VND/tháng` và `USD/tháng` theo `dim_fx_rates`.
   - Lương năm từ nguồn Remote quốc tế → chia 12 để so sánh cùng mặt bằng **tháng**.
   - `"Thỏa thuận"` / `"Negotiable"` → `is_salary_disclosed = false`, giá trị lương `NULL`.
3. **Trích xuất kỹ năng song ngữ & phân loại vai trò:**
   - Từ điển `skills_taxonomy.csv` (~120 kỹ năng IT/Data + alias) trích xuất trên JD tiếng Việt & tiếng Anh.
   - Chuẩn hóa `role_category` (`Data Engineer`, `Analytics Engineer`, `Data Analyst`, `Data Scientist`, `AI/ML`, `Backend`, `Frontend`, `DevOps/Cloud`, `QA/QC`) và `seniority_level` (`Intern`, `Fresher`, `Junior`, `Mid`, `Senior`, `Lead/Staff`, `Unknown`).
4. **Entity Resolution & Deduplication đa nguồn:**
   - Tạo `job_fingerprint = sha256(company_normalized + title_normalized + city_normalized)`.
   - Hợp nhất các tin trùng lặp giữa VietnamWorks, TopDev/Glints và ATS gốc; lưu mảng `sources_seen` và cờ `is_active_on_direct_ats`.

### 4.2. Lớp Gold — Star Schema & SCD Type 2

```mermaid
erDiagram
    DIM_JOB_SCD2 ||--o{ FCT_JOB_DAILY_SNAPSHOT : "job_sk"
    DIM_COMPANY ||--o{ FCT_JOB_DAILY_SNAPSHOT : "company_sk"
    DIM_LOCATION ||--o{ FCT_JOB_DAILY_SNAPSHOT : "location_sk"
    DIM_DATE ||--o{ FCT_JOB_DAILY_SNAPSHOT : "date_key"
    DIM_JOB_SCD2 ||--o{ BRIDGE_JOB_SKILL : "job_fingerprint"
    DIM_SKILL ||--o{ BRIDGE_JOB_SKILL : "skill_sk"

    DIM_JOB_SCD2 {
        string job_sk PK
        string job_fingerprint
        string title_normalized
        string role_category
        string seniority_level
        string work_mode
        string market_segment
        bigint salary_min_vnd_monthly
        bigint salary_max_vnd_monthly
        float salary_min_usd_monthly
        float salary_max_usd_monthly
        string status
        date valid_from
        date valid_to
        boolean is_current
    }

    DIM_COMPANY {
        string company_sk PK
        string company_name_normalized
        string company_segment
        boolean has_direct_ats
    }

    DIM_LOCATION {
        string location_sk PK
        string city_normalized
        string country
        string region
    }

    DIM_SKILL {
        string skill_sk PK
        string skill_name
        string skill_category
    }

    DIM_DATE {
        int date_key PK
        date full_date
        int week_of_year
        int month
        int year
    }

    FCT_JOB_DAILY_SNAPSHOT {
        string snapshot_id PK
        int date_key FK
        string job_sk FK
        string company_sk FK
        string location_sk FK
        int days_open_so_far
        int repost_count
        boolean is_salary_disclosed
        boolean active_on_job_board
        boolean active_on_direct_ats
    }

    BRIDGE_JOB_SKILL {
        string job_fingerprint FK
        string skill_sk FK
    }
```

#### SCD Type 2 bằng `dbt snapshot`
- Tin mới xuất hiện → mở dòng mới (`valid_from = today`, `valid_to = NULL`, `is_current = true`).
- Tin đổi lương / đổi địa điểm / đổi mô tả → đóng dòng cũ, mở dòng mới.
- Tin biến mất khỏi nguồn > 3 ngày (grace period tránh lỗi mạng tạm thời 1 ngày) → chuyển `status = 'closed'`.
- Tin xuất hiện lại cùng `job_fingerprint` sau khi đã đóng → tăng `repost_count += 1`.

### 4.3. Mô hình phân loại 4 nhãn (`mart_ghost_job_scores`)

**Bước 1 — Tính điểm nghi ngờ (`ghost_risk_score`: 0 → 100):**

| Tín hiệu (Signal) | Điều kiện | Điểm cộng |
| :--- | :--- | :---: |
| **Thời gian treo tin quá lâu** | Mở liên tục > 45 ngày (+25đ), > 60 ngày (+40đ) | Tối đa 40 |
| **Đăng đi đăng lại (Reposting)** | Đóng rồi mở lại cùng `job_fingerprint` ≥ 2 lần (+20đ), ≥ 3 lần (+30đ) | Tối đa 30 |
| **Ẩn lương** | Ghi "Thỏa thuận" / không công khai lương (`is_salary_disclosed = false`) | +10 |
| **Nội dung đóng băng** | Không cập nhật nội dung sau > 30 ngày hoặc lặp lại trên nhiều tin | +10 |
| **Đăng tràn lan không đóng** | Xuất hiện đồng thời ≥ 2 sàn và tồn tại > 45 ngày | +10 |

**Bước 2 — Gắn 4 nhãn nghiệp vụ minh bạch (`job_truth_label`):**

| Nhãn (Label) | Điều kiện | Ý nghĩa |
| :--- | :--- | :--- |
| **Confirmed Zombie Job** | Tin đã đóng trên **ATS gốc của công ty** > 7 ngày NHƯNG vẫn còn `active` trên sàn tuyển dụng bên thứ 3 | Bằng chứng xác thực 100% tin trên sàn đã hết hạn / bị bỏ quên |
| **Evergreen / Talent Pool** | Công ty lớn (`has_direct_ats = true`) mở liên tục > 60 ngày trên chính trang Career gốc, có từ khóa *Talent Pool / Multiple Openings* | Tuyển quanh năm để xây dựng nguồn ứng viên |
| **Suspected Ghost Job** | `ghost_risk_score >= 60` (treo > 45 ngày, repost nhiều lần, ẩn lương) trên sàn tuyển dụng đại chúng | Nguy cơ cao là tin ma / gom CV dự phòng |
| **Active Hiring** | Các trường hợp còn lại (`ghost_risk_score < 60`) | Đang tuyển dụng bình thường |

---

## 5. Luồng Near Real-Time & Alerting

1. **Producer:** Trong bước Ingestion, so sánh `job_fingerprint` mới kéo về với tập job đã tồn tại. Nếu là **job mới hoàn toàn**, đẩy sự kiện JSON vào topic `vn_new_job_events` của **Redpanda**.
2. **Job Alert Consumer:** Lọc theo hồ sơ cá nhân (VD: `city == 'Ho Chi Minh'`, `role_category == 'Data Engineer'`, có kỹ năng `dbt`/`Airflow`/`Spark`, `job_truth_label == 'Active Hiring'`) và bắn thông báo định dạng gọn đẹp qua **Telegram Bot**.
3. **Operational Alerting:** Khi Airflow DAG lỗi hoặc Soda Core phát hiện volume anomaly / schema drift → gửi cảnh báo kèm log ngay về Discord/Telegram.

---

## 6. Quy trình phát triển chuẩn phần mềm (SDLC), Data Quality & CI/CD

### 6.1. Quy trình SDLC áp dụng xuyên suốt dự án
- **Quản lý công việc:** Dùng **GitHub Projects (Kanban Board: `Backlog → In Progress → In Review → Done`)**, chia nhỏ thành các **GitHub Issues** (2–4 tiếng/issue).
- **Git Workflow:** Không commit thẳng lên `main`. Tạo nhánh riêng (`feat/...`, `fix/...`, `docs/...`), dùng **Conventional Commits** (`feat:`, `fix:`, `test:`, `chore:`, `docs:`), tự mở **Pull Request (PR)** review trước khi merge.
- **Engineering Hygiene:** `pyproject.toml` (`uv`), `.env.example` (tuyệt đối không hardcode API key trong code), `.gitignore`, `Makefile`, `pre-commit` (`ruff`, `sqlfluff`), structured logging (`logging`/`structlog`, không dùng `print()` trong production code).
- **Tài liệu kỹ thuật:** `docs/data_contract.md`, `docs/adr/` (Architecture Decision Records), `docs/runbook.md`, `docs/incidents_log.md`.

### 6.2. Data Quality Gates & CI/CD
- **dbt Schema Tests:** `unique`, `not_null`, `relationships`, `accepted_values`.
- **Soda Core / Singular Tests:**
  - *Salary Sanity:* `salary_min_vnd_monthly <= salary_max_vnd_monthly`, loại bỏ lỗi nhập nhầm đơn vị (< 2 triệu hoặc > 500 triệu VND/tháng → đẩy sang `quarantine_jobs`).
  - *Volume Anomaly & Freshness:* Số tin mới không bằng 0 hoặc tụt > 60% so với trung bình 7 ngày; dữ liệu Bronze không cũ hơn 26 giờ.
  - *Schema Drift:* Phát hiện khi API nguồn đổi tên hoặc kiểu cột.
- **GitHub Actions CI:** Mỗi PR tự động chạy `ruff`, `pytest`, `sqlfluff` và `dbt build --target ci` trên dữ liệu mẫu.

---

## 7. Cấu trúc thư mục dự án (`vn-techmarket-radar`)

```text
vn-techmarket-radar/
├── .github/
│   └── workflows/
│       └── ci.yml                      # Ruff, Pytest, SQLFluff, dbt CI
├── config/
│   └── vn_companies.yml                # Danh sách chọn lọc 10-20 cty VN dùng ATS đối chiếu
├── docker/
│   ├── docker-compose.yml              # Airflow, MinIO, Redpanda, Postgres, Metabase
│   └── Dockerfile.airflow
├── ingestion/
│   ├── discovery/
│   │   └── discover_boards.py          # (Optional) Script tự dò & verify ATS boards tại VN
│   ├── extractors/
│   │   ├── base.py                     # BaseExtractor (polite rate limit, retry, logging)
│   │   ├── vietnamworks.py             # Nguồn chính 1: VietnamWorks public search JSON
│   │   ├── vn_board_2.py               # Nguồn chính 2: TopDev hoặc Glints VN
│   │   ├── remotive.py                 # Nguồn chính 3: Remotive / Himalayas Remote API
│   │   └── greenhouse_ats.py           # Nguồn đối chiếu: Greenhouse / SmartRecruiters
│   ├── schemas/
│   │   └── job_schema.py               # Pydantic validation & Quarantine routing
│   ├── streaming/
│   │   ├── producer.py                 # Đẩy job mới vào Redpanda
│   │   └── telegram_consumer.py        # Lọc & gửi alert Telegram
│   └── utils/
│       ├── vn_location_normalizer.py   # Chuẩn hóa TP.HCM / Hà Nội / Đà Nẵng
│       ├── vn_salary_normalizer.py     # Chuẩn hóa "20-35tr", "$2000", "Thỏa thuận"
│       └── skill_extractor.py          # Trích xuất kỹ năng song ngữ Anh-Việt
├── dbt_project/
│   ├── dbt_project.yml
│   ├── seeds/
│   │   ├── skills_taxonomy.csv         # Từ điển ~120 kỹ năng Tech/Data
│   │   └── fx_rates.csv                # Tỷ giá USD/VND
│   ├── snapshots/
│   │   └── snap_jobs_scd2.sql          # SCD Type 2 theo dõi vòng đời tin tuyển dụng
│   ├── models/
│   │   ├── staging/                    # stg_vietnamworks, stg_vn_board_2, stg_remotive, stg_ats
│   │   ├── intermediate/               # int_jobs_standardized, int_jobs_deduped, int_job_skills
│   │   └── marts/
│   │       ├── core/                   # dim_job_scd2, dim_company, dim_location, fct_job_daily
│   │       └── analytics/              # mart_ghost_job_scores, mart_vn_salary_benchmark, mart_tech_trends
│   └── tests/
├── orchestration/
│   └── dags/
│       ├── daily_vn_techmarket_dag.py  # Main pipeline
│       └── backfill_dag.py
├── quality/
│   └── soda/
│       └── checks.yml
├── tests/                              # Pytest unit tests
├── docs/
│   ├── adr/                            # Architecture Decision Records
│   ├── samples/                        # JSON mẫu nhỏ từ các sàn để đối chiếu schema
│   ├── data_contract.md                # Hợp đồng dữ liệu Bronze/Silver/Gold
│   ├── runbook.md                      # Hướng dẫn vận hành & xử lý sự cố
│   └── incidents_log.md                # Nhật ký sự cố thực tế đã gặp & cách sửa
├── .env.example
├── .pre-commit-config.yaml
├── pyproject.toml
├── Makefile
└── README.md
```

---

## 8. Lộ trình thực hiện chuẩn SDLC (8 Tuần)

### Tuần 1: Thiết kế, Repo Hygiene & Vertical Slice đầu tiên
- [ ] Khởi tạo GitHub Repo (`vn-techmarket-radar`), bật **GitHub Projects**, cấu hình `pyproject.toml`, `Makefile`, `.env.example`, `.gitignore`, `.pre-commit-config.yaml`.
- [ ] Khảo sát JSON mẫu của **VietnamWorks** + **Remotive**, lưu vào `docs/samples/` và viết `docs/data_contract.md` + `docs/adr/001-tech-stack.md`.
- [ ] Dựng `docker-compose.yml` tối giản (MinIO + Postgres/DuckDB) và chạy thông **Vertical Slice** đầu tiên: `vietnamworks.py` → MinIO (Bronze) → 1 bảng `dbt` + 1 `dbt test`.
- [ ] **Definition of Done:** PR đầu tiên pass `pre-commit` và merge vào `main`; lát cắt dọc chạy mượt không lỗi.

### Tuần 2: Mở rộng Ingestion đa nguồn & Resilience
- [ ] Hoàn thiện `vn_board_2.py` (TopDev/Glints), `remotive.py` và `greenhouse_ats.py` (10–15 công ty VN đã verify trong `config/vn_companies.yml`).
- [ ] Thêm Pydantic validation, Quarantine routing, polite rate limit + retry backoff và unit test (`pytest`).
- [ ] **Definition of Done:** 3–4 nguồn đổ Parquet đều vào MinIO theo phân vùng `source/dt`, chạy lại xác nhận idempotent.

### Tuần 3: Lớp Silver — Chuẩn hóa dữ liệu VN & Deduplication
- [ ] Hoàn thiện `vn_location_normalizer.py`, `vn_salary_normalizer.py` (kèm bộ unit test cho `"20-35tr"`, `"Up to $2,500"`, `"Thỏa thuận"`).
- [ ] Xây dựng `skills_taxonomy.csv` và logic `job_fingerprint` khử trùng lặp giữa các sàn VN và ATS gốc trong dbt.
- [ ] **Definition of Done:** Dữ liệu Silver sạch, quy chuẩn lương VND/USD theo tháng, có cột đối chiếu `active_on_direct_ats`.

### Tuần 4: Lớp Gold — Star Schema, SCD Type 2 & 4-Label Ghost/Zombie Mart
- [ ] Triển khai `dbt snapshot` (`snap_jobs_scd2.sql`) và các bảng Fact/Dim + `mart_ghost_job_scores`, `mart_vn_salary_benchmark`, `mart_tech_trends`.
- [ ] Viết script **Historical Simulator** (tách biệt rõ) sinh lịch sử 60 ngày có đủ 4 kịch bản (*Active, Evergreen, Suspected Ghost, Confirmed Zombie*) để kiểm chứng logic SCD Type 2 song song với dữ liệu thật thu hằng ngày.
- [ ] **Definition of Done:** `dbt build` pass 100%, Data Lineage rõ ràng trên `dbt docs serve`.

### Tuần 5: Orchestration (Airflow) & Data Quality (Soda Core)
- [ ] Đưa toàn bộ pipeline vào **Apache Airflow** (hoặc Dagster) chạy hằng ngày, kiểm chứng chạy **Backfill**.
- [ ] Tích hợp **Soda Core** + dbt tests làm Quality Gate trước khi chạy Gold Mart.
- [ ] **Definition of Done:** Pipeline tự chạy theo lịch; dữ liệu lương bất thường/âm bị Quality Gate chặn và đẩy vào Quarantine.

### Tuần 6: Near Real-Time Streaming & Dashboard
- [ ] Thêm **Redpanda** vào Docker Compose, viết Producer & **Telegram Bot Consumer** cảnh báo job IT VN mới khớp tiêu chí.
- [ ] Dựng Dashboard trên **Metabase** gồm 3 trang:
  1. *VN Tech Market Overview:* Phân bổ job theo TP.HCM / Hà Nội / Đà Nẵng, top kỹ năng hot.
  2. *Salary Benchmark (VN vs Global Remote):* So sánh lương theo cấp bậc và phân khúc.
  3. *Ghost & Zombie Job Radar:* So sánh tỷ lệ Ghost Job giữa **Sàn đại chúng** vs **ATS công ty lớn**, danh sách Confirmed Zombie Jobs.
- [ ] **Definition of Done:** Bot Telegram báo job mới trong vài giây; Dashboard load mượt, trực quan.

### Tuần 7: CI/CD, Stress Test & Runbook
- [ ] Hoàn thiện **GitHub Actions** (`ruff`, `pytest`, `sqlfluff`, `dbt test` trên mỗi PR).
- [ ] Chạy thử kịch bản **Schema Drift** & **Backfill 7 ngày**, ghi lại vào `docs/incidents_log.md`.
- [ ] Viết `docs/runbook.md` và gắn release tag `v1.0.0`.

### Tuần 8: Đóng gói Portfolio & Kể chuyện phỏng vấn
- [ ] Hoàn thiện `README.md` (Sơ đồ kiến trúc, Trade-offs, ảnh chụp Dashboard + Telegram Bot, hướng dẫn chạy `make up`).
- [ ] Quay video demo **2–3 phút** và cập nhật CV theo công thức STAR.

---

## 9. Cẩm nang phỏng vấn (Interview Storytelling)

### Mẫu mô tả đưa vào CV (Chuẩn STAR)
> **Vietnam TechMarket & Ghost-Job Radar** | *Python, Airflow, MinIO, DuckDB, dbt, Redpanda, Soda, Docker, Metabase*
> - Xây dựng hệ thống Data Lakehouse (Medallion Architecture) theo chuẩn SDLC thu thập và hợp nhất hàng nghìn tin tuyển dụng IT Việt Nam từ các sàn tuyển dụng lớn, API Remote APAC và đối chiếu trực tiếp với Public ATS APIs (Greenhouse/SmartRecruiters).
> - Xử lý chuẩn hóa dữ liệu đặc thù Việt Nam (lương đa định dạng VND/USD, địa điểm TP.HCM/Hà Nội/Đà Nẵng, trích xuất 120+ kỹ năng song ngữ) và khử trùng lặp đa nguồn bằng `job_fingerprint`.
> - Triển khai **SCD Type 2** (dbt snapshots) xây dựng mô hình phân loại 4 trạng thái (bao gồm **Suspected Ghost Job** và **Confirmed Zombie Job** qua đối chiếu ATS gốc), tích hợp **Soda Core**, cảnh báo **Redpanda + Telegram Bot** và **GitHub Actions CI/CD**.

### 5 câu hỏi nhà tuyển dụng tại Việt Nam hay hỏi
1. **"Làm sao em phân biệt được tin tuyển quanh năm của công ty lớn với Ghost Job của công ty nhỏ?"**
   → Em không gộp chung 1 nhãn mà tách rõ 4 trạng thái: nhóm công ty lớn tuyển trực tiếp trên ATS dài ngày được phân vào **Evergreen / Talent Pool**; nhóm tin treo lâu + repost liên tục + ẩn lương trên sàn đại chúng là **Suspected Ghost Job**; đặc biệt những tin đã đóng trên ATS gốc nhưng vẫn treo trên sàn bên thứ 3 được xác nhận là **Confirmed Zombie Job**.
2. **"Làm sao chuẩn hóa lương khi tin tuyển dụng VN ghi '20-35tr', 'Up to $2,500', 'Thỏa thuận'?"**
   → Module `vn_salary_normalizer.py` có unit test đầy đủ để tách đơn vị tiền tệ và chu kỳ (tháng/năm), quy đổi về cùng chuẩn tháng qua `dim_fx_rates`, còn tin ghi "Thỏa thuận" gắn cờ `is_salary_disclosed = false`.
3. **"Nếu 1 ngày API sàn tuyển dụng lỗi không trả dữ liệu, hệ thống có gắn nhầm toàn bộ job là `closed` không?"**
   → Có 2 lớp bảo vệ: Soda Core kiểm tra **Volume Anomaly** dừng pipeline trước khi chạy Gold khi lượng tin tụt bất thường, và dùng **grace period 3 ngày** trước khi chuyển trạng thái tin sang `closed`.
4. **"Nếu chạy lại pipeline cho ngày cũ (backfill) có bị nhân đôi dữ liệu không?"**
   → Lớp Bronze ghi đè theo partition `source/dt` (idempotent), lớp Silver/Gold dùng mô hình incremental/merge theo khóa duy nhất và có `dbt test unique` chặn trùng lặp.
5. **"Tại sao lại tách bước Ingestion khỏi Transformation bằng MinIO (Bronze)?"**
   → Để dữ liệu thô bất biến và **reproducible**: sau này muốn bổ sung thêm từ khóa kỹ năng mới hoặc sửa công thức chuẩn hóa lương, chỉ cần chạy lại dbt từ Bronze mà không cần gọi lại API nguồn.

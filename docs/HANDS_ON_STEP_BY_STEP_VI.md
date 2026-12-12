# HANDS-ON STEP-BY-STEP VIỆT NAM

## Data Audit, Analytics & Auto-EDA Platform — Giáo trình thực hành từ A đến Z

> **Repository:** `https://github.com/nguyendangcuong201004/data-audit-pipeline`
>
> **Commit được audit khi viết tài liệu:** `6ed530f9b8819406eab648cc6a92d64973d89827`
>
> **Môi trường đã xác minh:** Ubuntu trên WSL2, Python `3.12.16` trong `.venv312`, PostgreSQL 16 trong Docker Compose, OpenJDK 17, PySpark 4.0.5.
>
> **Đối tượng:** người đã biết Python cơ bản, muốn học cách áp dụng Python vào Data Engineering, Data Analysis, Auto-EDA, SQL, FastAPI, Streamlit và Big Data.

Tài liệu này là giáo trình thực hành tuần tự cho **chính repository này**, không phải bản mô tả lý thuyết chung. Mỗi bài học yêu cầu bạn mở đúng file, đọc đúng symbol, viết code, chạy lệnh, quan sát output và chạy test tương ứng.

> **Lưu ý về dữ liệu:** toàn bộ dữ liệu sản phẩm trong `data/synthetic/` và dữ liệu benchmark là **synthetic**. Không có user, giao dịch hay kết quả kinh doanh thật. Các số liệu trong tài liệu chỉ minh họa cho code hiện tại.

---

## Mục lục

- [0. Cách sử dụng giáo trình](#cach-dung)
- [1. Phase 0 — Hiểu repository và kiến trúc](#phase-00)
  - [LAB 00 — Repository orientation và architecture](#lab-00)
  - [LAB 01 — Trace một request qua source code](#lab-01)
- [2. Phase 1 — Environment setup](#phase-01)
  - [LAB 02 — WSL, Git, uv và Python 3.12](#lab-02)
  - [LAB 03 — Tạo `.venv312` và cài dependencies](#lab-03)
  - [LAB 04 — Verify runtime và dependency groups](#lab-04)
- [3. Phase 2 — Database và environment configuration](#phase-02)
  - [LAB 05 — `.env`, PostgreSQL Compose và test database](#lab-05)
  - [LAB 06 — SQLAlchemy health, init và inspect](#lab-06)
- [4. Phase 3 — Datasets và data ingestion](#phase-03)
  - [LAB 07 — Synthetic datasets và quan hệ dữ liệu](#lab-07)
  - [LAB 08 — CSV ingestion và metadata](#lab-08)
  - [LAB 09 — Excel, JSON, JSONL và Parquet](#lab-09)
  - [LAB 10 — Projection, dtype, nrows và output Parquet](#lab-10)
- [5. Phase 4 — Schema inference và data quality](#phase-04)
  - [LAB 11 — Schema inference và semantic types](#lab-11)
  - [LAB 12 — Năm chiều data quality](#lab-12)
  - [LAB 13 — Profiling và các regression edge case](#lab-13)
- [6. Phase 5 — Data cleaning](#phase-05)
  - [LAB 14 — Missing values và duplicates](#lab-14)
  - [LAB 15 — Conversion, validation và normalization](#lab-15)
  - [LAB 16 — Cleaning config, CLI và audit trail](#lab-16)
- [7. Phase 6 — Data transformation](#phase-06)
  - [LAB 17 — Select, filter, sort](#lab-17)
  - [LAB 18 — GroupBy, aggregation và merge](#lab-18)
  - [LAB 19 — Pivot, melt và derived columns](#lab-19)
- [8. Phase 7 — Feature engineering](#phase-07)
  - [LAB 20 — Datetime và numeric features](#lab-20)
  - [LAB 21 — Categorical features, group features và leakage](#lab-21)
- [9. Phase 8 — Memory optimization và large data](#phase-08)
  - [LAB 22 — Memory profiling và downcasting](#lab-22)
  - [LAB 23 — Chunked processing và Parquet](#lab-23)
  - [LAB 24 — Benchmark có đo lường](#lab-24)
- [10. Phase 9 — Statistics](#phase-09)
  - [LAB 25 — Descriptive statistics và distribution](#lab-25)
  - [LAB 26 — Correlation và outlier detection](#lab-26)
  - [LAB 27 — Hypothesis testing, CI và effect size](#lab-27)
  - [LAB 28 — T-test, ANOVA và chi-square](#lab-28)
  - [LAB 29 — OLS regression với Statsmodels](#lab-29)
- [11. Phase 10 — Automated EDA](#phase-10)
  - [LAB 30 — Auto-EDA data flow và các section](#lab-30)
  - [LAB 31 — EDA CLI, insights, sampling và target](#lab-31)
- [12. Phase 11 — Data visualization](#phase-11)
  - [LAB 32 — Matplotlib và Seaborn](#lab-32)
  - [LAB 33 — Plotly, chart specs và CLI](#lab-33)
- [13. Phase 12 — Auto-EDA reporting](#phase-12)
  - [LAB 34 — Serialization và strict JSON](#lab-34)
  - [LAB 35 — Core report, optional profilers và adapters](#lab-35)
  - [LAB 36 — Report CLI và đọc artifact](#lab-36)
- [14. Phase 13 — PostgreSQL và SQLAlchemy](#phase-13)
  - [LAB 37 — Engine, connection và DataFrame I/O](#lab-37)
  - [LAB 38 — Transaction, rollback, inspection và profiling](#lab-38)
- [15. Phase 14 — SQL analytics](#phase-14)
  - [LAB 39 — Analytics schema và data loading](#lab-39)
  - [LAB 40 — SELECT, JOIN, GROUP BY, HAVING, CTE, window](#lab-40)
- [16. Phase 15 — Business analytics và experimentation](#phase-15)
  - [LAB 41 — Funnel và cohort retention](#lab-41)
  - [LAB 42 — A/B experiment](#lab-42)
  - [LAB 43 — Segment, channel và incentive profitability](#lab-43)
- [17. Phase 16 — CLI và end-to-end pipeline](#phase-16)
  - [LAB 44 — CLI parser, services, workspace và pipeline](#lab-44)
- [18. Phase 17 — FastAPI](#phase-17)
  - [LAB 45 — FastAPI startup, legacy endpoints và OpenAPI](#lab-45)
  - [LAB 46 — Upload, dataset workflow, run status và download](#lab-46)
- [19. Phase 18 — Streamlit dashboard](#phase-18)
  - [LAB 47 — Dataset workspace và legacy tabs](#lab-47)
- [20. Phase 19 — Pytest và software engineering](#phase-19)
  - [LAB 48 — Fixtures, markers, test mapping và regression](#lab-48)
  - [LAB 49 — Coverage, CI và cách đọc test result](#lab-49)
- [21. Phase 20 — Apache Spark](#phase-20)
  - [LAB 50 — SparkSession, DataFrame, transformations và actions](#lab-50)
  - [LAB 51 — Join, window, Spark SQL và Parquet](#lab-51)
  - [LAB 52 — Distributed ETL, validation và database sink](#lab-52)
- [22. Phase 21 — Hadoop HDFS](#phase-21)
  - [LAB 53 — HDFS cluster và HDFS client](#lab-53)
  - [LAB 54 — CSV → HDFS → Spark SQL → Parquet](#lab-54)
- [23. Phase 22 — Final capstone](#phase-22)
  - [LAB 55 — Capstone tự triển khai](#lab-55)
- [24. Troubleshooting](#troubleshooting)
- [25. Phụ lục: command cheat sheet, symbol map và glossary](#appendix)

---

<a id="cach-dung"></a>
## 0. Cách sử dụng giáo trình

### 0.1. Quy ước

1. Tất cả lệnh shell được chạy tại **project root**, trừ khi có ghi chú khác.
   Xác định project root trong terminal:
   ```bash
   PROJECT_ROOT="$(git rev-parse --show-toplevel)"
   cd "$PROJECT_ROOT"
   pwd
   ```
   Không hardcode đường dẫn clone của người khác. Các ví dụ dùng đường dẫn
   tương đối từ project root, ví dụ `data/...`, `src/...`, `outputs/...`.
2. Luôn dùng interpreter của project:
   ```bash
   .venv312/bin/python
   ```
   Không dùng `python` hoặc `python3` hệ thống cho runtime của repository.
3. Các giá trị **UUID, timestamp, duration_ms, thời gian benchmark** là giá trị động. Trong output mẫu chúng có thể khác.
4. Dữ liệu synthetic, benchmark và report là để học; không phải dữ liệu production.
5. Không chạy `--reset` trên development database. Chỉ dùng `audit_pipeline_test`.
6. Không commit `.env`, output report, database volume hoặc secret.
7. **Cách chạy Python code trong giáo trình:** mặc định dùng **Cách A**.
   Với mỗi LAB có Python, tài liệu ghi rõ file thực hành trong
   `outputs/learning/`. Tạo file bằng editor hoặc bằng mẫu:
   ```bash
   mkdir -p outputs/learning
   cat > outputs/learning/lab_XX_ten.py <<'PY'
   # dán toàn bộ code Python của LAB vào đây
   PY
   .venv312/bin/python outputs/learning/lab_XX_ten.py
   ```
   Nếu một LAB có nhiều block Python, dán lần lượt theo đúng thứ tự vào cùng
   file (trừ khi block ghi rõ chạy riêng). Không chạy code Python bằng
   `python` hệ thống.
8. Mỗi LAB có cấu trúc:
   - **A. Mục tiêu**
   - **B. Kiến thức cần hiểu**
   - **C. Source code cần đọc**
   - **D. Thực hành từng bước**
   - **E. Expected output**
   - **F. Kiểm chứng**
   - **G. Bài tập**
   - **H. Hoàn thành bài này**
   - **I. Chuyển sang bài tiếp theo**

### 0.2. Bạn sẽ xây dựng những gì?

```mermaid
flowchart LR
    A[CSV / Excel / JSON / JSONL / Parquet] --> B[Ingestion]
    B --> C[Schema inference]
    C --> D[Quality + Cleaning]
    D --> E[Transforms + Features]
    E --> F[Statistics + Auto-EDA]
    F --> G[Matplotlib / Seaborn / Plotly]
    F --> H[HTML / JSON / Markdown]
    D --> I[(PostgreSQL)]
    I --> J[SQL Analytics]
    E --> K[FastAPI + Streamlit]
    E --> L[Optional PySpark]
    L --> M[Spark SQL]
    M --> N[HDFS / Parquet]
```

Luồng này là xương sống của toàn bộ repository. Bạn sẽ đi qua từng mũi tên, không nhảy thẳng đến report cuối.

### 0.3. Thứ tự học

- **Phase 0–2:** hiểu repo, môi trường, database.
- **Phase 3–8:** dữ liệu đầu vào, làm sạch, biến đổi, feature, bộ nhớ.
- **Phase 9–12:** thống kê, EDA, biểu đồ, report.
- **Phase 13–15:** SQL, database, business analytics.
- **Phase 16–19:** CLI, API, dashboard, testing.
- **Phase 20–21:** Spark, HDFS.
- **Phase 22:** capstone.

Không cần cài profiler/Spark/HDFS ngay từ đầu. Core application phải chạy được trước.

---

<a id="phase-00"></a>
## 1. Phase 0 — Hiểu repository và kiến trúc

### Mục tiêu phase

- Clone đúng repository.
- Mở đúng project root trong WSL/VS Code.
- Phân biệt các thư mục và trách nhiệm từng lớp.
- Đọc được architecture và trace một command xuyên source.

### Kiến thức cần học

- Monorepo Python với `src/`, `api/`, `dashboard/`, `tests/`.
- Separation of concerns: application layer, service layer, processing layer, storage layer.
- Data flow từ file đến report.
- CLI/API/Streamlit là các adapter, không chứa business logic riêng.

### Source code cần đọc

| File | Symbol | Vai trò |
|---|---|---|
| `README.md` | — | Tổng quan, quick start, limitations |
| `docs/ARCHITECTURE.md` | — | Kiến trúc và contract |
| `src/config.py` | paths, `DATABASE_URL`, `WORKSPACE_DIR` | Cấu hình tập trung |
| `src/pipeline.py` | `run_pipeline()` | Legacy orchestration |
| `src/cli.py` | `build_parser()`, `main()` | CLI adapter |
| `api/main.py` | `create_app()` | FastAPI adapter |
| `dashboard/app.py` | top-level flow | Streamlit adapter |
| `src/services.py` | `*_dataset()` | Workflow dùng chung cho API/dashboard |

---

<a id="lab-00"></a>
### LAB 00 — Repository orientation và architecture

#### A. Mục tiêu

Sau bài này bạn phải:

- Clone repository vào WSL.
- Mở đúng thư mục.
- Giải thích được vai trò của `src/`, `api/`, `dashboard/`, `tests/`, `examples/`, `scripts/`, `docs/`.
- Chỉ ra nơi bắt đầu đọc source.

#### B. Kiến thức cần hiểu

Repository có nhiều entry point nhưng **một processing core**:

```text
CLI ────────────────┐
FastAPI ────────────┼──> src/* processing modules ──> DataFrame/report/DB
Streamlit ──────────┘
```

`src/` không import `api/` hay `dashboard/`. Ngược lại, `api/` và `dashboard/` import `src/`. Vì vậy processing core có thể test độc lập.

#### C. Source code cần đọc

1. `README.md`: đọc `Highlights`, `Architecture`, `Project Structure`, `Limitations`.
2. `docs/ARCHITECTURE.md`: đọc phần layers, contract và storage.
3. `src/config.py`: đọc các biến path và URL.
4. `src/__init__.py`: version.

#### D. Thực hành từng bước

**Bước 1 — Clone repository trong WSL:**

```bash
cd ~/projects
git clone https://github.com/nguyendangcuong201004/data-audit-pipeline.git
cd data-audit-pipeline
```

Nếu repository đã tồn tại, chỉ cần `cd` vào đúng thư mục, không clone đè.

**Bước 2 — Mở VS Code tại đúng project root:**

```bash
code .
```

Trong VS Code, mở terminal WSL. Kiểm tra:

```bash
pwd
git status --short --branch
git rev-parse HEAD
git branch --show-current
```

**Bước 3 — Liệt kê cấu trúc:**

```bash
find . -maxdepth 2 -type d | sort | sed -n '1,80p'
```

**Bước 4 — Mở `README.md` và `docs/ARCHITECTURE.md`**, đối chiếu sơ đồ với thư mục thật.

**Bước 5 — Ghi chú trách nhiệm từng thư mục:**

| Thư mục | Trách nhiệm | Không nên chứa |
|---|---|---|
| `src/` | Processing, service, DB, Spark | HTTP route, Streamlit UI |
| `api/` | FastAPI route, Pydantic schema | Business logic riêng |
| `dashboard/` | Streamlit UI | Analytics logic riêng |
| `tests/` | Unit/integration tests | Source runtime |
| `examples/` | Ví dụ chạy được | Logic production |
| `scripts/` | Sinh dữ liệu, benchmark, verify | Business logic |
| `docs/` | Tài liệu | Source code |
| `data/` | Dataset mẫu/synthetic | Secret/production data |
| `outputs/` | Artifact sinh ra, bị git-ignore | Source cần commit |

#### E. Expected output

`git status` phải cho thấy working tree sạch tại thời điểm bắt đầu:

```text
## main...origin/main
```

`git rev-parse HEAD` trả về commit hiện tại; giá trị có thể khác commit trong tài liệu nếu repository tiếp tục phát triển.

#### F. Kiểm chứng

```bash
test -f README.md && echo README_OK
test -f src/cli.py && echo CLI_OK
test -f api/main.py && echo API_OK
test -f dashboard/app.py && echo DASHBOARD_OK
test -d tests && echo TESTS_OK
```

Tất cả phải in `*_OK`.

#### G. Bài tập

1. Vẽ lại architecture bằng giấy, đánh dấu nơi PostgreSQL và Spark nối vào.
2. Tìm tất cả file có tên `pipeline.py`; giải thích sự khác nhau giữa `src/pipeline.py` và `src/distributed/pipeline.py`.
3. Tìm 3 file trong `src/` không phụ thuộc FastAPI/Streamlit.

#### H. Hoàn thành bài này

- [ ] Đã clone/mở đúng repo.
- [ ] Biết project root.
- [ ] Phân biệt `src/` với `api/` và `dashboard/`.
- [ ] Biết report/artifact nằm trong `outputs/`.
- [ ] Biết `.env` không được commit.

#### I. Chuyển sang bài tiếp theo

Bạn đã biết các lớp. Bài tiếp theo trace một command cụ thể để thấy dữ liệu đi qua những module nào.

---

<a id="lab-01"></a>
### LAB 01 — Trace một request qua source code

#### A. Mục tiêu

Trace hai luồng thực tế:

1. CLI `quality`.
2. API `POST /datasets/{id}/reports`.

#### B. Kiến thức cần hiểu

- **Adapter** nhận input từ CLI/HTTP.
- **Service** điều phối workflow và ghi run metadata.
- **Processing module** làm việc thật.
- **Storage** lưu DataFrame/report.
- **Serializer** chuyển kết quả thành JSON an toàn.

#### C. Source code cần đọc

| Luồng | File | Symbol |
|---|---|---|
| CLI quality | `src/cli.py` | `cmd_quality`, `_read_frame`, `build_parser` |
| Ingestion | `src/ingestion/core.py` | `read_dataset` |
| Quality | `src/quality.py` | `run_quality_checks` |
| API report | `api/main.py` | `report_dataset` route |
| Service | `src/services.py` | `report_dataset`, `_execute` |
| Workspace | `src/datasets.py` | `DatasetWorkspace.load_frame`, `create_run`, `finish_run` |
| Report | `src/report.py` | `build_full_eda_report` |
| EDA | `src/eda.py` | `analyze_dataset` |

**Call flow CLI:**

```text
python -m src.cli quality
  -> cli.main()
  -> args.func(args) = cmd_quality()
  -> _read_frame(args)
  -> ingestion.read_dataset(...)
  -> quality.run_quality_checks(df)
  -> QualityReport.to_dict()
  -> serialization.dumps_json()
```

**Call flow API report:**

```text
POST /datasets/{id}/reports
  -> api.main.report_dataset()
  -> services.report_dataset()
  -> services._execute()
  -> workspace.create_run(kind="report")
  -> workspace.load_frame(id)
  -> report.build_full_eda_report()
       -> eda.analyze_dataset()
       -> visualization.generate_standard_charts()
       -> profiler_adapters.generate_optional_reports()
       -> report.build_eda_report()
  -> workspace.finish_run(status="succeeded")
  -> response JSON
```

#### D. Thực hành từng bước

**Bước 1 — Mở `src/cli.py`, tìm `cmd_quality`.** Xác định:
- `_read_frame` lấy dữ liệu từ đâu;
- function quality nào được gọi;
- output được serialize bằng gì.

**Bước 2 — Mở `src/quality.py`, tìm `run_quality_checks`.** Đọc thứ tự:
`completeness` → `validity` → `uniqueness` → `consistency` → `timeliness` → tính `quality_score`.

**Bước 3 — Mở `api/main.py`, tìm route `@app.post("/datasets/{dataset_id}/reports")`.** Xác định request model và service được gọi.

**Bước 4 — Mở `src/services.py`, tìm `report_dataset` và `_execute`.** Ghi lại:
- run được tạo trước hay sau khi xử lý;
- lỗi được ghi vào đâu;
- artifacts được trả về dạng gì.

**Bước 5 — Chạy CLI quality và lưu JSON:**

```bash
.venv312/bin/python -m src.cli quality > /tmp/quality.json
.venv312/bin/python - <<'PY'
import json
p = json.load(open('/tmp/quality.json'))
print('quality_score=', p['quality_score'])
print('completeness=', p['completeness']['overall_pct'])
print('duplicate_rows=', p['uniqueness']['duplicate_rows'])
PY
```

#### E. Expected output

```text
quality_score= 76.0
completeness= 90.0
duplicate_rows= 1
```

`quality_score` phụ thuộc `posted_date` và ngày chạy nếu không truyền `reference_date`; vì vậy đây là giá trị của bộ dữ liệu và thời điểm hiện tại, không phải hằng số vĩnh viễn.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_quality.py -v
```

Các test xác minh completeness, validity, uniqueness, consistency và score bounded. `tests/test_api.py` kiểm chứng route legacy và dataset workflow.

#### G. Bài tập

1. Trace `python -m src.cli anomalies --column salary`; vẽ call flow.
2. Trace endpoint `POST /datasets/{id}/clean`; tìm nơi cleaning report được lưu.
3. Chỉ ra sự khác nhau giữa `run_pipeline()` legacy và `services.report_dataset()`.

#### H. Hoàn thành bài này

- [ ] Biết CLI đi qua `main → handler → processing`.
- [ ] Biết API report đi qua route → service → processing → run metadata.
- [ ] Biết `run_id` và `dataset_id` được tạo ở đâu.
- [ ] Biết artifact report nằm dưới run directory.

#### I. Chuyển sang bài tiếp theo

Bạn đã hiểu luồng. Bây giờ cần tạo môi trường đúng để các lệnh trên chạy ổn định.

---

<a id="phase-01"></a>
## 2. Phase 1 — Environment setup

### Mục tiêu phase

- Có Python 3.12.x riêng cho project.
- Có `uv`, Git, VS Code/WSL.
- Có `.venv312` và dependencies đúng.
- Không thay đổi Python mặc định 3.14 của hệ thống.

### Kiến thức cần học

- Virtual environment là gì và vì sao cần.
- `uv` giải quyết dependency resolution thế nào.
- Sự khác nhau giữa Python hệ thống và interpreter của project.
- Các nhóm dependency core/development/optional.

---

<a id="lab-02"></a>
### LAB 02 — WSL, Git, uv và Python 3.12

#### A. Mục tiêu

Xác minh máy có đủ công cụ trước khi cài project.

#### B. Kiến thức cần hiểu

- WSL2 cung cấp Linux environment; project chạy trong Linux, không chạy trực tiếp bằng Python Windows.
- `uv` quản lý Python/tool và cài package nhanh.
- Python 3.12 là runtime mục tiêu vì dependency pins và CI được kiểm thử trên 3.12.

#### C. Source code cần đọc

- `README.md` phần Quick Start.
- `docs/SETUP.md` phần Environment.
- `requirements-dev.txt`.
- `.python-version` nếu có (repository hiện không yêu cầu file này).

#### Cài đặt công cụ nếu chưa có

**Git:**

```bash
git --version
# Nếu chưa có:
sudo apt-get update
sudo apt-get install -y git
git --version
```

Expected: `git version 2.x`.

**uv:**

```bash
uv --version
# Nếu chưa có, dùng installer chính thức:
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
uv --version
uv python install 3.12
uv python find 3.12
```

Nếu `uv` vẫn không thấy, mở shell mới hoặc thêm `$HOME/.local/bin` vào
`PATH`. Không cài uv bằng `pip` vào Python hệ thống.

**VS Code + WSL:**

- Cài VS Code trên Windows.
- Cài extension **WSL** của Microsoft.
- Trong WSL, tại project root chạy:
  ```bash
  code --version
  code --install-extension ms-vscode-remote.remote-wsl
  code .
  ```
- Nếu `code` không có, mở VS Code từ Windows và dùng **WSL: Open Folder in
  WSL**; kiểm tra terminal tích hợp đang là shell Linux, không phải PowerShell.

**Docker Desktop + WSL integration:**

- Cài Docker Desktop trên Windows.
- Vào **Settings → Resources → WSL Integration**, bật cho distro Ubuntu.
- Kiểm tra trong WSL:
  ```bash
  docker --version
  docker compose version
  docker info
  ```
- Nếu `docker: command not found`, bật WSL integration rồi mở terminal mới.
- Không dùng Docker Desktop Linux engine giả lập bằng cách sửa Python.

**Java 17 (chỉ cần cho Spark):**

```bash
java -version
# Nếu chưa có hoặc version < 17:
sudo apt-get update
sudo apt-get install -y openjdk-17-jdk-headless
java -version
```

Thiết lập `JAVA_HOME` nếu Spark không tự tìm thấy Java:

```bash
JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"
export JAVA_HOME
echo "$JAVA_HOME"
```

Expected:

```text
openjdk version "17.x"
/usr/lib/jvm/java-17-openjdk-amd64
```

Nếu muốn giữ biến này giữa các shell, thêm dòng sau vào `~/.zshrc` hoặc
`~/.bashrc` (chỉ sau khi kiểm tra đường dẫn đúng):

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
```

Không đổi `update-alternatives`, không thay Python mặc định, không cài Java
vào `.venv312`. Java là runtime của Spark, không phải Python package.

#### D. Thực hành từng bước

**Bước 1 — Kiểm tra WSL:**

```bash
pwd
uname -a
lsb_release -a
```

**Bước 2 — Kiểm tra Git:**

```bash
git --version
```

**Bước 3 — Kiểm tra uv và Python 3.12:**

```bash
uv --version
uv python find 3.12
```

Nếu chưa có:

```bash
uv python install 3.12
```

**Bước 4 — Không đổi Python mặc định.** Không chạy `update-alternatives`, không symlink `python` hệ thống. Kiểm tra:

```bash
which -a python3 python3.12
python3 --version
```

#### E. Expected output

Các dòng version có thể khác bản vá:

```text
uv 0.13.8
<uv-python-dir>/cpython-3.12-linux-x86_64-gnu/bin/python3.12
Python 3.10.x hoặc 3.14.x   # Python hệ thống, không dùng cho repo
```

Các số version và đường dẫn uv có thể khác theo máy; điều quan trọng là
`uv python find 3.12` trỏ tới một interpreter 3.12.x.

#### F. Kiểm chứng

```bash
uv python find 3.12
test $? -eq 0 && echo PYTHON312_FOUND
```

#### G. Bài tập

1. In đường dẫn interpreter 3.12 và version của nó.
2. So sánh `python3 --version` với `.venv312/bin/python --version` sau LAB 03.
3. Giải thích tại sao không nên `pip install` vào Python hệ thống.

#### H. Hoàn thành bài này

- [ ] Có Git và uv.
- [ ] `uv python find 3.12` thành công.
- [ ] Không thay đổi Python mặc định.

#### I. Chuyển sang bài tiếp theo

Bạn đã có interpreter; giờ tạo môi trường cô lập và cài dependency.

---

<a id="lab-03"></a>
### LAB 03 — Tạo `.venv312` và cài dependencies

#### A. Mục tiêu

Tạo virtual environment riêng và cài đúng dependency groups.

#### B. Kiến thức cần hiểu

- `.venv312` là thư mục chứa interpreter + site-packages riêng.
- Không cần `source .venv312/bin/activate` nếu gọi trực tiếp `.venv312/bin/python`.
- `requirements-dev.txt` bao gồm `requirements.txt` cộng thêm test tooling.
- Optional dependency không được cài mặc định.

#### C. Source code cần đọc

| File | Nội dung |
|---|---|
| `requirements.txt` | Runtime core pins |
| `requirements-dev.txt` | Core + pytest + coverage + httpx |
| `requirements-profiling.txt` | ydata-profiling, Sweetviz, setuptools |
| `requirements-mysql.txt` | PyMySQL, cryptography |
| `requirements-bigdata.txt` | PySpark |

#### D. Thực hành từng bước

**Bước 1 — Tạo environment:**

```bash
uv venv --python 3.12 --seed .venv312
```

**Bước 2 — Cài core + dev:**

```bash
uv pip install --python .venv312/bin/python -r requirements-dev.txt
```

**Bước 3 — Không cài optional ngay:**

```bash
# Chỉ cài khi làm phase tương ứng:
# uv pip install --python .venv312/bin/python -r requirements-profiling.txt
# uv pip install --python .venv312/bin/python -r requirements-mysql.txt
# uv pip install --python .venv312/bin/python -r requirements-bigdata.txt
```

**Bước 4 — Nếu `.venv312` đã tồn tại**, kiểm tra trước khi dùng:

```bash
cat .venv312/pyvenv.cfg
.venv312/bin/python -c 'import sys; print(sys.executable, sys.version_info)'
```

Không xóa `.venv` cũ (Python 3.14) hoặc `.venv312` đang dùng nếu không có lý do.

#### E. Expected output

```text
Python 3.12.16
$PROJECT_ROOT/.venv312/bin/python
sys.version_info(major=3, minor=12, ...)
```

#### F. Kiểm chứng

```bash
.venv312/bin/python --version
.venv312/bin/python -m pip check
```

`pip check` phải in `No broken requirements found.`

#### G. Bài tập

1. In danh sách package đã cài: `.venv312/bin/python -m pip list`.
2. Tìm version Pandas, NumPy, SciPy, Statsmodels.
3. Thử cài optional profiler và ghi lại package tăng thêm; nếu lỗi, đọc conflict.

#### H. Hoàn thành bài này

- [ ] `.venv312` dùng Python 3.12.
- [ ] Core + dev dependencies cài thành công.
- [ ] `pip check` sạch.
- [ ] Không cài optional không cần thiết.

#### I. Chuyển sang bài tiếp theo

Môi trường đã sẵn sàng; kiểm tra sâu hơn để chắc chắn runtime và dependency group đúng.

---

<a id="lab-04"></a>
### LAB 04 — Verify runtime và dependency groups

#### A. Mục tiêu

Hiểu dependency nào thuộc core, dependency nào optional và khi nào dùng.

#### B. Kiến thức cần hiểu

- `requirements-dev.txt` kế thừa core bằng `-r requirements.txt`.
- Profiling libs nặng và có thể kéo thêm numba/llvmlite.
- PySpark cần Java 17 và được tách khỏi core.
- MySQL cần driver và `cryptography` cho MySQL 8 auth.

#### C. Source code cần đọc

- Các file `requirements*.txt`.
- `docs/SETUP.md` mục Dependency groups.
- `.github/workflows/ci.yml` để thấy CI cài gì.

#### D. Thực hành từng bước

**Bước 1 — In interpreter và version:**

```bash
.venv312/bin/python - <<'PY'
import sys, platform
print('executable:', sys.executable)
print('python:', sys.version)
print('platform:', platform.platform())
PY
```

**Bước 2 — Kiểm tra package chính:**

```bash
.venv312/bin/python - <<'PY'
import pandas as pd, numpy as np, scipy, statsmodels
print('pandas', pd.__version__)
print('numpy', np.__version__)
print('scipy', scipy.__version__)
print('statsmodels', statsmodels.__version__)
PY
```

**Bước 3 — Kiểm tra optional packages:**

```bash
.venv312/bin/python - <<'PY'
import importlib.util as u
for name in ('ydata_profiling','sweetviz','pyspark','pymysql'):
    print(name, bool(u.find_spec(name)))
PY
```

#### E. Expected output

Core packages có version pin; optional có thể `False` nếu chưa cài:

```text
pandas 2.2.2
numpy 1.26.4
scipy 1.13.0
statsmodels 0.14.6
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pip check
```

#### G. Bài tập

1. Giải thích vì sao PySpark không nằm trong `requirements.txt`.
2. Đọc `requirements-profiling.txt`; package nào cung cấp `pkg_resources`?
3. Nếu `pymysql` cài nhưng `cryptography` thiếu, MySQL 8 có thể lỗi gì?

#### H. Hoàn thành bài này

- [ ] Biết version core.
- [ ] Biết optional package nào đã cài.
- [ ] Biết nhóm dependency cho từng phase.
- [ ] Biết `pip check` dùng để làm gì.

#### I. Chuyển sang bài tiếp theo

Runtime đúng; bây giờ cấu hình database và environment cho application.

---

<a id="phase-02"></a>
## 3. Phase 2 — Database và environment configuration

### Mục tiêu phase

- Hiểu `.env`, `DATABASE_URL`, `TEST_DATABASE_URL`.
- Chạy PostgreSQL bằng Docker Compose.
- Tạo test database tách biệt.
- Kết nối SQLAlchemy và khởi tạo bảng history.

### Kiến thức cần học

- Connection string của SQLAlchemy:
  `postgresql+psycopg2://user:password@host:port/database`.
- Khác nhau giữa chạy trên WSL (`localhost`) và trong Docker (`db`).
- Development database vs test database.
- `init_db` tạo bảng legacy; analytics schema được tạo riêng.

### Source code cần đọc

| File | Symbol | Vai trò |
|---|---|---|
| `.env.example` | — | Template cấu hình |
| `src/config.py` | `DATABASE_URL`, `TEST_DATABASE_URL` | Đọc env |
| `docker-compose.yml` | `db` service | PostgreSQL 16 |
| `src/db.py` | `get_engine`, `init_db`, `database_health` | Kết nối/khởi tạo |
| `src/sql_analytics.py` | `ensure_analytics_schema` | Analytics tables |

---

<a id="lab-05"></a>
### LAB 05 — `.env`, PostgreSQL Compose và test database

#### A. Mục tiêu

Khởi động PostgreSQL local và tạo đúng hai database.

#### B. Kiến thức cần hiểu

- Không cần cloud DB URL.
- Docker Compose service `db` chạy PostgreSQL 16.
- Port 5432 được map ra host.
- Test database phải tên có `test`; helper reset dựa vào tên này để tránh xóa nhầm.

#### C. Source code cần đọc

- `.env.example`
- `src/config.py`
- `docker-compose.yml`
- `docs/SETUP.md` mục PostgreSQL.

#### D. Thực hành từng bước

**Bước 1 — Tạo `.env` nếu chưa có:**

```bash
if [ ! -f .env ]; then cp .env.example .env; echo CREATED; else echo EXISTS; fi
cat .env
```

Không ghi đè `.env` đang có.

**Bước 2 — Khởi động DB:**

```bash
docker compose up -d db
docker compose ps
```

**Bước 3 — Kiểm tra readiness:**

```bash
docker compose exec db pg_isready -U postgres
```

**Bước 4 — Kiểm tra test database:**

```bash
docker compose exec db psql -U postgres -d postgres \
  -c "SELECT datname FROM pg_database WHERE datname='audit_pipeline_test';"
```

Nếu chưa có:

```bash
docker compose exec db psql -U postgres -d postgres \
  -c 'CREATE DATABASE audit_pipeline_test;'
```

Không chạy lệnh xóa/reset trên `audit_pipeline`.

#### E. Expected output

```text
db-1 ... Up ... (healthy) ... 0.0.0.0:5432->5432/tcp
/var/run/postgresql:5432 - accepting connections
audit_pipeline_test
```

#### F. Kiểm chứng

```bash
docker compose ps
docker compose exec db psql -U postgres -d audit_pipeline -c 'SELECT 1;'
```

#### G. Bài tập

1. Đọc từng phần của connection string và ghi chú user/password/host/port/database.
2. Giải thích khi nào dùng `db` thay vì `localhost`.
3. Kiểm tra database name của `TEST_DATABASE_URL` có chứa `test` hay không.

#### H. Hoàn thành bài này

- [ ] `.env` tồn tại và không bị commit.
- [ ] PostgreSQL healthy.
- [ ] Có `audit_pipeline`.
- [ ] Có `audit_pipeline_test`.

#### I. Chuyển sang bài tiếp theo

Database đã chạy; kiểm tra kết nối từ Python và khởi tạo bảng.

---

<a id="lab-06"></a>
### LAB 06 — SQLAlchemy health, init và inspect

#### A. Mục tiêu

Dùng đúng lớp database của project để kiểm tra kết nối, khởi tạo bảng và xem schema.

#### B. Kiến thức cần hiểu

- `Engine` quản lý connection pool.
- `engine.connect()` mở connection.
- `engine.begin()` mở transaction.
- `init_db` tạo 4 bảng history legacy nếu chưa có.
- `inspect_schema` đọc metadata từ database.

#### C. Source code cần đọc

| File | Symbol |
|---|---|
| `src/db.py` | `get_engine`, `init_db`, `database_health`, `inspect_schema` |
| `src/cli.py` | `cmd_database` |
| `src/config.py` | `DATABASE_URL` |

Đọc `_SCHEMA` để thấy 4 bảng: `quality_runs`, `profiling_runs`, `anomaly_runs`, `experiment_runs`.

#### D. Thực hành từng bước

**Bước 1 — Health check:**

```bash
.venv312/bin/python -m src.cli database health
```

**Bước 2 — Init:**

```bash
.venv312/bin/python -m src.cli database init
```

`init_db` chỉ tạo bảng nếu chưa có; chạy lại an toàn.

**Bước 3 — Inspect danh sách bảng:**

```bash
.venv312/bin/python -m src.cli database inspect
```

**Bước 4 — Inspect một bảng:**

```bash
.venv312/bin/python -m src.cli database inspect --table quality_runs
```

**Bước 5 — Kiểm tra bằng `psql`:**

```bash
docker compose exec db psql -U postgres -d audit_pipeline -c '\dt'
```

#### E. Expected output

```text
{"ok": true, "dialect": "postgresql", "database": "audit_pipeline"}
{"status": "initialized", "database": "audit_pipeline"}
```

Inspect ban đầu có 4 bảng history. Nếu đã chạy SQL analytics, bạn có thể thấy thêm `analytics_*`.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_db.py -v -m postgres
```

Các test kiểm tra roundtrip, batch insert, rollback, identifier validation và lỗi bảng không tồn tại.

#### G. Bài tập

1. Gọi `db.get_engine().dispose()` sau khi dùng; giải thích tác dụng.
2. In `database_health` bằng Python thay vì CLI.
3. Tại sao `init_db` không tạo bảng analytics?

#### H. Hoàn thành bài này

- [ ] Kết nối PostgreSQL từ `.venv312`.
- [ ] Biết 4 bảng history.
- [ ] Biết inspect schema.
- [ ] Biết `init_db` không phá dữ liệu.

#### I. Chuyển sang bài tiếp theo

Database đã sẵn sàng; bắt đầu đọc dữ liệu thật và synthetic.

---
# PHẦN 2 — DỮ LIỆU, LÀM SẠCH, BIẾN ĐỔI, FEATURE VÀ BỘ NHỚ

<a id="phase-03"></a>
## 4. Phase 3 — Datasets và data ingestion

### Mục tiêu phase

- Hiểu dataset nào có sẵn và dataset nào synthetic.
- Đọc CSV, Excel, JSON, JSONL, Parquet bằng cùng một interface.
- Hiểu metadata, schema inference, encoding, delimiter, sheet, projection và dtype.
- Tạo output Parquet và kiểm tra lại.

### Kiến thức cần học

- CSV chỉ là text có delimiter; Excel là workbook; JSON có orientation; JSONL là mỗi dòng một object; Parquet là columnar binary.
- Ingestion phải **không âm thầm bỏ dữ liệu**.
- `read_dataset()` trả `IngestionResult`, không chỉ DataFrame.
- `write_dataframe()` dùng cho artifact và test fixture.

### Source code cần đọc

| File | Symbol | Vai trò |
|---|---|---|
| `src/ingestion/core.py` | `read_dataset`, `detect_format`, `write_dataframe` | Entry point |
| `src/ingestion/readers.py` | `read_csv_file`, `read_excel_file`, `read_json_file`, `read_jsonl_file`, `read_parquet_file` | Reader từng format |
| `src/schema.py` | `infer_schema` | Sinh metadata/schema sau khi đọc |
| `scripts/generate_synthetic_data.py` | `main` | Sinh dataset synthetic |

---

<a id="lab-07"></a>
### LAB 07 — Synthetic datasets và quan hệ dữ liệu

#### A. Mục tiêu

Hiểu bốn dataset synthetic, seed và quan hệ giữa users/funnel/transactions/experiment.

#### B. Kiến thức cần hiểu

- **Synthetic data** là dữ liệu sinh bằng code, không phải user thật.
- Seed cố định giúp tái lập kết quả.
- `users` là dimension table; `funnel_events` là event table; `transactions` là outcome/revenue table; `experiment_assignments` là bảng tiện ích cho A/B test.
- `user_id` là khóa nối.

#### C. Source code cần đọc

- `scripts/generate_synthetic_data.py`: `generate_users`, `generate_funnel_events`, `generate_transactions`, `main`.
- `data/synthetic/README.md`.
- `src/config.py`: `RANDOM_SEED=42`, các path dataset.

#### D. Thực hành từng bước

**Bước 1 — Đọc schema thật:**

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
for name, path in [
    ('users', 'data/synthetic/users.csv'),
    ('funnel', 'data/synthetic/funnel_events.csv'),
    ('transactions', 'data/synthetic/transactions.csv'),
    ('experiment', 'data/synthetic/experiment_assignments.csv'),
]:
    df = pd.read_csv(path)
    print(name, 'shape=', df.shape)
    print('columns=', list(df.columns))
    print(df.head(2).to_string(index=False))
    print()
PY
```

**Bước 2 — Regenerate synthetic data:**

```bash
.venv312/bin/python -m scripts.generate_synthetic_data
```

Script ghi đè bốn CSV trong `data/synthetic/` bằng cùng seed; file phải giống byte-for-byte nếu không thay đổi code.

**Bước 3 — Kiểm tra quan hệ:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_07_datasets.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_07_datasets.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_07_datasets.py
> ```

```python
import pandas as pd
users = pd.read_csv('data/synthetic/users.csv')
events = pd.read_csv('data/synthetic/funnel_events.csv')
txn = pd.read_csv('data/synthetic/transactions.csv')
print('users unique:', users.user_id.is_unique)
print('events users subset:', set(events.user_id).issubset(set(users.user_id)))
print('txn users subset:', set(txn.user_id).issubset(set(users.user_id)))
print('txn users:', txn.user_id.nunique())
```

#### E. Expected output

Kích thước thực tế tại thời điểm viết:

```text
users (5000, 7)
funnel (14937, 3)
transactions (2069, 8)
experiment (5000, 7)
```

`funnel_events` và `transactions` có thể thay đổi nếu bạn sửa generator; đây là output của seed 42 hiện tại, không phải hằng số của mọi phiên bản.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_funnel.py tests/test_experiment.py tests/test_business.py -v
```

Tests xác minh funnel/cohort, experiment và business analytics trên dữ liệu nhỏ deterministic.

#### G. Bài tập

1. Vì sao `transactions` không có user chưa đạt `first_transaction`?
2. Nếu tăng `N_USERS` trong generator, file nào thay đổi?
3. Tìm ba cột dùng làm dimension trong funnel analysis.

#### H. Hoàn thành bài này

- [ ] Biết dữ liệu là synthetic.
- [ ] Biết seed nằm ở đâu.
- [ ] Biết khóa nối giữa các bảng.
- [ ] Biết regenerate data.

#### I. Chuyển sang bài tiếp theo

Đã biết dataset; giờ đọc CSV qua ingestion layer thay vì `pd.read_csv` trực tiếp.

---

<a id="lab-08"></a>
### LAB 08 — CSV ingestion và metadata

#### A. Mục tiêu

Dùng `read_dataset`/CLI để đọc CSV, hiểu metadata và schema.

#### B. Kiến thức cần hiểu

- `read_dataset` tự detect delimiter/format, kiểm tra cấu trúc CSV.
- CLI `ingest` in JSON gồm `metadata`, `schema`, `preview`.
- `row_count` là số dòng **sau** `nrows`/projection.
- `duration_ms` và `file_size_bytes` là metadata thật, không phải hằng số.

#### C. Source code cần đọc

- `src/ingestion/core.py` → `read_dataset`.
- `src/ingestion/readers.py` → `sniff_delimiter`, `_validate_csv_structure`, `read_csv_file`.
- `src/cli.py` → `cmd_ingest`.

#### D. Thực hành từng bước

**Bước 1 — Chạy CLI trên 3 dòng đầu:**

```bash
.venv312/bin/python -m src.cli ingest \
  --input data/synthetic/transactions.csv \
  --format csv \
  --nrows 3 \
  --preview 2
```

**Bước 2 — Đọc output JSON.** Xác định:
- `metadata.row_count = 3`
- `metadata.column_count = 8`
- `metadata.delimiter = ","`
- `metadata.warnings` có thể có `delimiter auto-detected as ','`
- schema của `transaction_date` là `datetime`
- `user_id` là numeric

**Bước 3 — Gọi trực tiếp bằng Python:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_08_csv_ingestion.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_08_csv_ingestion.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_08_csv_ingestion.py
> ```

```python
from src.ingestion import read_dataset
result = read_dataset(
    'data/synthetic/transactions.csv',
    format='csv',
    nrows=3,
    columns=['user_id', 'transaction_amount'],
)
print(result.data)
print(result.metadata.to_dict(include_schema=False))
```

#### E. Expected output

CLI tạo JSON có dạng:

```json
{
  "metadata": {
    "source_name": "transactions.csv",
    "format": "csv",
    "row_count": 3,
    "column_count": 8,
    "delimiter": ","
  },
  "schema": {
    "row_count": 3,
    "column_count": 8,
    "semantic_type_counts": {
      "numeric": 4,
      "datetime": 1,
      "text": 3
    }
  },
  "preview": []
}
```

`duration_ms`, file size và preview values là giá trị thật của file; block trên lược bớt nội dung preview để dễ đọc. Khi chạy thật, `preview` có các record đầu tiên.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_ingestion.py -v
```

Đặc biệt:
- `test_roundtrip_all_formats`
- `test_csv_delimiter_is_detected`
- `test_malformed_csv_raises`
- `test_empty_file_raises`
- `test_header_only_csv_is_empty_with_warning`

#### G. Bài tập

1. Chạy lại không truyền `--format`; xem format detect.
2. Thêm `--columns user_id,transaction_amount`; giải thích `column_count`.
3. Tạo CSV lỗi `a,b\n1,2,3\n` trong `/tmp`; chạy ingest và đọc lỗi line.

#### H. Hoàn thành bài này

- [ ] Biết `IngestionResult` gồm data + metadata + schema.
- [ ] Biết CSV được validate field count.
- [ ] Biết đọc metadata.
- [ ] Biết lỗi malformed/empty.

#### I. Chuyển sang bài tiếp theo

CSV đã đọc; tiếp tục các format khác nhưng giữ cùng contract.

---

<a id="lab-09"></a>
### LAB 09 — Excel, JSON, JSONL và Parquet

#### A. Mục tiêu

Đọc/ghi đủ năm format và quan sát sự khác nhau.

#### B. Kiến thức cần hiểu

- Excel có sheet; JSON có orientation; JSONL mỗi dòng một object.
- Parquet giữ schema/dtype tốt hơn CSV.
- `write_dataframe` hỗ trợ CSV/Excel/JSON/JSONL/Parquet.
- `read_dataset` trả cùng `IngestionResult`.

#### C. Source code cần đọc

- `src/ingestion/readers.py`: các reader format.
- `src/ingestion/core.py`: `write_dataframe`.
- `src/ingestion/core.py`: `detect_format`.

#### D. Thực hành từng bước

**Bước 1 — Tạo DataFrame nhỏ và ghi đủ format:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_09_formats.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_09_formats.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_09_formats.py
> ```

```python
from pathlib import Path
import pandas as pd
from src.ingestion import write_dataframe, read_dataset

out = Path('outputs/learning/formats')
out.mkdir(parents=True, exist_ok=True)
df = pd.DataFrame({
    'id': [1, 2],
    'name': ['an', 'binh'],
    'amount': [10.5, 20.0],
    'active': [True, False],
})

for fmt, suffix in [
    ('csv', '.csv'),
    ('excel', '.xlsx'),
    ('json', '.json'),
    ('jsonl', '.jsonl'),
    ('parquet', '.parquet'),
]:
    path = write_dataframe(df, out / f'data{suffix}', format=fmt)
    result = read_dataset(path)
    print(fmt, result.data.shape, result.metadata.format, result.metadata.warnings)
```

**Bước 2 — Đọc Excel theo sheet name.** Tạo workbook 2 sheet:

```python
from pandas import ExcelWriter
import pandas as pd
path = out / 'book.xlsx'
with ExcelWriter(path, engine='openpyxl') as writer:
    df.to_excel(writer, sheet_name='first', index=False)
    df[['id', 'name']].to_excel(writer, sheet_name='second', index=False)
print(read_dataset(path, sheet_name='second').data.columns.tolist())
```

**Bước 3 — JSON orientation:**

```python
from src.ingestion import read_dataset
r = read_dataset(out / 'data.json', json_orient='records')
print(r.data.shape)
```

**Bước 4 — Parquet projection:**

```python
r = read_dataset(out / 'data.parquet', columns=['name'])
print(r.data)
```

#### E. Expected output

```text
csv (2, 4) csv ()
excel (2, 4) excel ()
json (2, 4) json ()
jsonl (2, 4) jsonl ()
parquet (2, 4) parquet ()
['id', 'name']
```

Một số warning delimiter có thể xuất hiện với CSV tùy nội dung.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_ingestion.py -v
```

Tests tương ứng: `test_roundtrip_all_formats`, `test_excel_sheet_selection`, `test_jsonl_orientation_and_blank_lines`, `test_parquet_projection`.

#### G. Bài tập

1. Ghi DataFrame có ngày tháng và đọc lại CSV vs Parquet; so sánh dtype.
2. Tạo JSON dạng object-of-columns và đọc với `json_orient='columns'`.
3. Tạo JSONL có một dòng lỗi; xem exception có line number.

#### H. Hoàn thành bài này

- [ ] Đọc/ghi được 5 format.
- [ ] Biết sheet selection.
- [ ] Biết JSON orientation.
- [ ] Biết Parquet projection.

#### I. Chuyển sang bài tiếp theo

Đã đọc được dữ liệu; học cách chọn cột, giới hạn dòng, ép dtype và lưu output.

---

<a id="lab-10"></a>
### LAB 10 — Projection, dtype, nrows và output Parquet

#### A. Mục tiêu

Kiểm soát dữ liệu đọc vào và tạo artifact Parquet.

#### B. Kiến thức cần hiểu

- Projection giảm I/O/RAM.
- `dtype` override hữu ích cho ID leading zero hoặc cột mixed.
- `nrows` chỉ giới hạn số dòng đọc; metadata phản ánh số đã đọc.
- Output format do `--output-format` quyết định.

#### C. Source code cần đọc

- `src/cli.py` → `cmd_ingest`.
- `src/ingestion/core.py` → `read_dataset` (`dtype`, `nrows`, `columns`).
- `src/ingestion/readers.py` → `_apply_dtype`.

#### D. Thực hành từng bước

**Bước 1 — Tạo CSV ID có leading zeros:**

```bash
mkdir -p /tmp/hands_on
printf 'id,value\n001,10\n002,20\n' > /tmp/hands_on/ids.csv
```

**Bước 2 — Đọc mặc định và đọc với dtype string:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_10_projection.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_10_projection.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_10_projection.py
> ```

```python
from src.ingestion import read_dataset
default = read_dataset('/tmp/hands_on/ids.csv')
explicit = read_dataset('/tmp/hands_on/ids.csv', dtype={'id': 'string'})
print('default:', default.data['id'].tolist())
print('explicit:', explicit.data['id'].tolist())
```

**Bước 3 — CLI projection + nrows + output:**

```bash
.venv312/bin/python -m src.cli ingest \
  --input data/synthetic/transactions.csv \
  --nrows 5 \
  --columns user_id,transaction_amount \
  --output outputs/learning/transactions_subset.parquet \
  --output-format parquet
```

**Bước 4 — Kiểm tra file:**

```bash
.venv312/bin/python - <<'PY'
from src.optimization import read_parquet
print(read_parquet('outputs/learning/transactions_subset.parquet').shape)
PY
```

#### E. Expected output

```text
default: [1, 2]
explicit: ['001', '002']
(5, 2)
```

`output` trong JSON là absolute path do CLI resolve.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_ingestion.py -v
```

Xem `test_dtype_override_preserves_leading_zeroes`, `test_explicit_encoding_and_projection`, `test_parquet_projection`.

#### G. Bài tập

1. Đọc 5 dòng với cột `user_id, transaction_date` và lưu CSV.
2. Thử dtype sai (ví dụ `int` cho cột chữ) và đọc lỗi.
3. So sánh kích thước CSV và Parquet của cùng 1000 dòng.

#### H. Hoàn thành bài này

- [ ] Biết projection.
- [ ] Biết dtype override.
- [ ] Biết `nrows`.
- [ ] Biết tạo Parquet output.

#### I. Chuyển sang bài tiếp theo

Dữ liệu đã vào DataFrame; tiếp theo kiểm tra kiểu dữ liệu và chất lượng trước khi làm sạch.

---

<a id="phase-04"></a>
## 5. Phase 4 — Schema inference và data quality

### Mục tiêu phase

- Hiểu semantic types và evidence.
- Đo quality theo 5 chiều.
- Biết giới hạn identifier/schema inference.
- Chạy được profiling và regression tests.

### Kiến thức cần học

- Schema inference không phải magic; nó dựa trên dtype, token, ratio và cardinality.
- Không có semantic type `identifier` trong project; cần loại ID khỏi phân tích thủ công (trừ `_source_row_id` được EDA loại bỏ).
- Quality score là composite, không phải chân lý tuyệt đối.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/schema.py` | `infer_schema`, `infer_column_schema`, `ColumnSchema`, `DatasetSchema` |
| `src/quality.py` | `completeness`, `validity`, `uniqueness`, `consistency`, `timeliness`, `run_quality_checks` |
| `src/profiling.py` | `profile_column`, `profile_dataset` |
| `tests/test_quality.py` | quality tests |
| `tests/test_profiling.py` | profiling tests |

---

<a id="lab-11"></a>
### LAB 11 — Schema inference và semantic types

#### A. Mục tiêu

Đọc được schema và giải thích vì sao một cột thành numeric/boolean/datetime/categorical/text.

#### B. Kiến thức cần hiểu

Project dùng:

- dtype numeric/bool/datetime trước;
- boolean token ratio;
- datetime parse ratio ≥ 0.95;
- numeric conversion ratio ≥ 0.95;
- categorical heuristics dựa unique/cardinality/text length.

Một cột có nhiều invalid strings sẽ **không** bị coi là numeric; đây là chủ ý để tránh mất dữ liệu.

#### C. Source code cần đọc

`src/schema.py`:

1. `_boolean_ratio`
2. `_datetime_ratio`
3. `_numeric_ratio`
4. `_semantic_type`
5. `infer_column_schema`
6. `infer_schema`

Đọc `ColumnSchema.evidence` để thấy lý do.

#### D. Thực hành từng bước

**Bước 1 — DataFrame sạch, đủ kiểu:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_11_schema.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_11_schema.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_11_schema.py
> ```

```python
import pandas as pd
from src.schema import infer_schema

clean = pd.DataFrame({
    'user_id': [1, 2, 3, 4],
    'amount': [10.5, 20.0, 30.0, 40.0],
    'signup_date': ['2026-01-01', '2026-01-02', '2026-01-03', '2026-01-04'],
    'active': [True, False, True, False],
    'country': ['VN', 'US', 'VN', 'US'],
})
schema = infer_schema(clean)
for c in schema.columns:
    print(c.name, c.semantic_type, c.evidence)
```

**Bước 2 — DataFrame lỗi/không đủ rõ:**

```python
dirty = pd.DataFrame({
    'amount': ['10.5', '20.0', 'bad', '40.0', None],
    'signup_date': ['2026-01-01', '2026-01-02', 'bad', '2026-02-01', None],
    'active': ['true', 'false', 'yes', 'no', 'maybe'],
    'country': [' VN ', 'vn', 'US', 'VN', None],
})
for c in infer_schema(dirty).columns:
    print(c.name, c.semantic_type, c.warnings)
```

**Bước 3 — Phân tích ID:**

```python
print(infer_schema(clean).column('user_id').semantic_type)
```

#### E. Expected output

```text
user_id numeric
amount numeric
signup_date datetime
active boolean
country categorical
```

Với DataFrame dirty ở trên (4 giá trị non-null mỗi cột), output thực tế:

```text
amount       text  ('column is only partially numeric; treated as categorical rather than silently coercing invalid values',)
signup_date  text  ()
active       text  ()
country      text  ()
```

Lý do:
- `amount` chỉ có 3/4 giá trị numeric (0.75 < 0.95).
- `signup_date` chỉ có 3/4 giá trị parse được datetime.
- `active` có token `"maybe"` nằm ngoài bộ true/false.
- `country` có cardinality/unique ratio cao so với mẫu nhỏ.

Đây là hành vi đúng: schema không tự biến dữ liệu lỗi thành số. Khi dữ liệu sạch và đủ tỷ lệ, type mới được suy luận mạnh.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_regressions.py -v
.venv312/bin/python -m pytest tests/test_eda.py -v
```

Regression tests xác minh boolean, datetime và partially numeric strings.

#### G. Bài tập

1. Tạo cột có 99% numeric và 1% invalid; xem semantic type.
2. Tạo cột ngày dạng `01/02/2026`; kiểm tra inference.
3. Giải thích vì sao `user_id` numeric vẫn không nên đưa vào correlation/EDA như một measurement.

#### H. Hoàn thành bài này

- [ ] Biết đọc `ColumnSchema`.
- [ ] Biết evidence.
- [ ] Biết ngưỡng 0.95.
- [ ] Biết project không có identifier semantic type.

#### I. Chuyển sang bài tiếp theo

Đã hiểu type; đo chất lượng dữ liệu theo các chiều cụ thể.

---

<a id="lab-12"></a>
### LAB 12 — Năm chiều data quality

#### A. Mục tiêu

Chạy và giải thích completeness, validity, uniqueness, consistency, timeliness.

#### B. Kiến thức cần hiểu

- Completeness: non-null / expected.
- Validity: giá trị hiện diện có đúng format/rule không.
- Uniqueness: distinct values và duplicate rows.
- Consistency: cross-field/domain rule.
- Timeliness: record có nằm trong freshness window không.
- Quality score là trung bình các dimension có số; validity mặc định theo rules job postings nếu không truyền rules.

#### C. Source code cần đọc

`src/quality.py`: `completeness`, `validity`, `uniqueness`, `consistency`, `timeliness`, `run_quality_checks`, `QualityReport`.

#### D. Thực hành từng bước

**Bước 1 — CLI quality:**

```bash
.venv312/bin/python -m src.cli quality > /tmp/quality.json
.venv312/bin/python - <<'PY'
import json
p = json.load(open('/tmp/quality.json'))
print('score', p['quality_score'])
print('completeness', p['completeness']['overall_pct'])
print('validity', p['validity']['overall_pct'])
print('duplicates', p['uniqueness']['duplicate_rows'])
print('duplicate_pct', p['uniqueness']['duplicate_row_pct'])
print('consistency', p['consistency']['overall_pct'])
print('timeliness', p['timeliness'].get('overall_pct'))
PY
```

**Bước 2 — Custom validity rules:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_12_quality.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_12_quality.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_12_quality.py
> ```

```python
import pandas as pd
from src.quality import validity, _NUMERIC_NON_NEGATIVE
df = pd.DataFrame({'salary': [100, -5, 200]})
print(validity(df, {'salary': _NUMERIC_NON_NEGATIVE}))
```

**Bước 3 — Timeliness với reference date cố định:**

```python
import pandas as pd
from datetime import datetime
from src.quality import timeliness
df = pd.DataFrame({'posted_date': ['2026-01-01', '2030-01-01']})
print(timeliness(df, 'posted_date', reference_date=datetime(2026, 12, 12)))
```

#### E. Expected output

Với `data/raw/job_postings.csv` tại thời điểm verdict:

```text
score 76.0
completeness 90.0
validity 100.0
duplicates 1
duplicate_pct 10.0
consistency 100.0
timeliness 0.0
```

`timeliness` và score thay đổi theo ngày chạy/reference date. Future dates **không** được tính là fresh.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_quality.py tests/test_regressions.py -v
```

Regression tests: invalid ISO date, future date, timezone-aware date.

#### G. Bài tập

1. Chạy quality với `reference_date` cố định trong Python.
2. Tạo DataFrame có 1 duplicate và 1 null; dự đoán score.
3. Vì sao validity không tính null vào denominator?

#### H. Hoàn thành bài này

- [ ] Biết 5 dimension.
- [ ] Biết score là composite.
- [ ] Biết validity cần rules.
- [ ] Biết timeliness/future date.

#### I. Chuyển sang bài tiếp theo

Quality đã đo; profiling giúp nhìn phân phối và phát hiện lỗi edge case.

---

<a id="lab-13"></a>
### LAB 13 — Profiling và các regression edge case

#### A. Mục tiêu

Đọc profile dataset/column và hiểu các lỗi đã được sửa.

#### B. Kiến thức cần hiểu

- Profile khác quality: profile mô tả phân phối, quality đánh giá rule.
- Boolean không được xử lý như numeric.
- Datetime phải được nhận diện đúng.
- Invalid values ảnh hưởng inference.
- Anomaly index có thể là string; record phải JSON-safe.

#### C. Source code cần đọc

- `src/profiling.py`: `profile_column`, `profile_dataset`, `profile_to_flat_table`.
- `src/schema.py`: inference.
- `tests/test_profiling.py`.
- `tests/test_regressions.py`.

#### D. Thực hành từng bước

**Bước 1 — CLI profile:**

```bash
.venv312/bin/python -m src.cli profile > /tmp/profile.json
.venv312/bin/python - <<'PY'
import json
p = json.load(open('/tmp/profile.json'))
print('rows', p['row_count'], 'cols', p['column_count'])
print('types', p['semantic_type_counts'])
print('warnings', p['warnings'])
print('salary', p['columns']['salary'])
PY
```

**Bước 2 — Chạy regression probes:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_13_profiling.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_13_profiling.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_13_profiling.py
> ```

```python
import pandas as pd
from src.profiling import profile_column
from src import anomaly

print(profile_column(pd.Series([True, False, True]))['inferred_type'])
print(profile_column(pd.Series(pd.to_datetime(['2026-01-01', '2026-01-02'])))['inferred_type'])
print(profile_column(pd.Series(['1', 'not-number']))['inferred_type'])

df = pd.DataFrame({'salary': [1, 1, 1, 1, 1000]}, index=['a', 'b', 'c', 'd', 'e'])
print(anomaly.detect_anomalies(df, 'salary')['records'])
```

#### E. Expected output

```text
boolean
datetime
categorical/text
[{'row_index': 'e', 'value': 1000, ...}]
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_profiling.py tests/test_regressions.py -v
```

#### G. Bài tập

1. Tạo cột boolean dạng chuỗi `"yes"/"no"`; xem semantic type.
2. Tạo anomaly với index string; kiểm tra JSON.
3. So sánh profile của numeric int và numeric float.

#### H. Hoàn thành bài này

- [ ] Đọc profile.
- [ ] Biết boolean/datetime inference.
- [ ] Biết anomaly string index.
- [ ] Biết warning của partially numeric.

#### I. Chuyển sang bài tiếp theo

Bạn đã có quality/profile; giờ sửa dữ liệu nhưng phải giữ audit trail.

---

<a id="phase-05"></a>
## 6. Phase 5 — Data cleaning

### Mục tiêu phase

- Áp dụng missing, duplicate, conversion, validation, normalization.
- Không mutate DataFrame gốc.
- Giữ lineage `_source_row_id`.
- Hiểu policy `raise/coerce/preserve`.

### Kiến thức cần học

- Cleaning là thay đổi có chủ đích, phải audit.
- Conversion lỗi không được âm thầm null nếu policy không cho phép.
- Validation action có thể report/drop/null.
- Duplicate theo key khác duplicate full row.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/cleaning.py` | `CleaningConfig`, `MissingPolicy`, `DuplicatePolicy`, `ConversionPolicy`, `ValidationRule`, `StringRule`, `clean_dataframe` |
| `src/cleaning.py` | `CleaningReport`, `CleaningResult`, `_Audit` |
| `tests/test_cleaning.py` | 17 tests |

---

<a id="lab-14"></a>
### LAB 14 — Missing values và duplicates

#### A. Mục tiêu

Chạy các missing strategy và duplicate policy, đọc audit.

#### B. Kiến thức cần hiểu

- Missing strategies: `drop_rows`, `drop_column`, `mean`, `median`, `mode`, `constant`, `none`.
- Mean/median chỉ hợp lệ với numeric.
- `duplicates.subset` chọn key; `keep` first/last/false.
- Full-row duplicate có thể dùng `duplicates` với `subset: null` và keep first.

#### C. Source code cần đọc

`clean_dataframe` thứ tự:

```text
attach _source_row_id
→ normalize strings
→ convert columns
→ missing policies
→ validations
→ duplicates
→ report
```

Đọc `_apply_missing`, `_fill_series`, `_apply_duplicates`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_14_cleaning_missing_duplicates.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_14_cleaning_missing_duplicates.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_14_cleaning_missing_duplicates.py
> ```

```python
import pandas as pd
from src.cleaning import clean_dataframe

df = pd.DataFrame({
    'id': [1, 2, 2, 4, None],
    'amount': [10.0, None, 30.0, -5.0, 50.0],
    'country': [' VN ', 'vn', 'VN', 'US', None],
})
config = {
    'missing': {'amount': 'median', 'country': {'strategy': 'constant', 'value': 'unknown'}},
    'duplicates': {'subset': ['id'], 'keep': 'first'},
}
result = clean_dataframe(df, config)
print(result.data)
print(result.report.to_dict())
```

#### E. Expected output

- row 2 duplicate `id=2` bị bỏ khỏi output.
- `amount` null được fill median.
- `country` null được fill `"unknown"`.
- output có `_source_row_id`.
- report có `duplicates.removed=1` và `removed_row_ids` chứa ID nguồn.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_cleaning.py -v -k 'missing or duplicate or input_is_not_mutated'
```

#### G. Bài tập

1. Đổi keep thành last; so sánh removed row.
2. Dùng `drop_rows` cho cột id; xem report.
3. Dùng `drop_columns_missing_above=0.2`; xem cột bị bỏ.

#### H. Hoàn thành bài này

- [ ] Biết strategy missing.
- [ ] Biết duplicate subset/keep.
- [ ] Biết output có source ID.
- [ ] Biết input không bị mutate.

#### I. Chuyển sang bài tiếp theo

Missing/duplicate đã xử lý; tiếp theo conversion và validation.

---

<a id="lab-15"></a>
### LAB 15 — Conversion, validation và normalization

#### A. Mục tiêu

Chuyển kiểu an toàn, validate range/category/regex/not-null, normalize string.

#### B. Kiến thức cần hiểu

- Conversion targets: `integer`, `float`, `string`, `boolean`, `datetime`, `category`.
- Error policies: `raise` (fail), `coerce` (null + audit), `preserve` (giữ original + audit).
- Validation kinds: `numeric`, `datetime`, `category`, `range`, `regex`, `not_null`.
- Actions: `report`, `drop`, `null`.
- Regex validation dùng fullmatch; config là trusted.

#### C. Source code cần đọc

`src/cleaning.py`: `_conversion_mask`, `_convert_columns`, `_validation_mask`, `_apply_validations`, `_normalize_strings`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_15_cleaning_conversion_validation.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_15_cleaning_conversion_validation.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_15_cleaning_conversion_validation.py
> ```

```python
import pandas as pd
from src.cleaning import clean_dataframe

df = pd.DataFrame({
    'amount': ['10.5', 'bad', '30.0'],
    'when': ['2026-01-01', 'not-a-date', '2026-02-01'],
    'flag': ['yes', 'no', 'maybe'],
    'country': [' VN ', 'vn', 'US'],
})

config = {
    'conversions': {
        'amount': {'target': 'float', 'errors': 'coerce'},
        'when': {'target': 'datetime', 'errors': 'coerce'},
        'flag': {'target': 'boolean', 'errors': 'preserve'},
    },
    'validations': [
        {'column': 'amount', 'kind': 'range', 'min': 0, 'max': 100, 'action': 'report'}
    ],
    'normalize_strings': {'country': {'strip': True, 'case': 'lower'}},
}
result = clean_dataframe(df, config)
print(result.data)
print(result.report.conversions)
print(result.report.validations)
```

#### E. Expected output

- `amount` có 1 null sau coerce; conversion report `failed=1`.
- `when` có 1 NaT.
- `flag` giữ `"maybe"` nhưng cột object; report failed=1.
- validation report `invalid_count=0` nếu amount bad đã null (null không tính range invalid).
- country thành `vn/vn/us`.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_cleaning.py -v
```

Tests: raise/coerce/preserve, boolean/datetime, validation actions, normalization.

#### G. Bài tập

1. Đổi `errors='raise'` cho amount; xem exception.
2. Thêm validation `category` cho country với allowed list.
3. Thêm regex cho mã `^[A-Z]{2}[0-9]{2}$`.

#### H. Hoàn thành bài này

- [ ] Biết ba error policies.
- [ ] Biết validation action.
- [ ] Biết normalize string.
- [ ] Biết conversion failure được audit.

#### I. Chuyển sang bài tiếp theo

Ghép tất cả vào config JSON và chạy CLI, kiểm tra audit + Parquet.

---

<a id="lab-16"></a>
### LAB 16 — Cleaning config, CLI và audit trail

#### A. Mục tiêu

Dùng file JSON và CLI thực tế, tạo cleaned Parquet, đọc audit.

#### B. Kiến thức cần hiểu

- CLI `clean` đọc config JSON bằng `read_json`, gọi `clean_dataframe`, in payload, tùy chọn ghi output.
- Output có thêm `_source_row_id`.
- `report.to_dict()` là audit; config được lưu trong report.

#### C. Source code cần đọc

- `src/cli.py` → `cmd_clean`.
- `src/cleaning.py` → `clean_dataframe`, `CleaningResult.to_dict`.
- `tests/test_cleaning.py`.

#### D. Thực hành từng bước

**Bước 1 — Tạo config:**

```bash
cat > /tmp/clean_transactions.json <<'JSON'
{
  "conversions": {
    "transaction_date": {"target": "datetime", "errors": "coerce"}
  },
  "validations": [
    {"column": "transaction_amount", "kind": "range", "min": 0, "max": 100000, "action": "report"}
  ],
  "duplicates": {"subset": ["user_id"], "keep": "first"}
}
JSON
```

**Bước 2 — Chạy clean và ghi Parquet:**

```bash
mkdir -p outputs/learning
.venv312/bin/python -m src.cli clean \
  --input data/synthetic/transactions.csv \
  --config /tmp/clean_transactions.json \
  --output outputs/learning/cleaned_transactions.parquet
```

**Bước 3 — Đọc output JSON và Parquet:**

```bash
.venv312/bin/python - <<'PY'
from src.optimization import read_parquet
df = read_parquet('outputs/learning/cleaned_transactions.parquet')
print(df.shape)
print(df.dtypes)
print(df.head(2).to_string(index=False))
PY
```

#### E. Expected output

Với `transactions.csv` hiện tại:

```text
rows: 2069 -> 2069
conversions: transaction_date datetime, 2069 succeeded, 0 failed
duplicates: 0
validation invalid_count: 0
output: .../outputs/learning/cleaned_transactions.parquet
Parquet shape: (2069, 9)
```

Cột thêm là `_source_row_id`. Nếu file synthetic thay đổi, số dòng có thể khác.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_cleaning.py tests/test_cli.py -v
```

`test_cli_ingest_and_clean` kiểm tra CLI clean.

#### G. Bài tập

1. Tạo config với missing median trên một cột numeric bị null; chạy.
2. Chạy `--output` CSV thay Parquet; so sánh schema.
3. Sửa config có key sai; xem `CleaningConfigError`.

#### H. Hoàn thành bài này

- [ ] Biết config JSON.
- [ ] Biết CLI clean.
- [ ] Biết output Parquet.
- [ ] Biết audit report.

#### I. Chuyển sang bài tiếp theo

Dữ liệu đã sạch; bắt đầu filter, group, join, reshape và tạo cột mới.

---

<a id="phase-06"></a>
## 7. Phase 6 — Data transformation

### Mục tiêu phase

- Thành thạo các thao tác DataFrame dùng chung.
- Hiểu cardinality khi join.
- Biết pivot/melt/derived và giới hạn an toàn.

### Kiến thức cần học

- Transformation là hàm thuần: input DataFrame → output DataFrame, không mutate.
- Join có thể nhân dòng nếu key không unique.
- Pivot cần key unique hoặc `aggfunc`.
- Derived columns không dùng `eval`; dùng operation registry.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/transforms.py` | `select_columns`, `filter_rows`, `sort_rows`, `groupby_aggregate` |
| `src/transforms.py` | `merge_frames`, `pivot_frame`, `melt_frame`, `apply_derived_columns` |
| `tests/test_transforms.py` | 11 tests |

---

<a id="lab-17"></a>
### LAB 17 — Select, filter, sort

#### A. Mục tiêu

Chọn cột, lọc điều kiện có kiểu, sắp xếp.

#### B. Kiến thức cần hiểu

- Filter dùng `FilterSpec` với op được allow-list, không nhận arbitrary expression.
- `filter_rows` AND mặc định.
- `sort_rows` trả copy.

#### C. Source code cần đọc

`FilterSpec.from_dict`, `select_columns`, `filter_rows`, `_filter_mask`, `sort_rows`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_17_filter_select.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_17_filter_select.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_17_filter_select.py
> ```

```python
import pandas as pd
from src.transforms import select_columns, filter_rows, sort_rows

df = pd.DataFrame({
    'user_id': [1, 2, 3, 4],
    'country': ['VN', 'US', 'VN', 'UK'],
    'amount': [10.0, 20.0, 30.0, 40.0],
})
selected = select_columns(df, ['country', 'amount'])
filtered = filter_rows(df, [
    {'column': 'amount', 'op': 'gte', 'value': 20},
    {'column': 'country', 'op': 'in', 'value': ['US', 'UK']},
])
ordered = sort_rows(df, 'amount', ascending=False)
print(selected.shape, filtered.to_dict('records'), ordered['amount'].tolist())
```

#### E. Expected output

```text
(4, 2)
[{'user_id': 2, 'country': 'US', 'amount': 20.0}, {'user_id': 4, 'country': 'UK', 'amount': 40.0}]
[40.0, 30.0, 20.0, 10.0]
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_transforms.py -v -k 'select or filter or sort'
```

#### G. Bài tập

1. Dùng `between` và `contains`.
2. Thử op không được hỗ trợ; xem `TransformError`.
3. Viết SQL tương đương `SELECT country, amount FROM ... WHERE amount >= 20`.

#### H. Hoàn thành bài này

- [ ] Biết filter spec.
- [ ] Biết select/sort không mutate.
- [ ] Biết SQL tương đương.

#### I. Chuyển sang bài tiếp theo

Filter/select là cơ bản; tiếp theo group và join.

---

<a id="lab-18"></a>
### LAB 18 — GroupBy, aggregation và merge

#### A. Mục tiêu

Tính aggregate theo nhóm và join bảng đúng cardinality.

#### B. Kiến thức cần hiểu

- GroupBy không giữ số dòng gốc.
- Multiple aggregations tạo cột dạng `column_agg`.
- Merge có thể fan-out; `validate` phát hiện sai quan hệ.
- `left` giữ tất cả bên trái.

#### C. Source code cần đọc

`groupby_aggregate`, `merge_frames`, `ALLOWED_AGGREGATIONS`, `ALLOWED_JOINS`, `ALLOWED_VALIDATE`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_18_groupby_merge.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_18_groupby_merge.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_18_groupby_merge.py
> ```

```python
import pandas as pd
from src.transforms import groupby_aggregate, merge_frames

df = pd.DataFrame({
    'id': [1, 2, 3, 4],
    'country': ['VN', 'VN', 'US', 'US'],
    'amount': [10.0, 20.0, 30.0, 40.0],
})
agg = groupby_aggregate(df, 'country', {'amount': ['sum', 'mean']})
print(agg)

left = pd.DataFrame({'id': [1, 2, 3], 'country': ['VN', 'VN', 'US']})
right = pd.DataFrame({'id': [1, 2], 'amount': [10.0, 20.0]})
print(merge_frames(left, right, on='id', how='left'))
```

#### E. Expected output

```text
country  amount_sum  amount_mean
US       70.0        35.0
VN       30.0        15.0
```

Left join trả 3 dòng; user 3 có amount NaN.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_transforms.py -v -k 'groupby or merge or cross'
```

`test_merge_and_cardinality_validation` xác minh lỗi one-to-one khi key bên phải duplicate.

#### G. Bài tập

1. Tạo right duplicate key, đặt `validate='one_to_one'`, xem lỗi.
2. Dùng `many_to_one` khi phù hợp.
3. Viết SQL `LEFT JOIN` tương đương.

#### H. Hoàn thành bài này

- [ ] Biết groupby flatten.
- [ ] Biết cardinality.
- [ ] Biết left join giữ unmatched.
- [ ] Biết SQL tương đương.

#### I. Chuyển sang bài tiếp theo

Group/join đã xong; reshape và tạo cột dẫn xuất.

---

<a id="lab-19"></a>
### LAB 19 — Pivot, melt và derived columns

#### A. Mục tiêu

Chuyển wide ↔ long và tạo cột tính toán an toàn.

#### B. Kiến thức cần hiểu

- `pivot_frame` không `aggfunc` yêu cầu key unique; duplicate key phải dùng `aggfunc`.
- `melt_frame` biến cột thành dòng.
- `apply_derived_columns` dùng operation registry, không `eval`.
- Chia cho 0 tạo non-finite → null + warning.

#### C. Source code cần đọc

`pivot_frame`, `melt_frame`, `DerivedSpec`, `apply_derived_columns`, `ALLOWED_DERIVED_OPS`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_19_reshape_derived.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_19_reshape_derived.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_19_reshape_derived.py
> ```

```python
import pandas as pd
from src.transforms import pivot_frame, melt_frame, apply_derived_columns

df = pd.DataFrame({
    'id': [1, 1, 2],
    'country': ['VN', 'US', 'VN'],
    'amount': [10.0, 20.0, 30.0],
})
pivoted = pivot_frame(df, index='id', columns='country', values='amount', aggfunc='sum')
long = melt_frame(df, id_vars=['id'], value_vars=['amount'])
derived, report = apply_derived_columns(df, [
    {'name': 'double', 'operation': 'multiply', 'left': 'amount', 'right': 2},
    {'name': 'ratio', 'operation': 'divide', 'left': 'amount', 'right': 0},
])
print(pivoted)
print(long.shape)
print(derived[['amount', 'double', 'ratio']])
print(report)
```

#### E. Expected output

```text
pivoted columns: id, amount_US, amount_VN
long shape: (3, 3)
ratio all null, report warning about non-finite result
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_transforms.py -v -k 'pivot or melt or derived'
```

#### G. Bài tập

1. Dùng `pivot_frame` không aggfunc với duplicate key; xem lỗi.
2. Tạo derived `log_amount` bằng `log1p`.
3. Viết code tương đương pivot bằng `groupby().unstack()` để hiểu bên dưới.

#### H. Hoàn thành bài này

- [ ] Biết pivot/pivot_table.
- [ ] Biết melt.
- [ ] Biết derived an toàn.
- [ ] Biết xử lý divide by zero.

#### I. Chuyển sang bài tiếp theo

Bạn đã reshape; giờ tạo feature phục vụ phân tích/model.

---

<a id="phase-07"></a>
## 8. Phase 7 — Feature engineering

### Mục tiêu phase

- Tạo datetime, numeric, categorical, frequency, group features.
- Dùng `FeatureConfig`.
- Hiểu leakage và giữ dữ liệu gốc.

### Kiến thức cần học

- Feature engineering không được thay đổi dataset gốc nếu chỉ tạo feature.
- One-hot có cardinality guard.
- Group aggregate dùng `transform` để giữ số dòng.
- Leakage xảy ra khi feature dùng thông tin tương lai/target.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/features.py` | `add_datetime_features`, `add_numeric_transform`, `encode_categorical` |
| `src/features.py` | `add_frequency_encoding`, `add_group_aggregate_feature` |
| `src/features.py` | `FeatureConfig`, `apply_feature_config` |
| `tests/test_features.py` | 8 tests |

---

<a id="lab-20"></a>
### LAB 20 — Datetime và numeric features

#### A. Mục tiêu

Tạo year/month/weekend, log/sqrt/zscore/minmax/bin/rank.

#### B. Kiến thức cần hiểu

- Datetime parse lỗi phải raise, không âm thầm NaT.
- log1p/sqrt cần non-negative; giá trị âm thành NaN + warning.
- z-score/minmax có edge case constant.
- Tên output mặc định `column_method`.

#### C. Source code cần đọc

`add_datetime_features`, `add_numeric_transform`, `ALLOWED_DATETIME_PARTS`, `ALLOWED_NUMERIC_TRANSFORMS`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_20_features_datetime_numeric.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_20_features_datetime_numeric.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_20_features_datetime_numeric.py
> ```

```python
import pandas as pd
from src.features import add_datetime_features, add_numeric_transform

df = pd.DataFrame({
    'signup_date': ['2026-01-03', '2026-01-04'],
    'amount': [10.0, 20.0],
})
with_dt = add_datetime_features(df, 'signup_date', ['year', 'month', 'is_weekend'])
with_log, warning = add_numeric_transform(with_dt, 'amount', 'log1p')
print(with_log)
print('warning=', warning)
```

#### E. Expected output

Cột mới: `signup_date_year`, `signup_date_month`, `signup_date_is_weekend`, `amount_log1p`. `df` gốc vẫn không đổi.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_features.py -v -k 'datetime or numeric'
```

#### G. Bài tập

1. Dùng `zscore` và giải thích mean ≈ 0.
2. Dùng `bin` với `bins=3`.
3. Thử log trên cột âm; xem warning.

#### H. Hoàn thành bài này

- [ ] Biết datetime parts.
- [ ] Biết numeric methods.
- [ ] Biết warning non-negative.
- [ ] Biết kết quả không mutate.

#### I. Chuyển sang bài tiếp theo

Numeric/datetime đã có; thêm categorical và group features.

---

<a id="lab-21"></a>
### LAB 21 — Categorical features, group features và leakage

#### A. Mục tiêu

One-hot, frequency, group aggregate và dùng config tổng hợp.

#### B. Kiến thức cần hiểu

- One-hot làm tăng số cột; guard `max_categories`.
- Frequency encoding dùng tỷ lệ/count.
- Group aggregate broadcast theo nhóm.
- Không dùng target/future để tạo feature.
- `apply_feature_config` tính group aggregates trước one-hot/drop.

#### C. Source code cần đọc

`encode_categorical`, `add_frequency_encoding`, `add_group_aggregate_feature`, `FeatureConfig.from_dict`, `apply_feature_config`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_21_features_categorical.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_21_features_categorical.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_21_features_categorical.py
> ```

```python
import pandas as pd
from src.features import apply_feature_config

df = pd.DataFrame({
    'country': ['VN', 'VN', 'US'],
    'channel': ['organic', 'paid', 'organic'],
    'amount': [10.0, 20.0, 30.0],
})
config = {
    'one_hot': ['country'],
    'frequency': ['channel'],
    'group_aggregates': [
        {'keys': ['country'], 'value': 'amount', 'aggregation': 'mean', 'output': 'country_mean'}
    ],
}
out, report = apply_feature_config(df, config)
print(out.columns.tolist())
print(out)
print(report)
```

#### E. Expected output

Cột gồm `country_VN`, `country_US`, `channel_frequency`, `country_mean`; group aggregate tính trước khi country bị one-hot/drop.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_features.py -v
```

#### G. Bài tập

1. Đặt `max_categories=1`; xem lỗi.
2. Thêm `drop_original=['country']`; kiểm tra group feature vẫn đúng.
3. Giải thích leakage nếu dùng `retained_day30` để dự đoán chính nó.

#### H. Hoàn thành bài này

- [ ] Biết one-hot guard.
- [ ] Biết frequency.
- [ ] Biết group feature.
- [ ] Biết leakage.

#### I. Chuyển sang bài tiếp theo

Feature có thể làm DataFrame rất lớn; học memory optimization trước khi scale.

---

<a id="phase-08"></a>
## 9. Phase 8 — Memory optimization và large data

### Mục tiêu phase

- Đo memory bằng `memory_usage(deep=True)`.
- Downcast int/float, category hóa.
- Chunk CSV và incremental aggregation.
- Benchmark có số liệu thực.

### Kiến thức cần học

- Object strings thường tốn RAM nhất.
- Categorical chỉ có lợi khi cardinality thấp.
- Float32 có thể mất precision; phải kiểm tra tolerance.
- Chunking chỉ streaming nếu không concat toàn bộ chunk.
- Benchmark phụ thuộc máy; không tuyên bố universal.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/optimization.py` | `memory_report`, `optimize_dataframe`, `iter_csv_chunks`, `chunked_aggregate` |
| `src/optimization.py` | `write_parquet`, `read_parquet` |
| `scripts/generate_benchmark_data.py` | `generate_benchmark_csv`, `ensure_benchmark_file` |
| `scripts/benchmark_pipeline.py` | `run_benchmarks` |
| `tests/test_optimization.py` | 8 tests |

---

<a id="lab-22"></a>
### LAB 22 — Memory profiling và downcasting

#### A. Mục tiêu

Đo memory trước/sau và giải thích action.

#### B. Kiến thức cần hiểu

- `memory_usage(deep=True)` tính object memory thật.
- Integer downcast chọn int8/16/32/64 theo min/max.
- Float downcast chỉ khi allclose trong tolerance.
- Category chỉ áp dụng nếu giảm memory.

#### C. Source code cần đọc

`memory_report`, `_downcast_integer`, `_downcast_float`, `_to_category`, `optimize_dataframe`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_22_memory.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_22_memory.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_22_memory.py
> ```

```python
import pandas as pd
import numpy as np
from src.optimization import optimize_dataframe, memory_report

df = pd.DataFrame({
    'id': np.array([1, 2, 3, 4], dtype='int64'),
    'amount': np.array([1.5, 2.5, 3.5, 4.5], dtype='float64'),
    'country': ['VN', 'US', 'VN', 'UK'] * 100,
})
before = memory_report(df)
result = optimize_dataframe(df)
print(before['total_mb'], result.report['after']['total_mb'])
print(result.data.dtypes)
print(result.report['actions'])
```

#### E. Expected output

- `id` → int8.
- `amount` → float32 (nếu tolerance 1e-6).
- `country` → category nếu cardinality thấp.
- memory giảm; con số phụ thuộc dữ liệu/máy.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_optimization.py -v -k 'memory or downcast or category'
```

#### G. Bài tập

1. Dùng `float_tolerance=1e-12`; xem float64 được giữ.
2. Tạo cột category cardinality cao; xem không encode.
3. In `per_column`.

#### H. Hoàn thành bài này

- [ ] Biết deep memory.
- [ ] Biết downcast.
- [ ] Biết category trade-off.
- [ ] Biết precision guard.

#### I. Chuyển sang bài tiếp theo

Đã giảm memory; chunking cho dữ liệu không vừa RAM.

---

<a id="lab-23"></a>
### LAB 23 — Chunked processing và Parquet

#### A. Mục tiêu

Tính aggregate theo chunk mà không concat toàn bộ dữ liệu.

#### B. Kiến thức cần hiểu

- `iter_csv_chunks` trả iterator.
- `chunked_aggregate` giữ accumulator theo group.
- Hỗ trợ sum/count/min/max/mean; mean cần sum+count.
- `dropna=False` được dùng để giữ null group key.

#### C. Source code cần đọc

`iter_csv_chunks`, `chunked_aggregate`, `_parse_aggregations`, `write_parquet`, `read_parquet`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_23_chunking.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_23_chunking.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_23_chunking.py
> ```

```python
from src.optimization import chunked_aggregate, write_parquet, read_parquet
import pandas as pd

# Dùng CSV synthetic có sẵn
result = chunked_aggregate(
    'data/synthetic/transactions.csv',
    by=['acquisition_channel'],
    aggregations={'transaction_amount': ['sum', 'mean'], 'revenue': 'sum'},
    chunk_size=1000,
)
print(result['report'])
print(result['data'].head())
write_parquet(result['data'], 'outputs/learning/channel_agg.parquet', compression='zstd')
print(read_parquet('outputs/learning/channel_agg.parquet').shape)
```

#### E. Expected output

`rows_processed=2069`, `chunks=3` với chunk 1000, groups=5 (5 channel), output 5 dòng. Report có `duration_ms`, `rows_processed`, `groups`.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_optimization.py -v -k 'chunked or parquet'
```

Test `test_chunked_aggregate_matches_groupby` so sánh với groupby full.

#### G. Bài tập

1. Chunk size 200; xem chunks tăng.
2. Thêm `count` và `min/max`.
3. So sánh kết quả với `groupby(dropna=False)`.

#### H. Hoàn thành bài này

- [ ] Biết chunk iterator.
- [ ] Biết incremental aggregate.
- [ ] Biết Parquet.
- [ ] Biết null group semantics.

#### I. Chuyển sang bài tiếp theo

Đo hiệu năng bằng benchmark thay vì đoán.

---

<a id="lab-24"></a>
### LAB 24 — Benchmark có đo lường

#### A. Mục tiêu

Chạy benchmark, đọc baseline/optimized/memory và hiểu giới hạn.

#### B. Kiến thức cần hiểu

- Benchmark sinh dữ liệu synthetic bằng seed.
- Baseline load full, optimized load dtype + optimize.
- DataFrame memory khác process RSS.
- Thời gian phụ thuộc cache/máy; không assert tốc độ trong unit test.

#### C. Source code cần đọc

`scripts/generate_benchmark_data.py`, `scripts/benchmark_pipeline.py`, `examples/memory_benchmark.py`, `src/cli.py` → `cmd_benchmark`.

#### D. Thực hành từng bước

**Bước 1 — Chạy benchmark nhỏ:**

```bash
.venv312/bin/python -m src.cli benchmark --rows 10000 \
  --output-dir outputs/learning/benchmark
```

**Bước 2 — Đọc JSON/Markdown:**

```bash
cat outputs/learning/benchmark/benchmark_results.md
```

**Bước 3 — Chạy bản lớn khi đủ tài nguyên:**

```bash
.venv312/bin/python -m src.cli benchmark --rows 100000 1000000
```

#### E. Expected output

Kết quả 10.000 dòng đã đo trên máy này (chỉ minh họa):

```text
Python 3.12.16 | Pandas 2.2.2 | NumPy 1.26.4
10,000 rows
Baseline: 0.0196 s, 3.59 MB DataFrame
Optimized: 0.0437 s, 0.75 MB, saved 46.65%
Chunked aggregate: 16.3 ms, 30 groups
```

README ghi kết quả 100K/1M: memory giảm khoảng 46.9%/46.8%; optimized load chậm hơn vì conversion. Không tuyên bố nhanh hơn.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_optimization.py -v
```

Benchmark không nằm trong unit test vì phụ thuộc máy; script ghi measurements.

#### G. Bài tập

1. Chạy 100K; ghi file size/memory.
2. Thử category với cột `notes` cardinality cao; giải thích không có lợi.
3. So sánh process RSS với DataFrame memory.

#### H. Hoàn thành bài này

- [ ] Biết chạy benchmark.
- [ ] Biết đọc memory/time.
- [ ] Biết caveat.
- [ ] Không claim speedup không có đo.

#### I. Chuyển sang bài tiếp theo

Dữ liệu đã tối ưu; bắt đầu suy luận thống kê đúng cách.

---
# PHẦN 3 — THỐNG KÊ, AUTO-EDA, VISUALIZATION VÀ REPORTING

<a id="phase-09"></a>
## 10. Phase 9 — Statistics

### Mục tiêu phase

- Dùng đúng statistical test cho câu hỏi.
- Phân biệt estimate, uncertainty, effect size và p-value.
- Đọc assumption/limitation.
- Không kết luận nhân quả từ dữ liệu quan sát.

### Kiến thức cần học

- Descriptive statistics vs inferential statistics.
- Null hypothesis, alternative hypothesis, alpha, p-value.
- Confidence interval và effect size.
- Test chọn theo thiết kế: one-sample, independent, paired, ANOVA, chi-square.
- SciPy cung cấp test distribution; Statsmodels cung cấp OLS và multiple-testing correction.

### Source code cần đọc

| File | Symbol | Vai trò |
|---|---|---|
| `src/statistics.py` | `descriptive_stats`, `distribution_summary`, `normality_test` | Mô tả phân phối |
| `src/statistics.py` | `correlation`, `pairwise_correlations`, `correlation_matrix` | Tương quan |
| `src/statistics.py` | `confidence_interval_mean`, `confidence_interval_proportion` | Uncertainty |
| `src/statistics.py` | `two_sample_ttest`, `one_sample_ttest`, `paired_ttest` | T-test |
| `src/statistics.py` | `one_way_anova`, `kruskal_wallis_test`, `chi_square_test` | So sánh nhóm/categorical |
| `src/statistics.py` | `two_proportion_ztest`, `adjust_pvalues`, `linear_regression` | A/B, correction, OLS |
| `src/anomaly.py` | `iqr_anomalies`, `zscore_anomalies`, `detect_anomalies` | Outlier |

---

<a id="lab-25"></a>
### LAB 25 — Descriptive statistics và distribution

#### A. Mục tiêu

Tính và diễn giải central tendency, spread, shape, percentile, histogram, normality.

#### B. Kiến thức cần hiểu

- Mean nhạy cảm outlier; median robust hơn.
- Variance mẫu dùng `ddof=1`.
- Skewness/kurtosis cần đủ mẫu và không constant.
- Normality test chỉ là evidence, không chứng minh phân phối chuẩn.
- Với mẫu lớn, normality test có thể reject deviation nhỏ.

#### C. Source code cần đọc

`descriptive_stats`, `distribution_summary`, `normality_test`, helper `_clean_numeric`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_25_descriptive.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_25_descriptive.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_25_descriptive.py
> ```

```python
import pandas as pd
from src.statistics import descriptive_stats, distribution_summary, normality_test

s = pd.Series([1, 2, 3, 4, 100])
print(descriptive_stats(s))
print(distribution_summary(pd.Series(range(20)), bins=10))
print(normality_test(pd.Series(range(20))))
```

**Quan sát:** mean bị kéo bởi 100; median gần 3; distribution lệch phải.

#### E. Expected output

```text
n=5, mean=22.0, median=3.0, std=43.62,
skew≈2.232, kurtosis≈4.987
```

`distribution_summary` trả histogram bins/counts, quantiles, descriptive và normality. `normality_test` với 20 quan sát dùng Shapiro-Wilk.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_statistics.py tests/test_statistics_extended.py -v
```

Tests: `test_descriptive_stats_basic`, `test_distribution_and_normality`, constant sample.

#### G. Bài tập

1. Thêm outlier 1.000.000; xem mean/median/std.
2. So sánh sample variance với population variance.
3. Chạy normality test trên constant series; giải thích `defined=False`.

#### H. Hoàn thành bài này

- [ ] Biết mean/median/mode.
- [ ] Biết variance/std.
- [ ] Biết percentile/skew/kurtosis.
- [ ] Biết normality limitation.

#### I. Chuyển sang bài tiếp theo

Mô tả một biến xong; xem quan hệ giữa hai biến và outlier.

---

<a id="lab-26"></a>
### LAB 26 — Correlation và outlier detection

#### A. Mục tiêu

Tính Pearson/Spearman, correlation matrix; phát hiện outlier IQR/z-score.

#### B. Kiến thức cần hiểu

- Pearson đo linear; Spearman đo monotonic.
- Correlation không phải causation.
- Constant variable → undefined, không crash.
- IQR robust với skew; z-score giả định phân phối xấp xỉ normal.
- Outlier record phải audit được và JSON-safe.

#### C. Source code cần đọc

`correlation`, `correlation_matrix`, `pairwise_correlations`, `anomaly.iqr_anomalies`, `zscore_anomalies`, `detect_anomalies`, `detect_multicolumn_anomalies`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_26_correlation_outliers.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_26_correlation_outliers.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_26_correlation_outliers.py
> ```

```python
import pandas as pd
from src.statistics import correlation, correlation_matrix
from src.anomaly import detect_anomalies, detect_multicolumn_anomalies

df = pd.DataFrame({
    'x': [1, 2, 3, 4, 5],
    'y': [2, 4, 6, 8, 10],
    'z': [10, 8, 6, 4, 2],
})
print(correlation(df.x, df.y))
print(correlation_matrix(df))
outlier_df = pd.DataFrame({'salary': [50000, 51000, 49000, 50500, 49500, 9000000]})
print(detect_anomalies(outlier_df, 'salary'))
print(detect_multicolumn_anomalies(outlier_df, ['salary']))
```

#### E. Expected output

```text
Pearson x/y: r=1.0, p=0.0
x/z: r=-1.0
salary: rows_flagged=1; records include row_index, value, method, reason
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_anomaly.py tests/test_statistics_extended.py -v
```

Tests: perfect correlation, constant correlation undefined, IQR/z-score, string index JSON-safe.

#### G. Bài tập

1. Thêm outlier và so sánh Pearson/Spearman.
2. Tạo cột constant; xem correlation result.
3. Đổi `iqr_k=3.0`; xem số outlier.

#### H. Hoàn thành bài này

- [ ] Biết Pearson/Spearman.
- [ ] Biết matrix.
- [ ] Biết IQR/z-score.
- [ ] Biết record audit.

#### I. Chuyển sang bài tiếp theo

Đã biết association; học suy luận với hypothesis testing.

---

<a id="lab-27"></a>
### LAB 27 — Hypothesis testing, CI và effect size

#### A. Mục tiêu

Hiểu và chạy confidence interval, p-value, effect size, multiple testing.

#### B. Kiến thức cần hiểu

- Null hypothesis thường là không có khác biệt/không association.
- p-value là xác suất dữ liệu quan sát hoặc cực đoan hơn **nếu null đúng**; không phải xác suất null đúng.
- CI cho uncertainty của estimate.
- Effect size cho magnitude; p-value nhỏ không đồng nghĩa effect lớn.
- Multiple testing làm tăng false positive; dùng Holm/Bonferroni/FDR.

#### C. Source code cần đọc

`confidence_interval_mean`, `confidence_interval_proportion`, `effect_size_cohens_d`, `effect_size_hedges_g`, `adjust_pvalues`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_27_hypothesis.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_27_hypothesis.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_27_hypothesis.py
> ```

```python
import pandas as pd
from src.statistics import (
    confidence_interval_mean,
    confidence_interval_proportion,
    effect_size_cohens_d,
    adjust_pvalues,
)

print(confidence_interval_mean(pd.Series([10, 12, 11, 13, 9, 10, 14])))
print(confidence_interval_proportion(60, 100))
print(effect_size_cohens_d(pd.Series([1,2,3]), pd.Series([4,5,6])))
print(adjust_pvalues([0.01, 0.04, 0.03], method='holm'))
```

#### E. Expected output

- CI chứa mean.
- Proportion CI là Wilson interval.
- Cohen's d khoảng 2.6–3.0 tùy pooled variance; magnitude large.
- Holm adjusted p-values không nhỏ hơn raw.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_statistics_extended.py -v -k 'confidence or effect or adjust'
```

#### G. Bài tập

1. So sánh CI 90% và 95%.
2. Tạo hai nhóm gần nhau; xem effect size nhỏ.
3. Thử `adjust_pvalues` với p không hợp lệ.

#### H. Hoàn thành bài này

- [ ] Biết CI.
- [ ] Biết p-value.
- [ ] Biết effect size.
- [ ] Biết multiple correction.

#### I. Chuyển sang bài tiếp theo

Áp dụng vào t-test, ANOVA và chi-square.

---

<a id="lab-28"></a>
### LAB 28 — T-test, ANOVA và chi-square

#### A. Mục tiêu

Chọn đúng test và đọc output/assumption.

#### B. Kiến thức cần hiểu

| Thiết kế | Test |
|---|---|
| Một mean vs giá trị | one-sample t-test |
| Hai nhóm độc lập | Welch/Student t-test |
| Hai measurement trên cùng đơn vị | paired t-test |
| 3+ nhóm mean | one-way ANOVA |
| Non-parametric 3+ nhóm | Kruskal-Wallis |
| Hai categorical | chi-square + Cramér's V |

#### C. Source code cần đọc

`one_sample_ttest`, `two_sample_ttest`, `paired_ttest`, `one_way_anova`, `anova_by_group`, `kruskal_wallis_test`, `chi_square_test`, `chi_square_association`, `two_proportion_ztest`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_28_statistics_tests.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_28_statistics_tests.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_28_statistics_tests.py
> ```

```python
import pandas as pd
from src.statistics import (
    one_sample_ttest, two_sample_ttest, paired_ttest,
    anova_by_group, kruskal_wallis_test, chi_square_test,
)

print(one_sample_ttest(pd.Series([1,2,3,4,5,6]), popmean=3)['p_value'])
print(two_sample_ttest(pd.Series([1,2,3]), pd.Series([4,5,6]))['p_value'])
print(paired_ttest(pd.Series([1,2,3]), pd.Series([2,4,6]))['p_value'])
df = pd.DataFrame({'value':[1,2,3,4,5,6], 'group':['a','a','a','b','b','b']})
print(anova_by_group(df, 'value', 'group')['p_value'])
print(kruskal_wallis_test([pd.Series([1,2,3]), pd.Series([4,5,6])])['p_value'])
print(chi_square_test(pd.DataFrame([[10,20],[30,40]]))['p_value'])
```

#### E. Expected output

```text
one-sample p≈0.5416
two-sample p≈0.0213
paired p≈0.0742 (với 3 cặp, không đủ evidence)
ANOVA p≈0.0213
Kruskal p≈0.0495
chi-square p≈0.5040
```

Giá trị có thể khác nếu scipy version khác rất nhẹ; đây là output môi trường đã pin.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_statistics_extended.py tests/test_statistics.py -v
```

#### G. Bài tập

1. Tạo 3 nhóm có mean khác rõ; chạy ANOVA.
2. Dùng dữ liệu paired sai độ dài; xem error.
3. Tạo bảng chi-square có expected count <5; đọc warning.

#### H. Hoàn thành bài này

- [ ] Biết chọn test.
- [ ] Biết p-value không đủ.
- [ ] Biết assumption.
- [ ] Biết effect size đi kèm.

#### I. Chuyển sang bài tiếp theo

Đi xa hơn với regression bằng Statsmodels.

---

<a id="lab-29"></a>
### LAB 29 — OLS regression với Statsmodels

#### A. Mục tiêu

Chạy OLS và đọc coefficient, CI, p-value, R², limitation.

#### B. Kiến thức cần hiểu

- OLS ước lượng quan hệ tuyến tính có điều kiện.
- Hệ số là association, không phải causal effect.
- Multicollinearity, omitted variables, outliers, heteroskedasticity ảnh hưởng.
- Cần đủ observations so với predictors.

#### C. Source code cần đọc

`src/statistics.py` → `linear_regression`. Statsmodels được import lazy bên trong function.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_29_regression.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_29_regression.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_29_regression.py
> ```

```python
import pandas as pd
from src.statistics import linear_regression

df = pd.DataFrame({
    'y': [1, 2, 3, 4, 5, 6],
    'x': [2, 3, 5, 7, 11, 13],
    'z': [1, 1, 2, 2, 3, 3],
})
result = linear_regression(df, target='y', predictors=['x', 'z'])
print(result['r_squared'])
for c in result['coefficients']:
    print(c)
```

#### E. Expected output

`r_squared` khoảng 0.9685; coefficients có `const`, `x`, `z`; p-value của x khoảng 0.1075. Với 6 quan sát, CI rất rộng; không nên kết luận vội.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_statistics_extended.py -v -k regression
```

#### G. Bài tập

1. Bỏ `z`; so sánh R² và coefficient.
2. Thêm cột constant; xem collinearity/lỗi.
3. Giải thích tại sao R² cao không chứng minh nhân quả.

#### H. Hoàn thành bài này

- [ ] Biết OLS output.
- [ ] Biết coefficient/CI/p.
- [ ] Biết assumption/limitation.
- [ ] Biết Statsmodels dùng ở đâu.

#### I. Chuyển sang bài tiếp theo

Đã có statistical building blocks; Auto-EDA sẽ tự động hóa việc khám phá.

---

<a id="phase-10"></a>
## 11. Phase 10 — Automated EDA

### Mục tiêu phase

- Hiểu pipeline schema → quality → profile → statistics → insights → charts.
- Đọc EDA result.
- Dùng target, date column, sampling.

### Kiến thức cần học

- EDA không thay thế domain knowledge.
- Sampling phải được ghi lại.
- Insights là rule-based, có evidence.
- `_source_row_id` là metadata, bị loại khỏi EDA.
- `analyze_dataset` trả full result; CLI chỉ in summary.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/eda.py` | `analyze_dataset`, `EDAConfig`, `_sample`, `_univariate`, `_bivariate`, `_charts` |
| `src/insights.py` | `generate_insights`, `InsightConfig` |
| `src/profiling.py` | `profile_dataset` |
| `src/schema.py` | `infer_schema` |
| `src/quality.py` | `completeness`, `uniqueness`, `timeliness` |
| `tests/test_eda.py` | 10 tests |

---

<a id="lab-30"></a>
### LAB 30 — Auto-EDA data flow và các section

#### A. Mục tiêu

Chạy `analyze_dataset`, đọc overview/schema/quality/univariate/bivariate/multivariate/outliers/charts/insights.

#### B. Kiến thức cần hiểu

- EDA dùng schema để chọn statistic/chart.
- Bivariate numeric–numeric, numeric–categorical, categorical–categorical, datetime–numeric.
- Sampling chỉ cho phân tích nặng; counts/quality dùng full data.
- Chart specs là dữ liệu, visualization mới render.

#### C. Source code cần đọc

Theo thứ tự:

1. `analyze_dataset`
2. `_sample`
3. `_univariate`
4. `_bivariate`
5. `_charts`
6. `generate_insights`

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_30_eda.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_30_eda.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_30_eda.py
> ```

```python
import json
from src.ingestion import read_dataset
from src.eda import analyze_dataset

df = read_dataset('data/synthetic/transactions.csv').data
result = analyze_dataset(df, {'sample_size': 1000}, target='segment', date_column='transaction_date')
print(json.dumps(result['overview'], indent=2, default=str))
print('univariate keys:', list(result['univariate']))
print('charts:', len(result['charts']))
print('insights:', [(i['severity'], i['title']) for i in result['insights']])
print('sampling:', result['sampling'])
print('excluded metadata:', result['metadata_columns'])
```

#### E. Expected output

Với `transactions.csv`:

```text
row_count: 2069
column_count: 8
duplicate_rows: 0
missing_cells: 0
semantic_type_counts:
  numeric 4, datetime 1, categorical 3
```

Kết quả có 16 chart specs và 5 insights cơ bản (strong association, outliers, skew). Số insight thay đổi nếu dữ liệu/ngưỡng thay đổi.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_eda.py -v
```

Tests: semantic types, sampling, charts/insights, missing high, max columns, strict JSON, target/date override.

#### G. Bài tập

1. Đổi `sample_size=50`; xem sampling.
2. Đặt `max_columns=3`; xem excluded columns.
3. Chọn target `acquisition_channel`; xem bivariate.

#### H. Hoàn thành bài này

- [ ] Biết EDA sections.
- [ ] Biết sampling.
- [ ] Biết chart specs.
- [ ] Biết insights evidence.

#### I. Chuyển sang bài tiếp theo

Dùng CLI EDA, đọc summary và lưu JSON đầy đủ.

---

<a id="lab-31"></a>
### LAB 31 — EDA CLI, insights, sampling và target

#### A. Mục tiêu

Chạy EDA CLI, đọc output summary và file JSON.

#### B. Kiến thức cần hiểu

- CLI `eda` in summary: `overview`, `insights`, `chart_specs`, `bivariate`.
- Full result chỉ nằm trong `--output`.
- `--target` và `--date-column` đi vào `analyze_dataset`.
- Warning SciPy `ConstantInputWarning` có thể xuất hiện khi group comparison có nhóm constant; không làm hỏng JSON.

#### C. Source code cần đọc

`src/cli.py` → `cmd_eda`; `src/eda.py` → `analyze_dataset`, `_bivariate`, `_charts`; `src/insights.py`.

#### D. Thực hành từng bước

```bash
.venv312/bin/python -m src.cli eda \
  --input data/synthetic/transactions.csv \
  --target segment \
  --date-column transaction_date \
  --output outputs/learning/transactions_eda.json
```

Sau đó:

```bash
.venv312/bin/python - <<'PY'
import json
p = json.load(open('outputs/learning/transactions_eda.json'))
print(p['overview'])
print('charts', len(p['charts']))
print('insights', len(p['insights']))
print('metadata_columns', p['metadata_columns'])
print('excluded_columns', p['excluded_columns'])
PY
```

#### E. Expected output

CLI summary (giá trị thực tế):

```json
{
  "overview": {
    "row_count": 2069,
    "column_count": 8,
    "duplicate_rows": 0,
    "missing_cells": 0,
    "semantic_type_counts": {"numeric": 4, "datetime": 1, "categorical": 3}
  },
  "chart_specs": 16,
  "bivariate": {
    "strongest_correlations": ["transaction_amount/revenue r=1.0", "..."],
    "group_comparisons": 12,
    "time_trends": 4
  }
}
```

`metadata_columns` là `[]` với raw transactions; nếu cleaned data có `_source_row_id`, cột này xuất hiện và bị loại khỏi phân tích.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_eda.py tests/test_cli.py -v
```

#### G. Bài tập

1. So sánh `chart_specs` CLI với `len(p['charts'])` file JSON.
2. Đổi target sang `acquisition_channel`; xem insight group.
3. Tạo dataset ít dòng; xem limitation/sampling.

#### H. Hoàn thành bài này

- [ ] Biết CLI EDA.
- [ ] Biết full JSON.
- [ ] Biết target/date.
- [ ] Biết metadata columns.

#### I. Chuyển sang bài tiếp theo

EDA tạo specs; visualization biến chúng thành ảnh và HTML.

---

<a id="phase-11"></a>
## 12. Phase 11 — Data visualization

### Mục tiêu phase

- Hiểu Figure/Axes của Matplotlib.
- Dùng Seaborn cho statistical plots.
- Dùng Plotly cho interactive HTML.
- Đọc chart spec và output artifact.

### Kiến thức cần học

- Matplotlib là nền tảng; Seaborn là high-level API; Plotly tạo HTML/JS.
- `matplotlib.use("Agg")` bắt buộc trong server/headless.
- Phải `close(fig)` để tránh memory leak.
- Chart phải chọn theo data type.
- Interactive chart cần HTML file để mở browser.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/visualization.py` | `save_histogram`, `save_boxplot`, `save_violin`, `save_bar`, `save_count` |
| `src/visualization.py` | `save_scatter`, `save_line`, `save_heatmap`, `save_missingness` |
| `src/visualization.py` | `generate_chart`, `default_chart_specs`, `generate_standard_charts` |
| `src/visualization.py` | `generate_interactive_chart`, `ChartArtifact` |
| `tests/test_visualization.py` | 4 tests |

---

<a id="lab-32"></a>
### LAB 32 — Matplotlib và Seaborn

#### A. Mục tiêu

Tạo static chart và lưu PNG đúng path.

#### B. Kiến thức cần hiểu

- Figure là canvas; Axes là vùng vẽ.
- Seaborn nhận DataFrame/Series và `ax`.
- Histogram cho numeric distribution; boxplot cho outlier; bar cho category; scatter cho quan hệ; heatmap cho correlation; line cho time series.
- `save_histogram` trả `Path` và raise `VisualizationError` nếu không có numeric.

#### C. Source code cần đọc

`save_histogram`, `save_boxplot`, `save_violin`, `save_bar`, `save_scatter`, `save_line`, `save_heatmap`, `save_missingness`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_32_matplotlib.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_32_matplotlib.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_32_matplotlib.py
> ```

```python
from pathlib import Path
import pandas as pd
from src.visualization import (
    save_histogram, save_boxplot, save_bar, save_scatter, save_heatmap,
)

df = pd.DataFrame({
    'amount': [10.0, 20.0, 30.0, 40.0, None],
    'quantity': [1, 2, 3, 4, 5],
    'country': ['VN', 'VN', 'US', 'UK', None],
})
out = Path('outputs/learning/static')
out.mkdir(parents=True, exist_ok=True)
print(save_histogram(df, 'amount', out/'hist.png'))
print(save_boxplot(df, 'amount', out/'box.png'))
print(save_bar(df, 'country', out/'bar.png'))
print(save_scatter(df, 'amount', 'quantity', out/'scatter.png'))
print(save_heatmap(df, ['amount', 'quantity'], out/'heatmap.png'))
```

#### E. Expected output

5 file PNG tồn tại trong `outputs/learning/static/`; kích thước > 0. Histogram dùng KDE nếu đủ dữ liệu; bar top categories; scatter sample nếu >5000 điểm.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_visualization.py -v -k 'static or individual'
```

#### G. Bài tập

1. Đổi figure size/color trong function local copy (không sửa source) hoặc dùng `save_violin`.
2. Tạo chart trên cột all-null; xem lỗi.
3. Đọc `ChartArtifact` metadata.

#### H. Hoàn thành bài này

- [ ] Biết Figure/Axes.
- [ ] Biết chart theo type.
- [ ] Biết save/close figure.
- [ ] Biết lỗi chart không hợp lệ.

#### I. Chuyển sang bài tiếp theo

Static chart xong; làm interactive chart và dùng chart specs.

---

<a id="lab-33"></a>
### LAB 33 — Plotly, chart specs và CLI

#### A. Mục tiêu

Tạo HTML interactive và hiểu chart selection.

#### B. Kiến thức cần hiểu

- Plotly Express tạo figure; `write_html` xuất HTML.
- `include_plotlyjs='cdn'` giữ file nhỏ nhưng cần internet để render JS.
- Chart spec gồm `id`, `kind`, `columns`, `title`.
- `generate_standard_charts` cô lập lỗi từng chart vào `failures`.

#### C. Source code cần đọc

`generate_chart`, `default_chart_specs`, `generate_standard_charts`, `generate_interactive_chart`, `ChartArtifact`, `relative_chart_path`.

#### D. Thực hành từng bước

**Bước 1 — CLI visualize:**

```bash
.venv312/bin/python -m src.cli visualize \
  --input data/synthetic/transactions.csv \
  --output-dir outputs/learning/charts \
  --interactive
```

**Bước 2 — Kiểm tra output:**

```bash
find outputs/learning/charts -maxdepth 2 -type f | sort
```

**Bước 3 — Tạo một interactive chart trực tiếp:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_33_plotly.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_33_plotly.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_33_plotly.py
> ```

```python
from pathlib import Path
import pandas as pd
from src.visualization import generate_interactive_chart
df = pd.DataFrame({'amount':[1,2,3], 'quantity':[2,4,6]})
artifact = generate_interactive_chart(
    df,
    {'id':'demo','kind':'scatter','columns':['amount','quantity'],'title':'Demo'},
    Path('outputs/learning/charts/interactive'),
)
print(artifact.to_dict())
```

#### E. Expected output

Với transactions, CLI thực tế:

```json
{
  "static": 10,
  "interactive": 10,
  "failures": [],
  "output_dir": ".../outputs/learning/charts"
}
```

File: `static/chart_001.png ... chart_010.png` và `interactive/chart_001.html ... chart_010.html`.

**Lưu ý:** `cmd_report` dùng chart specs từ EDA (16) nên report có 16 static; `cmd_visualize` dùng `default_chart_specs` (10). Đây là khác biệt có chủ đích, không phải bug.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_visualization.py -v
```

Tests static, all kinds, interactive HTML, failure isolation.

#### G. Bài tập

1. Mở một HTML bằng browser; thử hover/zoom.
2. Đổi `kind` sang `heatmap`; xem kết quả.
3. Tạo spec với cột không tồn tại; xem `failures` thay vì crash.

#### H. Hoàn thành bài này

- [ ] Biết Plotly HTML.
- [ ] Biết chart specs.
- [ ] Biết static vs interactive.
- [ ] Biết failure isolation.

#### I. Chuyển sang bài tiếp theo

Charts đã có; đóng gói thành report HTML/JSON/Markdown.

---

<a id="phase-12"></a>
## 13. Phase 12 — Auto-EDA reporting

### Mục tiêu phase

- Serialize strict JSON.
- Tạo report HTML/JSON/Markdown.
- Dùng optional profilers đúng cách.
- Đọc report và artifact.

### Kiến thức cần học

- JSON không hỗ trợ NaN/Infinity; project chuyển thành null.
- HTML cần escape dataset-derived values để chống XSS.
- Report bundle có chart links relative.
- Optional profiler không được là dependency bắt buộc.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/serialization.py` | `to_jsonable`, `dumps_json`, `write_json`, `read_json`, `dataframe_preview` |
| `src/report.py` | `build_eda_report`, `build_full_eda_report`, `ReportArtifacts` |
| `src/report.py` | `build_report` (legacy) |
| `src/profiler_adapters.py` | `available_profilers`, `generate_optional_reports` |
| `tests/test_serialization.py`, `tests/test_reporting.py`, `tests/test_profiler_adapters.py` | tests |

---

<a id="lab-34"></a>
### LAB 34 — Serialization và strict JSON

#### A. Mục tiêu

Hiểu cách project chuyển pandas/numpy/NaN sang JSON an toàn.

#### B. Kiến thức cần hiểu

- `json.dumps` mặc định cho phép NaN/Infinity, tạo JSON không chuẩn.
- `to_jsonable` map NaN/Inf → `None`.
- numpy scalar → Python scalar; Timestamp → ISO.
- `write_json` atomic temp + replace.
- API/report dùng strict JSON.

#### C. Source code cần đọc

`src/serialization.py`: `_finite_float`, `to_jsonable`, `dumps_json`, `write_json`, `dataframe_preview`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_34_serialization.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_34_serialization.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_34_serialization.py
> ```

```python
import json
import numpy as np
import pandas as pd
from src.serialization import to_jsonable, dumps_json, write_json

payload = {'nan': float('nan'), 'inf': float('inf'), 'n': np.int64(3), 'ts': pd.Timestamp('2026-01-01')}
print(to_jsonable(payload))
text = dumps_json(payload)
print(text)
print(json.loads(text))
# write_json('/tmp/hands_on/safe.json', payload)
```

#### E. Expected output

```python
{'nan': None, 'inf': None, 'n': 3, 'ts': '2026-01-01T00:00:00'}
```

`json.loads` phải parse được; text không chứa `NaN`/`Infinity`.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_serialization.py -v
```

#### G. Bài tập

1. Thử nested dict có NaN.
2. Thử DataFrame có NaT.
3. Kiểm tra atomic write không để temp file.

#### H. Hoàn thành bài này

- [ ] Biết strict JSON.
- [ ] Biết NaN → null.
- [ ] Biết numpy conversion.
- [ ] Biết atomic write.

#### I. Chuyển sang bài tiếp theo

Dùng serialization trong report bundle.

---

<a id="lab-35"></a>
### LAB 35 — Core report, optional profilers và adapters

#### A. Mục tiêu

Tạo report bundle; hiểu third-party profiler là optional.

#### B. Kiến thức cần hiểu

- `build_full_eda_report` chạy EDA, charts, optional profilers, report.
- `build_eda_report` chỉ ghi HTML/JSON/MD từ EDA result + charts.
- `ReportArtifacts` có html/json/markdown.
- HTML escape dữ liệu; JSON strict.
- ydata/Sweetviz adapter bắt exception thành `errors`, không làm hỏng core.

#### C. Source code cần đọc

`build_full_eda_report`, `build_eda_report`, `_chart_links`, `_html_table`, `_atomic_text`, `generate_optional_reports`.

#### D. Thực hành từng bước

**Bước 1 — Report core không optional:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_35_reporting.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_35_reporting.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_35_reporting.py
> ```

```python
from src.config import TRANSACTIONS_CSV
from src.ingestion import read_dataset
from src.report import build_full_eda_report

df = read_dataset(TRANSACTIONS_CSV).data
bundle = build_full_eda_report(
    df,
    'outputs/learning/core-report',
    dataset_name='synthetic transactions',
    include_interactive=False,
    include_optional_profilers=False,
)
print(bundle['artifacts'])
print('static', len(bundle['charts']['static']))
print('insights', len(bundle['eda']['insights']))
```

**Bước 2 — Cài optional (nếu muốn):**

```bash
uv pip install --python .venv312/bin/python -r requirements-profiling.txt
```

**Bước 3 — Report có optional, sample nhỏ:**

```python
bundle = build_full_eda_report(
    df.head(500),
    'outputs/learning/optional-report',
    dataset_name='synthetic subset',
    include_interactive=False,
    include_optional_profilers=True,
    profiler_sample_rows=500,
)
print(bundle['optional_profilers'])
```

#### E. Expected output

Core report:

```text
html: outputs/learning/core-report/eda_report.html
json: outputs/learning/core-report/eda_report.json
markdown: outputs/learning/core-report/eda_report.md
static charts: 16
```

Optional report thêm `optional_profilers/ydata_profile.html` và/hoặc `sweetviz_report.html` nếu cài; nếu không, `available=false` và `errors` có thể rỗng.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_reporting.py tests/test_profiler_adapters.py tests/test_serialization.py -v
```

#### G. Bài tập

1. Đặt dataset name có `<script>`; kiểm tra HTML escape.
2. Mở JSON và kiểm tra không có NaN.
3. So sánh core HTML với ydata report.

#### H. Hoàn thành bài này

- [ ] Biết report bundle.
- [ ] Biết 3 format.
- [ ] Biết optional adapter.
- [ ] Biết XSS/strict JSON.

#### I. Chuyển sang bài tiếp theo

Chạy report qua CLI và đọc artifact.

---

<a id="lab-36"></a>
### LAB 36 — Report CLI và đọc artifact

#### A. Mục tiêu

Tạo report bằng CLI, tìm file, mở HTML/JSON/Markdown.

#### B. Kiến thức cần hiểu

- `--no-interactive` giảm artifact HTML chart.
- `--no-optional-profilers` không cài profiler vẫn chạy.
- `--target`, `--date-column`, `--config` truyền vào EDA.
- `--profiler-sample-rows` giới hạn sample optional.

#### C. Source code cần đọc

`src/cli.py` → `cmd_report`; `src/report.py` → `build_full_eda_report`; `tests/test_cli.py` → `test_cli_eda_and_report`.

#### D. Thực hành từng bước

```bash
.venv312/bin/python -m src.cli report \
  --input data/synthetic/transactions.csv \
  --output-dir outputs/learning/eda-report \
  --target segment \
  --date-column transaction_date \
  --no-interactive \
  --no-optional-profilers
```

Sau đó:

```bash
find outputs/learning/eda-report -maxdepth 2 -type f | sort
.venv312/bin/python - <<'PY'
import json
p=json.load(open('outputs/learning/eda-report/eda_report.json'))
print(p['dataset_name'])
print(p['eda']['overview'])
print('charts', len(p['charts']['static']))
print('limitations', p['limitations'])
PY
```

#### E. Expected output

```json
{
  "artifacts": {
    "html": "outputs/learning/eda-report/eda_report.html",
    "json": "outputs/learning/eda-report/eda_report.json",
    "markdown": "outputs/learning/eda-report/eda_report.md"
  },
  "charts": {"static": 16, "interactive": 0, "failures": []},
  "optional_profilers": null
}
```

Mở HTML bằng trình duyệt; JSON/Markdown đọc bằng editor.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_reporting.py tests/test_cli.py -v
```

#### G. Bài tập

1. Bỏ `--no-interactive`; xem interactive chart count.
2. Đổi `--output-dir`; kiểm tra chart links vẫn đúng.
3. Đặt dataset name lạ; kiểm tra title.

#### H. Hoàn thành bài này

- [ ] Biết CLI report.
- [ ] Biết artifact paths.
- [ ] Biết option report.
- [ ] Biết kiểm tra JSON.

#### I. Chuyển sang bài tiếp theo

Report đã xong; chuyển sang database/SQL để lưu và phân tích bằng SQL.

---
# PHẦN 4 — DATABASE, SQL, BUSINESS, API, DASHBOARD VÀ TESTING

<a id="phase-13"></a>
## 14. Phase 13 — PostgreSQL và SQLAlchemy

### Mục tiêu phase

- Hiểu Engine/Connection/Transaction.
- Ghi/đọc DataFrame qua SQLAlchemy.
- Batch insert, inspect, profile.
- Không dùng SQL identifier tùy tiện.

### Kiến thức cần học

- SQLAlchemy là abstraction trên DBAPI (psycopg2).
- Identifier phải được validate; value phải bind parameter.
- `to_sql` dùng transaction; rollback khi lỗi.
- Không dùng development database cho test destructive.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/db.py` | `get_engine`, `init_db`, `database_health` |
| `src/db.py` | `write_dataframe`, `read_dataframe`, `batch_insert` |
| `src/db.py` | `inspect_schema`, `profile_table`, `transaction` |
| `src/db.py` | `validate_identifier`, `DatabaseError` |
| `tests/test_db.py` | 5 integration tests |

---

<a id="lab-37"></a>
### LAB 37 — Engine, connection và DataFrame I/O

#### A. Mục tiêu

Tạo engine từ `TEST_DATABASE_URL`, ghi DataFrame vào bảng mới, đọc lại với filter.

#### B. Kiến thức cần hiểu

- Engine tạo pool; connection lấy từ pool.
- `write_dataframe` kiểm tra table/column names.
- `if_exists='replace'` có thể drop table; chỉ dùng trên test/learning table.
- `read_dataframe` nhận filter dạng dict, order_by, limit.
- `str(engine.url)` che password; không dùng để tái tạo URL.

#### C. Source code cần đọc

`get_engine`, `write_dataframe`, `read_dataframe`, `_validate_table`, `_validate_schema`, `FilterCondition`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_37_db_io.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_37_db_io.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_37_db_io.py
> ```

```python
import pandas as pd
from src.config import TEST_DATABASE_URL
from src.db import get_engine, write_dataframe, read_dataframe, inspect_schema

engine = get_engine(TEST_DATABASE_URL)
try:
    df = pd.DataFrame({'id':[1,2,3], 'name':['a','b','c'], 'value':[1.5,None,3.0]})
    rows = write_dataframe(engine, df, 'learning_frame', if_exists='replace')
    print('written', rows)
    loaded = read_dataframe(
        engine, 'learning_frame',
        filters=[{'column':'id','op':'gte','value':2}],
        order_by='id', descending=True, limit=1,
    )
    print(loaded)
    print(inspect_schema(engine, 'learning_frame'))
finally:
    engine.dispose()
```

#### E. Expected output

```text
written 3
   id name  value
0   3    c    3.0
```

`inspect_schema` trả columns, primary_key, foreign_keys, indexes. Bảng `learning_frame` nằm trong `audit_pipeline_test`, không phải dev.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_db.py -v -m postgres
```

`test_dataframe_roundtrip_and_profile` xác minh write/read/filter/schema/profile.

#### G. Bài tập

1. Đọc với `columns=['name']`.
2. Dùng filter `in` và `is_null`.
3. Thử table name có dấu cách; xem `DatabaseError`.

#### H. Hoàn thành bài này

- [ ] Biết engine.
- [ ] Biết write/read DataFrame.
- [ ] Biết filter.
- [ ] Biết validate identifier.

#### I. Chuyển sang bài tiếp theo

I/O cơ bản xong; học transaction, rollback, batch, inspect/profile.

---

<a id="lab-38"></a>
### LAB 38 — Transaction, rollback, inspection và profiling

#### A. Mục tiêu

Dùng transaction đúng, rollback khi lỗi, batch insert, đọc metadata.

#### B. Kiến thức cần hiểu

- `with db.transaction(engine) as conn` commit khi exit bình thường, rollback khi exception.
- DDL trong transaction có thể rollback trên PostgreSQL.
- `profile_table` dùng SQL count/null/distinct.
- `batch_insert` wrapper DataFrame writer.
- Legacy history tables PostgreSQL-specific.

#### C. Source code cần đọc

`transaction`, `batch_insert`, `inspect_schema`, `profile_table`, `_reflect`, `validate_identifier`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_38_db_transaction.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_38_db_transaction.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_38_db_transaction.py
> ```

```python
from sqlalchemy import text
from src.config import TEST_DATABASE_URL
from src.db import get_engine, transaction

engine = get_engine(TEST_DATABASE_URL)
try:
    try:
        with transaction(engine) as conn:
            conn.execute(text('CREATE TABLE learning_rollback (id INTEGER)'))
            raise RuntimeError('force rollback')
    except RuntimeError:
        pass
    from src.db import inspect_schema
    result = inspect_schema(engine)
    print('learning_rollback exists=', 'learning_rollback' in result['tables'])
finally:
    engine.dispose()
```

Batch/profile (block này tạo engine riêng vì block trên đã `dispose`):

```python
import pandas as pd
from src.config import TEST_DATABASE_URL
from src.db import get_engine, write_dataframe, batch_insert, profile_table

engine = get_engine(TEST_DATABASE_URL)
try:
    frame = pd.DataFrame({
        'id': [1, 2, 3],
        'name': ['a', 'b', 'c'],
        'value': [1.5, None, 3.0],
    })
    write_dataframe(engine, frame, 'learning_frame', if_exists='replace')
    batch_insert(engine, 'learning_frame', [{'id': 4, 'name': 'd', 'value': 4.0}])
    print(profile_table(engine, 'learning_frame'))
finally:
    engine.dispose()
```

#### E. Expected output

```text
learning_rollback exists= False
profile_table: row_count=4; value null_count=1; distinct...
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_db.py -v -m postgres
```

`test_transaction_rollback`, `test_batch_insert`, `test_invalid_table_raises`.

#### G. Bài tập

1. Cố tình commit sau khi exception; giải thích tại sao không.
2. Profile bảng large để thấy chi phí.
3. Thử identifier reserved `pg_catalog`.

#### H. Hoàn thành bài này

- [ ] Biết transaction.
- [ ] Biết rollback.
- [ ] Biết batch.
- [ ] Biết inspect/profile.

#### I. Chuyển sang bài tiếp theo

Database đã có dữ liệu; xây schema relational và query SQL thật.

---

<a id="phase-14"></a>
## 15. Phase 14 — SQL analytics

### Mục tiêu phase

- Tạo schema analytics với PK/FK.
- Load synthetic tables.
- Chạy các query SELECT/JOIN/CTE/window thật.
- Không dùng Pandas thay SQL.

### Kiến thức cần học

- PK/FK đảm bảo quan hệ.
- INNER/LEFT JOIN khác nhau ở unmatched rows.
- GROUP BY/HAVING lọc aggregate.
- CTE tách bước; window function tính rank/running total.
- Query registry chỉ cho phép query tin cậy, bind parameter.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/sql_analytics.py` | `create_analytics_schema`, `ensure_analytics_schema`, `load_analytics_data` |
| `src/sql_analytics.py` | `QUERY_SPECS`, `query_catalog`, `run_query`, `run_all_queries` |
| `src/sql_analytics.py` | `_assert_reset_allowed`, `_validate_params` |
| `tests/test_sql_analytics.py` | 5 integration tests |

---

<a id="lab-39"></a>
### LAB 39 — Analytics schema và data loading

#### A. Mục tiêu

Load bốn bảng synthetic vào PostgreSQL test database.

#### B. Kiến thức cần hiểu

- Bảng: `analytics_users`, `analytics_funnel_events`, `analytics_transactions`, `analytics_experiment_assignments`.
- FK từ event/transaction/experiment → user.
- `--reset` chỉ được phép nếu database name chứa `test` hoặc có `ALLOW_ANALYTICS_RESET=1`.
- Load idempotent: nếu bảng có dữ liệu, không load lại; `force`/`reset` để làm mới.

#### C. Source code cần đọc

`ensure_analytics_schema`, `load_analytics_data`, `_assert_reset_allowed`, metadata Table definitions.

#### D. Thực hành từng bước

```bash
.venv312/bin/python -m src.cli database load-analytics \
  --test-database --reset
```

Chạy lại **không** reset:

```bash
.venv312/bin/python -m src.cli database load-analytics --test-database
```

Inspect:

```bash
.venv312/bin/python -m src.cli database inspect --test-database --table analytics_transactions
```

#### E. Expected output

```json
{
  "created": true,
  "loaded": [
    "analytics_users",
    "analytics_funnel_events",
    "analytics_transactions",
    "analytics_experiment_assignments"
  ],
  "tables": {
    "analytics_users": 5000,
    "analytics_funnel_events": 14937,
    "analytics_transactions": 2069,
    "analytics_experiment_assignments": 5000
  }
}
```

Số dòng có thể thay đổi nếu synthetic generator thay đổi.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_sql_analytics.py -v -m postgres
```

`test_analytics_tables_have_foreign_keys` xác minh PK/FK.

#### G. Bài tập

1. Chạy load không reset; xem loaded list.
2. Inspect FK của transactions.
3. Đọc `_assert_reset_allowed`; giải thích bảo vệ dev DB.

#### H. Hoàn thành bài này

- [ ] Biết bốn bảng analytics.
- [ ] Biết reset guard.
- [ ] Biết load idempotent.
- [ ] Biết inspect FK.

#### I. Chuyển sang bài tiếp theo

Dữ liệu relational đã sẵn sàng; chạy SQL analytics.

---

<a id="lab-40"></a>
### LAB 40 — SELECT, JOIN, GROUP BY, HAVING, CTE, window

#### A. Mục tiêu

Chạy 9 query trong registry, hiểu câu hỏi và SQL.

#### B. Kiến thức cần hiểu

- Query registry là allow-list, tham số hóa.
- `run_query` không nhận arbitrary SQL.
- `run_all_queries` dùng cho demo/CI.
- Kết quả trả `rows`, `columns`, `row_count`, `duration_ms`, `parameters`.

#### C. Source code cần đọc

`QUERY_SPECS` trong `src/sql_analytics.py`. Đọc từng `QuerySpec` và SQL.

#### D. Thực hành từng bước

**Bước 1 — Catalog:**

```bash
.venv312/bin/python -m src.cli database catalog
```

**Bước 2 — Một query có tham số:**

```bash
.venv312/bin/python -m src.cli database query \
  --test-database \
  --query select_filtered \
  --params '{"country":"UK","segment":"mass_market","limit":5}'
```

**Bước 3 — Chạy tất cả:**

```bash
.venv312/bin/python -m src.cli database all-queries --test-database \
  > /tmp/all_queries.json
.venv312/bin/python - <<'PY'
import json
p=json.load(open('/tmp/all_queries.json'))
for name, r in p.items():
    print(name, r['row_count'], r['columns'])
PY
```

#### E. Expected output

```text
select_filtered 5 [...]
inner_join_revenue 5 [...]
left_join_conversion 5 [...]
group_by_having 3 [...]
aggregate_summary 1 [...]
above_average_users 20 [...]
channel_retention_cte 5 [...]
revenue_rank_window 20 [...]
experiment_by_variant 2 [...]
```

`select_filtered` limit=5; mặc định 20. Các query khác dùng default params.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_sql_analytics.py -v -m postgres
```

Tests: all queries execute, CTE/window columns, parameter validation, unknown query.

#### G. Bài tập

1. Đọc SQL `channel_retention_cte`; giải thích CTE và `MAX(CASE...)`.
2. Viết câu hỏi business cho `revenue_rank_window`.
3. Thử `run_query` với query name không tồn tại; xem lỗi.

#### H. Hoàn thành bài này

- [ ] Biết 9 query.
- [ ] Biết JOIN/GROUP/HAVING.
- [ ] Biết CTE/window.
- [ ] Biết parameter safety.

#### I. Chuyển sang bài tiếp theo

SQL đã có; áp dụng vào funnel, experiment và business.

---

<a id="phase-15"></a>
## 16. Phase 15 — Business analytics và experimentation

### Mục tiêu phase

- Funnel conversion/drop-off/cohort.
- A/B test.
- Segment/channel/incentive.

### Kiến thức cần học

- Funnel stage counts dùng distinct users.
- Step conversion vs overall conversion.
- Cohort retention theo signup month.
- A/B test dùng two-proportion z-test.
- Synthetic data không phải business result.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/funnel.py` | `funnel_counts`, `funnel_by_dimension`, `cohort_retention`, `stage_time_to_convert` |
| `src/experiment.py` | `experiment_summary`, `experiment_report`, `minimum_detectable_effect_note` |
| `src/business.py` | `segment_value`, `channel_efficiency`, `country_breakdown`, `incentive_profitability` |
| tests tương ứng | |

---

<a id="lab-41"></a>
### LAB 41 — Funnel và cohort retention

#### A. Mục tiêu

Chạy funnel counts, breakdown và cohort.

#### B. Kiến thức cần hiểu

- `funnel_counts` reindex stage theo thứ tự, tính `pct_of_top`, `step_conversion_pct`, `drop_off_pct`.
- `funnel_by_dimension` merge users dimension.
- `cohort_retention` dùng signup month và users đạt retained_day30.

#### C. Source code cần đọc

`funnel_counts`, `funnel_by_dimension`, `cohort_retention`.

#### D. Thực hành từng bước

```bash
.venv312/bin/python -m src.cli funnel
```

Hoặc Python:

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_41_funnel.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_41_funnel.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_41_funnel.py
> ```

```python
import pandas as pd
from src.funnel import funnel_counts, funnel_by_dimension, cohort_retention
events=pd.read_csv('data/synthetic/funnel_events.csv')
users=pd.read_csv('data/synthetic/users.csv')
print(funnel_counts(events))
print(funnel_by_dimension(events, users, 'acquisition_channel').head())
print(cohort_retention(events, users))
```

#### E. Expected output

```text
signup 5000
verification 3723
activation 2998
first_transaction 2069
retained_day30 1147
```

Cohort 2026-01 retention 24.15%, ... 2026-06 22.94%. Số liệu có thể khác nếu regenerate với code thay đổi.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_funnel.py -v
```

#### G. Bài tập

1. Tính overall conversion signup→retained.
2. Breakdown theo device.
3. Giải thích step conversion và drop-off.

#### H. Hoàn thành bài này

- [ ] Biết funnel counts.
- [ ] Biết breakdown.
- [ ] Biết cohort.
- [ ] Biết drop-off.

#### I. Chuyển sang bài tiếp theo

Funnel cho biết hành vi; A/B test so sánh variant.

---

<a id="lab-42"></a>
### LAB 42 — A/B experiment

#### A. Mục tiêu

Đọc experiment summary và giải thích p-value, CI, uplift.

#### B. Kiến thức cần hiểu

- Control/treatment; conversion là boolean stage.
- `two_proportion_ztest` pooled variance; CI cho absolute difference.
- p-value nhỏ không đồng nghĩa effect lớn.
- Experiment synthetic; không phải kết quả thật.

#### C. Source code cần đọc

`experiment_summary`, `experiment_report`, `two_proportion_ztest`, `minimum_detectable_effect_note`.

#### D. Thực hành từng bước

```bash
.venv312/bin/python -m src.cli experiment
```

Python:

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_42_experiment.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_42_experiment.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_42_experiment.py
> ```

```python
import pandas as pd
from src.experiment import experiment_summary
exp=pd.read_csv('data/synthetic/experiment_assignments.csv')
for stage in ['verification','activation','first_transaction']:
    r=experiment_summary(exp,stage)
    print(stage, r['rate_a'], r['rate_b'], r['absolute_difference'], r['p_value'])
```

#### E. Expected output

```text
verification: 0.7137 vs 0.7760, diff +0.0623, p≈0.0000
activation: 0.5658 vs 0.6340, diff +0.0682, p≈0.0000
first_transaction: 0.3953 vs 0.4326, diff +0.0373, p≈0.0074
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_experiment.py tests/test_statistics.py -v
```

#### G. Bài tập

1. Tính relative uplift cho từng stage.
2. Đọc CI và giải thích ý nghĩa.
3. Nếu p=0.06, kết luận thế nào?

#### H. Hoàn thành bài này

- [ ] Biết control/treatment.
- [ ] Biết p-value/CI/uplift.
- [ ] Biết practical vs statistical significance.
- [ ] Biết synthetic caveat.

#### I. Chuyển sang bài tiếp theo

Kết hợp funnel/experiment với doanh thu để phân tích business.

---

<a id="lab-43"></a>
### LAB 43 — Segment, channel và incentive profitability

#### A. Mục tiêu

Phân tích segment value, channel efficiency và caveat.

#### B. Kiến thức cần hiểu

- `segment_value` group theo segment.
- `channel_efficiency` net revenue = revenue - incentive cost.
- `incentive_profitability` chia profitable/unprofitable và caveat.
- Không có LTV/CAC đầy đủ; chỉ first transaction.

#### C. Source code cần đọc

`business.py`; `funnel.py`/`experiment.py` để nối user behavior.

#### D. Thực hành từng bước

```bash
.venv312/bin/python -m src.cli business > /tmp/business.txt
sed -n '1,60p' /tmp/business.txt
```

Python:

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_43_business.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_43_business.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_43_business.py
> ```

```python
import pandas as pd
from src.business import segment_value, channel_efficiency, incentive_profitability
txn=pd.read_csv('data/synthetic/transactions.csv')
print(segment_value(txn))
print(channel_efficiency(txn))
print(incentive_profitability(txn)['profitable_channels'])
```

#### E. Expected output

```text
segment value: premium_prospect revenue_per_user 3.00; ...
profitable channels: app_store, organic
unprofitable: partnership, referral, paid_social
```

Giá trị chính xác phụ thuộc synthetic seed/code; caveat phải được đọc.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_business.py -v
```

#### G. Bài tập

1. Tính net revenue per user.
2. So sánh với SQL `inner_join_revenue`.
3. Đọc caveat; đề xuất dữ liệu cần thêm để kết luận.

#### H. Hoàn thành bài này

- [ ] Biết segment value.
- [ ] Biết channel efficiency.
- [ ] Biết incentive caveat.
- [ ] Biết synthetic limitation.

#### I. Chuyển sang bài tiếp theo

Ghép mọi command vào CLI/pipeline và service layer.

---

<a id="phase-16"></a>
## 17. Phase 16 — CLI và end-to-end pipeline

### Mục tiêu phase

- Dùng CLI thật.
- Hiểu parser → handler → processing.
- Hiểu run metadata/workspace.
- Chạy pipeline strict DB.

### Kiến thức cần học

- `argparse` tạo subcommand.
- Handler nhận `args`, gọi module.
- `services._execute` tạo run và lưu result/artifacts.
- `DatasetWorkspace` quản lý UUID/path.
- `pipeline.py` legacy orchestration, khác `services` workflow.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/cli.py` | `build_parser`, `main`, các `cmd_*` |
| `src/services.py` | `_execute`, `ingest_dataset`, ..., `report_dataset` |
| `src/datasets.py` | `DatasetWorkspace`, `DatasetRecord`, `RunRecord` |
| `src/pipeline.py` | `run_pipeline`, `run_*_stage` |

---

<a id="lab-44"></a>
### LAB 44 — CLI parser, services, workspace và pipeline

#### A. Mục tiêu

Chạy các command cũ/mới, hiểu call flow và persistence status.

#### B. Kiến thức cần hiểu

- CLI cũ vẫn đọc dataset mặc định nếu không có `--input`.
- `pipeline` có `--no-db`, `--strict-db`.
- Persistence failure được trả trong payload; strict thì raise.
- `DatasetWorkspace` lưu `datasets/<uuid>` và `runs/<uuid>`.
- `services._execute` tạo run trước, ghi failed/succeeded.

#### C. Source code cần đọc

`build_parser`, `cmd_quality`, `cmd_clean`, `cmd_eda`, `cmd_report`, `cmd_database`; `_execute`; `DatasetWorkspace.create_run`, `finish_run`.

#### D. Thực hành từng bước

**Bước 1 — Help:**

```bash
.venv312/bin/python -m src.cli --help
```

**Bước 2 — Legacy commands:**

```bash
.venv312/bin/python -m src.cli quality
.venv312/bin/python -m src.cli profile
.venv312/bin/python -m src.cli anomalies --column salary
.venv312/bin/python -m src.cli funnel
.venv312/bin/python -m src.cli experiment
.venv312/bin/python -m src.cli business
```

**Bước 3 — Pipeline strict:**

```bash
.venv312/bin/python -m src.pipeline --strict-db
```

**Bước 4 — Kiểm tra DB history:**

```bash
.venv312/bin/python -m src.cli database inspect --table quality_runs
```

#### E. Expected output

Pipeline log:

```text
INFO Running data quality checks...
INFO Quality score: 76.00 / 100
INFO Profiling dataset...
INFO Detecting anomalies in 'salary'...
INFO Flagged 0 / 10 rows
INFO Running product/funnel/experiment/business analysis...
INFO Persisted results to PostgreSQL.
INFO Report written to .../outputs/analytical_report.md
```

`outputs/analytical_report.md`, `outputs/quality_by_dimension.png`, `outputs/funnel_chart.png` được tạo. Timestamp trong report là dynamic.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_cli.py tests/test_pipeline.py -v
```

`test_persistence_failure_is_recorded`, `test_strict_persistence_failure_raises`.

#### G. Bài tập

1. Chạy pipeline `--no-db`; xem persistence.
2. Dùng `requirements.txt` environment không DB; xem status.
3. Trace `cmd_eda` → `analyze_dataset`.

#### H. Hoàn thành bài này

- [ ] Biết CLI help.
- [ ] Biết command handlers.
- [ ] Biết pipeline/persistence.
- [ ] Biết workspace/run.

#### I. Chuyển sang bài tiếp theo

CLI dùng processing modules; API expose cùng modules qua HTTP.

---

<a id="phase-17"></a>
## 18. Phase 17 — FastAPI

### Mục tiêu phase

- Khởi động FastAPI, đọc OpenAPI.
- Giữ legacy endpoints.
- Upload dataset, ingest/clean/quality/statistics/EDA/report.
- Quản lý dataset ID/run ID, lỗi và download.

### Kiến thức cần học

- FastAPI app factory `create_app()`.
- Pydantic request model kiểm tra extra fields.
- `UploadFile` + size limit.
- `FileResponse` download.
- HTTP status mapping: 400/404/409/415/429/503/500.
- Dataset workspace path safety.

### Source code cần đọc

| File | Symbol |
|---|---|
| `api/main.py` | `create_app`, routes |
| `api/schemas.py` | `IngestRequest`, `CleaningRequest`, `QualityRequest`, `StatisticsRequest`, `EDARequest`, `ReportRequest` |
| `src/services.py` | service functions |
| `src/datasets.py` | workspace/run |
| `tests/test_api.py` | 5 tests |

---

<a id="lab-45"></a>
### LAB 45 — FastAPI startup, legacy endpoints và OpenAPI

#### A. Mục tiêu

Chạy server, gọi health/legacy endpoints, xem docs.

#### B. Kiến thức cần hiểu

- Uvicorn chạy ASGI app.
- `/docs` sinh từ OpenAPI.
- Startup init DB best-effort; DB lỗi không làm sập health.
- Legacy endpoints đọc dataset mặc định.

#### C. Source code cần đọc

`create_app`, `@app.on_event("startup")`, legacy route handlers.

#### D. Thực hành từng bước

**Bước 1 — Start server** (terminal riêng, project root):

```bash
.venv312/bin/python -m uvicorn api.main:app --reload
```

**Bước 2 — Health:**

```bash
curl -fs http://127.0.0.1:8000/health
```

**Bước 3 — Legacy:**

```bash
curl -fs http://127.0.0.1:8000/profile | head -c 300
curl -fs http://127.0.0.1:8000/anomalies/salary
curl -fs http://127.0.0.1:8000/experiment/verification
```

**Bước 4 — Kiểm tra HTTP status rõ ràng:**

```bash
set -euo pipefail
for endpoint in health profile anomalies/salary experiment/verification; do
  HTTP_CODE=$(curl -sS -o "/tmp/api_${endpoint//\//_}.json" -w '%{http_code}' \
    "http://127.0.0.1:8000/$endpoint")
  echo "$endpoint -> $HTTP_CODE"
  test "$HTTP_CODE" = "200"
done
```

`curl -fS` cũng làm lệnh fail khi HTTP >= 400, nhưng in status giúp phân biệt
lỗi API với lỗi mạng. Không coi HTTP 4xx/5xx là thành công.

**Bước 5 — Mở** `http://127.0.0.1:8000/docs` trong browser.

#### E. Expected output

```text
{"status":"ok"}
```

`/profile` trả object có `row_count: 10`, `column_count: 6`, `duplicate_rows: 1`. `/anomalies/salary` trả `rows_flagged: 0`.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_api.py -v
```

`test_legacy_endpoints` kiểm tra 10 endpoint cũ và lỗi 404/400.

#### G. Bài tập

1. Gọi `/funnel/by/segment`.
2. Gọi `/business/incentive-profitability`.
3. Dùng OpenAPI để xem response schema.

#### H. Hoàn thành bài này

- [ ] FastAPI chạy.
- [ ] Health/legacy hoạt động.
- [ ] Biết OpenAPI.
- [ ] Biết startup DB best-effort.

#### I. Chuyển sang bài tiếp theo

Thực hành workflow dataset tùy ý.

---

<a id="lab-46"></a>
### LAB 46 — Upload, dataset workflow, run status và download

#### A. Mục tiêu

Chạy full API workflow với một CSV và tải report.

#### B. Kiến thức cần hiểu

- Upload trả dataset_id và metadata.
- Ingest tạo prepared Parquet.
- Clean tạo cleaned Parquet.
- Quality/statistics/EDA tạo run.
- Report tạo artifacts HTML/JSON/MD.
- Download endpoint kiểm tra run succeeded.
- UUID/timestamp dynamic.

#### C. Source code cần đọc

`services.ingest_dataset`/`clean_dataset`/`quality_dataset`/`statistics_dataset`/`eda_dataset`/`report_dataset`; routes; `_http_error`.

#### D. Thực hành từng bước

**Bước 1 — Vào project root và upload, kiểm tra HTTP 201:**

```bash
cd "$(git rev-parse --show-toplevel)"
set -euo pipefail
HTTP_CODE=$(curl -sS -o /tmp/upload.json -w '%{http_code}' \
  -F 'file=@data/synthetic/transactions.csv' \
  http://127.0.0.1:8000/datasets/upload)
if [ "$HTTP_CODE" != "201" ]; then cat /tmp/upload.json; exit 1; fi
.venv312/bin/python -m json.tool /tmp/upload.json | head -30
DATASET_ID=$(.venv312/bin/python -c \
  'import json; print(json.load(open("/tmp/upload.json"))["dataset"]["dataset_id"])')
echo "DATASET_ID=$DATASET_ID"
```

**Bước 2 — Ingest, kiểm tra HTTP 200:**

```bash
HTTP_CODE=$(curl -sS -o /tmp/ingest.json -w '%{http_code}' \
  -X POST "http://127.0.0.1:8000/datasets/$DATASET_ID/ingest" \
  -H 'Content-Type: application/json' -d '{"format":"csv"}')
if [ "$HTTP_CODE" != "200" ]; then cat /tmp/ingest.json; exit 1; fi
.venv312/bin/python -m json.tool /tmp/ingest.json | head -30
```

**Bước 3 — Quality, kiểm tra HTTP 200:**

```bash
HTTP_CODE=$(curl -sS -o /tmp/quality.json -w '%{http_code}' \
  -X POST "http://127.0.0.1:8000/datasets/$DATASET_ID/quality" \
  -H 'Content-Type: application/json' -d '{}')
if [ "$HTTP_CODE" != "200" ]; then cat /tmp/quality.json; exit 1; fi
.venv312/bin/python -m json.tool /tmp/quality.json | head -40
```

**Bước 4 — Clean, kiểm tra HTTP 200:**

```bash
HTTP_CODE=$(curl -sS -o /tmp/clean.json -w '%{http_code}' \
  -X POST "http://127.0.0.1:8000/datasets/$DATASET_ID/clean" \
  -H 'Content-Type: application/json' \
  -d '{
    "cleaning": {
      "conversions": {"transaction_date": {"target": "datetime", "errors": "coerce"}},
      "duplicates": {"subset": ["user_id"], "keep": "first"}
    },
    "features": {"datetime": {"transaction_date": ["year", "month"]}}
  }')
if [ "$HTTP_CODE" != "200" ]; then cat /tmp/clean.json; exit 1; fi
.venv312/bin/python -c 'import json; p=json.load(open("/tmp/clean.json")); print(p["result"]["rows_before"], "->", p["result"]["rows_after"])'
```

**Bước 5 — Statistics và EDA, kiểm tra HTTP 200:**

```bash
HTTP_CODE=$(curl -sS -o /tmp/stats.json -w '%{http_code}' \
  -X POST "http://127.0.0.1:8000/datasets/$DATASET_ID/statistics" \
  -H 'Content-Type: application/json' \
  -d '{"columns":["transaction_amount","revenue"],"correlation_method":"pearson"}')
if [ "$HTTP_CODE" != "200" ]; then cat /tmp/stats.json; exit 1; fi

HTTP_CODE=$(curl -sS -o /tmp/eda.json -w '%{http_code}' \
  -X POST "http://127.0.0.1:8000/datasets/$DATASET_ID/eda" \
  -H 'Content-Type: application/json' \
  -d '{"config":{"sample_size":1000},"target":"segment","date_column":"transaction_date"}')
if [ "$HTTP_CODE" != "200" ]; then cat /tmp/eda.json; exit 1; fi
.venv312/bin/python -c 'import json; p=json.load(open("/tmp/eda.json")); print(p["result"]["overview"]); print(len(p["result"]["insights"]), "insights")'
```

**Bước 6 — Report + run ID, kiểm tra HTTP 200:**

```bash
HTTP_CODE=$(curl -sS -o /tmp/report.json -w '%{http_code}' \
  -X POST "http://127.0.0.1:8000/datasets/$DATASET_ID/reports" \
  -H 'Content-Type: application/json' \
  -d '{"include_optional_profilers":false,"include_interactive":false}')
if [ "$HTTP_CODE" != "200" ]; then cat /tmp/report.json; exit 1; fi
RUN_ID=$(.venv312/bin/python -c \
  'import json; print(json.load(open("/tmp/report.json"))["run_id"])')
echo "RUN_ID=$RUN_ID"
```

**Bước 7 — Run status và download report:**

```bash
HTTP_CODE=$(curl -sS -o /tmp/run.json -w '%{http_code}' \
  "http://127.0.0.1:8000/runs/$RUN_ID")
if [ "$HTTP_CODE" != "200" ]; then cat /tmp/run.json; exit 1; fi
.venv312/bin/python -c 'import json; p=json.load(open("/tmp/run.json")); print(p["status"], p["artifacts"])'

curl -fS "http://127.0.0.1:8000/runs/$RUN_ID/reports/html" -o /tmp/report.html
curl -fS "http://127.0.0.1:8000/runs/$RUN_ID/reports/json" -o /tmp/report_download.json
curl -fS "http://127.0.0.1:8000/runs/$RUN_ID/reports/markdown" -o /tmp/report.md
ls -lh /tmp/report.html /tmp/report_download.json /tmp/report.md
```

#### E. Expected output

Upload response có:

```json
{
  "dataset": {
    "dataset_id": "<UUID>",
    "original_filename": "transactions.csv",
    "source_path": "source/input.csv",
    "size_bytes": 129266,
    "created_at": "<ISO timestamp>",
    "status": "uploaded"
  },
  "max_upload_bytes": 52428800
}
```

Report response có `run_id`, `status: "succeeded"`, `result.artifacts` với `html`, `json`, `markdown`. UUID/timestamp/size có thể khác.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_api.py -v
```

Tests: dataset workflow, upload validation, unknown dataset, invalid cleaning, path traversal.

#### G. Bài tập

1. Upload CSV có extension `.exe`; xem 415.
2. Dùng dataset ID sai; xem 404.
3. Download report khi run chưa succeeded; xem 409.
4. Đọc workspace `outputs/workspace/datasets/<id>` và `runs/<id>`.

#### H. Hoàn thành bài này

- [ ] Upload + lấy ID.
- [ ] Ingest/clean/quality/stats/EDA.
- [ ] Report + download.
- [ ] Biết lỗi API.

#### I. Chuyển sang bài tiếp theo

API đã đủ; dashboard cung cấp workflow trực quan dùng cùng service layer.

---

<a id="phase-18"></a>
## 19. Phase 18 — Streamlit dashboard

### Mục tiêu phase

- Chạy dashboard.
- Đi qua 5 tab.
- Dùng dataset workspace, upload, clean, EDA, charts, report.

### Kiến thức cần học

- Streamlit script chạy lại mỗi interaction.
- `st.session_state` giữ dataset/run ID.
- Dashboard gọi service layer, không tự tính analytics.
- `st.file_uploader`, `st.dataframe`, `st.download_button`.
- Legacy tabs vẫn dùng job postings/synthetic.

### Source code cần đọc

`dashboard/app.py` toàn bộ, đặc biệt:
- `_dataset_id`
- `_preview_frame`
- `workspace = DatasetWorkspace()`
- `tab_workspace` và legacy tabs.

---

<a id="lab-47"></a>
### LAB 47 — Dataset workspace và legacy tabs

#### A. Mục tiêu

Chạy dashboard và thực hiện workflow upload → report.

#### B. Kiến thức cần hiểu

- Tab **Dataset Workspace** có 5 bước.
- Tab **Data Quality**, **Funnel & Cohorts**, **A/B Experiment**, **Business** là legacy.
- `st.session_state["dataset_id"]`, `last_run`, `report_run` lưu trạng thái.
- Charts hiển thị static và tối đa 2 interactive.
- Report download dùng artifact trong run.

#### C. Source code cần đọc

`dashboard/app.py`; `services.*`; `DatasetWorkspace`.

#### D. Thực hành từng bước

**Bước 1 — Chạy:**

```bash
.venv312/bin/python -m streamlit run dashboard/app.py
```

Mở URL Streamlit in ra (thường `http://localhost:8501`).

**Bước 2 — Tab Dataset Workspace:**
1. Upload `data/synthetic/transactions.csv`.
2. Nhấn **Upload dataset**.
3. Nhấn **Ingest / preview schema**.
4. Nhấn **Preview current data**.
5. Nhấn **Run quality checks**.
6. Dán cleaning JSON và nhấn **Apply cleaning**.
7. Nhấn **Run statistics**.
8. Nhấn **Run Auto-EDA**.
9. Nhấn **Generate charts**.
10. Nhấn **Generate HTML / JSON / Markdown report**.
11. Download report.

Cleaning JSON mẫu:

```json
{
  "conversions": {
    "transaction_date": {"target": "datetime", "errors": "coerce"}
  },
  "duplicates": {"subset": ["user_id"], "keep": "first"}
}
```

**Bước 3 — Xem legacy tabs:** Data Quality, Funnel & Cohorts, A/B Experiment, Business.

#### E. Expected output

- Upload success hiển thị tên file.
- Ingest success `Ingested 2,069 rows`.
- Quality metrics hiện generic score/completeness/duplicate/rows.
- Cleaning hiển thị rows before → after.
- Auto-EDA hiển thị overview/insights.
- Charts hiển thị ảnh và interactive.
- Report download buttons xuất hiện.
- Run history table hiển thị run kind/status.

Số dòng 2.069 phụ thuộc synthetic hiện tại.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_dashboard.py -v
```

Test dùng `streamlit.testing.v1.AppTest`, kiểm tra app render không exception và title Auto-EDA.

#### G. Bài tập

1. Upload CSV lỗi; xem error.
2. Sửa cleaning JSON thành invalid; xem error.
3. Thử report với optional profilers nếu đã cài.

#### H. Hoàn thành bài này

- [ ] Dashboard chạy.
- [ ] Upload/ingest/clean/EDA/report.
- [ ] Biết session state.
- [ ] Biết legacy tabs.

#### I. Chuyển sang bài tiếp theo

Đã dùng sản phẩm; học test và CI để bảo vệ nó.

---

<a id="phase-19"></a>
## 20. Phase 19 — Pytest và software engineering

### Mục tiêu phase

- Hiểu fixture, marker, unit/integration test.
- Chạy test theo module.
- Đọc PASSED/FAILED/SKIPPED/ERROR/coverage.
- Viết regression test.

### Kiến thức cần học

- `tests/conftest.py` cung cấp fixture dùng chung.
- Marker `postgres`, `mysql`, `spark`, `hdfs`, `profiling` cho optional services.
- Integration tests skip nếu service absent, trừ khi `REQUIRE_*`.
- Coverage đo dòng chạy, không đo chất lượng test.
- Mock chỉ dùng boundary, không thay live integration verification.

### Source code cần đọc

- `pytest.ini`.
- `tests/conftest.py`.
- Tất cả `tests/test_*.py` liên quan module đang học.
- `.github/workflows/ci.yml`.

---

<a id="lab-48"></a>
### LAB 48 — Fixtures, markers, test mapping và regression

#### A. Mục tiêu

Chạy test đúng, hiểu test nào chứng minh module nào.

#### B. Kiến thức cần hiểu

- `workspace` fixture dùng tmp_path.
- `sample_df`, `dirty_df` fixture.
- `postgres_engine` kết nối test DB; skip/fail theo env.
- `analytics_engine` load schema một lần/session.
- `spark_session` importorskip PySpark.
- Regression tests khóa các bug đã sửa.

#### C. Source code cần đọc

`tests/conftest.py`; `pytest.ini`; test mapping.

#### D. Thực hành từng bước

**Bước 1 — Chạy core tests:**

```bash
.venv312/bin/python -m pytest tests/ -v
```

**Bước 2 — Chạy theo module:**

```bash
.venv312/bin/python -m pytest tests/test_cleaning.py -v
.venv312/bin/python -m pytest tests/test_statistics_extended.py -v
.venv312/bin/python -m pytest tests/test_api.py -v
```

**Bước 3 — Chạy integration có kiểm soát:**

```bash
REQUIRE_POSTGRES=1 .venv312/bin/python -m pytest tests/test_db.py -v -m postgres
```

**Bước 4 — Viết regression test mới** (ví dụ bug mới):
1. Tạo test tái hiện bug trong đúng `tests/test_*.py`.
2. Chạy test, xác nhận fail.
3. Sửa source.
4. Chạy test, xác nhận pass.
5. Chạy test module + suite liên quan.

#### E. Expected output

```text
PASSED tests/test_cleaning.py::test_input_is_not_mutated
PASSED tests/test_statistics_extended.py::test_descriptive_stats_extended_keys
...
```

Số test thay đổi khi phát triển. Khi optional service thiếu, dòng `SKIPPED` là bình thường; khi `REQUIRE_*` bật, thiếu service phải fail.

#### F. Kiểm chứng

- `tests/test_regressions.py` chứng minh bug boolean/datetime/partial numeric/ISO date/timezone/anomaly index.
- `tests/test_api.py` chứng minh endpoint/upload.
- `tests/test_spark.py` chứng minh Spark/HDFS.

#### G. Bài tập

1. Chạy một test với `-s`; quan sát output.
2. Thêm `-k` filter.
3. Viết một test nhỏ cho hàm chưa có test trực tiếp.

#### H. Hoàn thành bài này

- [ ] Biết fixtures.
- [ ] Biết markers.
- [ ] Biết regression workflow.
- [ ] Biết skip vs fail.

#### I. Chuyển sang bài tiếp theo

Test đã hiểu; xem coverage/CI và các job optional.

---

<a id="lab-49"></a>
### LAB 49 — Coverage, CI và cách đọc kết quả

#### A. Mục tiêu

Chạy coverage, đọc CI job và hiểu điều kiện optional.

#### B. Kiến thức cần hiểu

- Coverage = dòng được thực thi / dòng có thể thực thi.
- Coverage cao không thay thế integration/live test.
- CI core chạy PostgreSQL service.
- CI optional jobs: profiling, Spark+Java 17, MySQL.
- HDFS workflow cần cluster/network; không mock.

#### C. Source code cần đọc

`.github/workflows/ci.yml`, `.github/workflows/hdfs.yml`, `pytest.ini`, `requirements-dev.txt`.

#### D. Thực hành từng bước

**Bước 1 — Coverage:**

```bash
.venv312/bin/python -m pytest tests/ \
  --cov=src --cov=api --cov-report=term-missing
```

**Bước 2 — Đọc output:** cột `Miss` là dòng chưa chạy; không cần 100%.

**Bước 3 — Đọc CI file:** xác định job `test`, `profiling`, `spark`, `mysql`.

**Bước 4 — Chạy optional local nếu có:**

```bash
.venv312/bin/python -m pytest tests/test_profiler_adapters.py -v -m profiling
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m pytest tests/test_spark.py -v -m 'spark and not hdfs'
```

#### E. Expected output

Coverage in bảng `TOTAL ... 80%` (số thay đổi theo code/test). CI core local equivalent:

```text
pytest tests/ -v
python -m src.pipeline --strict-db
python -m src.cli database load-analytics --test-database --reset
```

#### F. Kiểm chứng

`git status` chỉ nên có file bạn chủ động sửa; test output không tạo tracked file.

#### G. Bài tập

1. So sánh coverage của `statistics.py` trước/sau khi thêm test.
2. Giải thích tại sao optional test skip trong core CI.
3. Đọc lỗi khi `REQUIRE_POSTGRES=1` nhưng DB tắt.

#### H. Hoàn thành bài này

- [ ] Biết coverage.
- [ ] Biết CI jobs.
- [ ] Biết optional skip.
- [ ] Biết strict integration.

#### I. Chuyển sang bài tiếp theo

Testing xong; chuyển sang Spark và HDFS.

---
# PHẦN 5 — SPARK, HDFS, CAPSTONE VÀ VẬN HÀNH

<a id="phase-20"></a>
## 21. Phase 20 — Apache Spark

### Mục tiêu phase

- Hiểu SparkSession, driver/executor, DataFrame, transformation/action.
- Chạy Spark local với sample deterministic.
- Dùng join, window, Spark SQL, Parquet.
- Hiểu dedup deterministic, bounded Pandas validation và append-only DB.
- Không nhầm `local[*]` với cluster phân tán.

### Kiến thức cần học

- **SparkSession** là entry point.
- **Driver** lập plan; **executor** chạy task.
- **Transformation** lazy; **action** trigger.
- **Partition** là đơn vị xử lý; **shuffle** là redistribution.
- **Spark SQL** dùng Catalyst.
- **Parquet** là columnar.

### Source code cần đọc

| File | Symbol |
|---|---|
| `src/distributed/spark.py` | `SparkConfig`, `create_spark_session`, `read_spark`, `write_spark` |
| `src/distributed/spark.py` | `deduplicate`, `filter_frame`, `fill_missing`, `drop_nulls`, `cast_columns` |
| `src/distributed/spark.py` | `aggregate`, `join_frames`, `window_analysis`, `spark_sql`, `to_pandas_small` |
| `src/distributed/pipeline.py` | `run_distributed_pipeline` |
| `examples/spark_etl.py` | Runnable local ETL |
| `tests/test_spark.py` | 10 tests |
| `docs/BIGDATA.md` | Lý thuyết và setup |

---

<a id="lab-50"></a>
### LAB 50 — SparkSession, DataFrame, transformations và actions

#### A. Mục tiêu

Khởi động Spark local, đọc CSV, chạy transformation và action.

#### B. Kiến thức cần hiểu

- `create_spark_session()` tạo hoặc reuse session.
- `read_spark` mặc định CSV header/inferSchema.
- `filter_frame`, `fill_missing`, `drop_nulls`, `cast_columns` trả DataFrame mới (lazy).
- `count()` là action.
- `to_pandas_small` chỉ collect bounded.

#### C. Source code cần đọc

`SparkConfig`, `create_spark_session`, `read_spark`, `filter_frame`, `cast_columns`, `fill_missing`, `drop_nulls`, `to_pandas_small`.

#### D. Thực hành từng bước

**Bước 1 — Cài optional:**

```bash
java -version
uv pip install --python .venv312/bin/python -r requirements-bigdata.txt
```

**Bước 2 — Chạy Python:**

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_50_spark_basics.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_50_spark_basics.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_50_spark_basics.py
> ```

```python
import os
from src.distributed.spark import SparkConfig, create_spark_session, read_spark, filter_frame, fill_missing

os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'
spark = create_spark_session(SparkConfig(master='local[2]', app_name='hands-on'))
try:
    df = read_spark(spark, 'examples/data/spark_etl_sample.csv', format='csv')
    print('rows', df.count())
    filtered = filter_frame(df, [{'column':'amount','op':'gte','value':20}])
    print('filtered', filtered.count())
    filled = fill_missing(df, {'amount': 0.0})
    print('nulls after fill', filled.filter('amount IS NULL').count())
finally:
    spark.stop()
```

#### E. Expected output

Sample có 10 dòng; filter `amount >= 20` còn 7 dòng (10 trừ 2 dòng amount 10.0/null? Sample: amounts 10,20,10,30,40,null,60,70,80,90; >=20 có 7: 20,30,40,60,70,80,90). Null amount còn 0 sau fill.

```text
rows 10
filtered 7
nulls after fill 0
```

#### F. Kiểm chứng

```bash
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m pytest tests/test_spark.py -v -m spark
```

`test_spark_transformations`, `test_parquet_roundtrip_local`.

#### G. Bài tập

1. Lọc `country == 'VN'`.
2. Cast `quantity` sang long.
3. Đổi `master='local[*]'`; quan sát nhưng không gọi là cluster.

#### H. Hoàn thành bài này

- [ ] Spark start.
- [ ] Biết transformation/action.
- [ ] Biết `count()` trigger.
- [ ] Biết bounded collect.

#### I. Chuyển sang bài tiếp theo

Đã có DataFrame; join/window/SQL/Parquet.

---

<a id="lab-51"></a>
### LAB 51 — Join, window, Spark SQL và Parquet

#### A. Mục tiêu

Dùng join, group, window, SQL, Parquet read-back.

#### B. Kiến thức cần hiểu

- `deduplicate(df)` exact rows deterministic; `deduplicate(subset, order_by)` bắt buộc order_by.
- `join_frames` chỉ allow join types an toàn.
- `window_analysis` hỗ trợ row_number/rank/running_sum/lag.
- `spark_sql` đăng ký temp view đã validate.
- `write_spark` ghi Parquet; đọc lại để verify.

#### C. Source code cần đọc

`deduplicate`, `aggregate`, `join_frames`, `window_analysis`, `spark_sql`, `write_spark`.

#### D. Thực hành từng bước

> **Cách thực thi LAB này (Cách A):** tạo `outputs/learning/lab_51_spark_sql.py`:
> ```bash
> mkdir -p outputs/learning && touch outputs/learning/lab_51_spark_sql.py
> ```
> Mở file bằng editor, dán lần lượt các block Python dưới đây theo đúng thứ tự,
> rồi chạy:
> ```bash
> .venv312/bin/python outputs/learning/lab_51_spark_sql.py
> ```

```python
import os, tempfile
from pathlib import Path
from src.distributed.spark import (
    SparkConfig, create_spark_session, read_spark, deduplicate,
    aggregate, join_frames, window_analysis, spark_sql, write_spark,
    to_pandas_small,
)

spark = create_spark_session(SparkConfig(master='local[2]', app_name='spark-lab'))
try:
    df = read_spark(spark, 'examples/data/spark_etl_sample.csv')
    print('input', df.count())
    print('exact dedup', deduplicate(df).count())
    print('by country ordered', deduplicate(df, subset=['country'], order_by='user_id').count())

    agg = aggregate(df, 'country', {'amount': ['sum','mean'], 'quantity':'sum'})
    left = df.select('user_id','country')
    right = df.select('user_id','amount')
    joined = join_frames(left, right, on='user_id', how='left')
    ranked = window_analysis(df, partition_by=['country'], order_by='amount', output='rank', operation='rank')
    df.createOrReplaceTempView('sample')
    sql = spark_sql(spark, 'SELECT country, COUNT(*) AS n FROM sample GROUP BY country')
    print('sql groups', to_pandas_small(sql).shape[0])

    out = Path(tempfile.mkdtemp()) / 'parquet'
    write_spark(agg, out, format='parquet', mode='overwrite')
    back = read_spark(spark, out, format='parquet')
    print('parquet rows', back.count(), 'columns', back.columns)
finally:
    spark.stop()
```

#### E. Expected output

```text
input 10
exact dedup 9
by country ordered 3
sql groups 3
parquet rows 3
```

`aggregate` theo country có 3 nhóm; `rank` thêm cột; join giữ 10 dòng (left). Parquet rows bằng số nhóm.

#### F. Kiểm chứng

```bash
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m pytest tests/test_spark.py -v -m spark -k 'transformations or dedup or parquet or sql'
```

#### G. Bài tập

1. Join với lookup country→region.
2. Tính running sum amount theo country.
3. Đổi `write_spark` mode `append`; xem hành vi/partition.

#### H. Hoàn thành bài này

- [ ] Biết join.
- [ ] Biết window.
- [ ] Biết Spark SQL.
- [ ] Biết Parquet.

#### I. Chuyển sang bài tiếp theo

Ghép thành ETL có validation và DB sink.

---

<a id="lab-52"></a>
### LAB 52 — Distributed ETL, validation và database sink

#### A. Mục tiêu

Chạy pipeline Spark trên sample deterministic và đọc validation.

#### B. Kiến thức cần hiểu

- Pipeline exact-dedup, drop null, aggregate, Spark SQL, Parquet read-back.
- Pandas comparison chỉ chạy dưới `comparison_max_rows`.
- Aggregate collect giới hạn `max_collect_rows`.
- DB sink append `etl_run_id`, `created_at`; không `replace`.
- `sql_comparison` so SQL với DataFrame aggregation.

#### C. Source code cần đọc

`run_distributed_pipeline`, `_pandas_equivalent`, `_compare_frames`, `_compare_counts`, `_spark_counts`, `_aggregate_sql`.

#### D. Thực hành từng bước

**Bước 1 — Chạy CLI example:**

```bash
SPARK_LOCAL_IP=127.0.0.1 SPARK_MASTER=local[2] \
  .venv312/bin/python -m examples.spark_etl
```

**Bước 2 — Chạy pipeline có PostgreSQL (tùy chọn, test DB):**

```bash
.venv312/bin/python - <<'PY'
from src.config import TEST_DATABASE_URL
from src.distributed.pipeline import run_distributed_pipeline
r = run_distributed_pipeline(
    'examples/data/spark_etl_sample.csv',
    'outputs/learning/spark-db',
    group_by=['country','acquisition_channel'],
    value_columns=['amount'],
    database_url=TEST_DATABASE_URL,
    database_table='learning_spark_metrics',
)
print(r['spark_rows'], r['dedup_rows'], r['prepared_rows'], r['aggregate_rows'])
print(r['comparison']['equivalent'], r['sql_comparison']['equivalent'])
print(r['database'])
PY
```

Lưu ý: bảng `learning_spark_metrics` append; chạy lại sẽ thêm dòng, không replace.

#### E. Expected output

```text
Input rows: 10
After exact dedup: 9
After null drop: 8
Aggregate rows: 6
Spark/Pandas equivalent: True
Spark SQL equivalent: True
Parquet rows read back: 6
```

Parquet directory: `outputs/examples/spark/aggregates`; `distributed_result.json` cùng thư mục.

#### F. Kiểm chứng

```bash
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m pytest tests/test_spark.py -v -m spark
```

Các test chứng minh expected counts, SQL equivalence, Parquet read-back, bounded skip, DB append (nếu PostgreSQL).

#### G. Bài tập

1. Đặt `comparison_max_rows=1`; xem comparison skipped.
2. Đặt `max_collect_rows=1`; xem collected=False.
3. Dùng `database_table` khác; chạy hai lần, đếm rows.

#### H. Hoàn thành bài này

- [ ] Biết deterministic dedup.
- [ ] Biết bounded comparison.
- [ ] Biết SQL/Parquet validation.
- [ ] Biết append-only DB.

#### I. Chuyển sang bài tiếp theo

ETL local xong; chuyển sang HDFS để lưu dữ liệu phân tán.

---

<a id="phase-21"></a>
## 22. Phase 21 — Hadoop HDFS

### Mục tiêu phase

- Hiểu Hadoop/HDFS/NameNode/DataNode.
- Chạy cluster local optional.
- Upload/download/list/mkdir/text read/write.
- Spark đọc/ghi HDFS.
- Chạy end-to-end CSV → HDFS → Spark SQL → Parquet.

### Kiến thức cần học

- HDFS là distributed filesystem; NameNode giữ metadata, DataNode giữ block.
- Block và replication.
- URI `hdfs://namenode:9000/path`.
- Hadoop FileSystem client qua Spark JVM.
- Docker Desktop/WSL networking có thể chặn DataNode IP.

### Source code cần đọc

| File | Symbol |
|---|---|
| `docker-compose.hdfs.yml` | NameNode/DataNode services |
| `src/distributed/hdfs.py` | `HDFSConfig`, `HDFSClient`, `hdfs_action` |
| `examples/spark_hdfs_etl.py` | End-to-end |
| `scripts/verify_hdfs_in_container.sh` | Container-network verification |
| `docs/BIGDATA.md` | Lý thuyết/setup |

---

<a id="lab-53"></a>
### LAB 53 — HDFS cluster và HDFS client

#### A. Mục tiêu

Khởi động NameNode/DataNode và dùng client thật.

#### B. Kiến thức cần hiểu

- HDFS cluster cần cả NameNode và DataNode healthy.
- NameNode UI ở `9870`, RPC `9000`.
- `HDFSClient` dùng `spark._jvm.org.apache.hadoop.fs.FileSystem`.
- `copy_from_local`/`copy_to_local`, `write_text`/`read_text`, `list(..., recursive=True)`, `mkdirs`.
- `delete` từ chối root.

#### C. Source code cần đọc

`HDFSConfig.from_env`, `validate`, `HDFSClient` methods, `hdfs_action`, script.

#### D. Thực hành từng bước

**Bước 1 — Start:**

```bash
docker compose -f docker-compose.hdfs.yml up -d
docker compose -f docker-compose.hdfs.yml ps
curl -fs http://localhost:9870/
```

**Bước 2 — Kiểm tra cluster và DataNode đã registered:**

```bash
docker compose -f docker-compose.hdfs.yml ps
docker compose -f docker-compose.hdfs.yml exec namenode \
  hdfs dfsadmin -report
```

Output phải có:

```text
Live datanodes (1):
Name: ...:9866
Hostname: ...
Decommission Status : Normal
```

Nếu `Live datanodes (0)` hoặc DataNode chưa healthy, **không chạy E2E**;
đợi thêm, xem log DataNode và kiểm tra lại. NameNode UI sống chưa đủ để kết
luận HDFS sẵn sàng.

**Bước 3 — Chờ DataNode registered rồi mới chạy verification:**

```bash
READY=0
for i in $(seq 1 60); do
  if docker compose -f docker-compose.hdfs.yml exec -T namenode \
      hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (1)'; then
    echo "DataNode registered after ${i} checks"
    READY=1
    break
  fi
  sleep 2
done
if [ "$READY" -ne 1 ]; then
  echo "DataNode is not registered; stop here."
  docker compose -f docker-compose.hdfs.yml logs datanode
  exit 1
fi
docker compose -f docker-compose.hdfs.yml exec -T namenode \
  hdfs dfsadmin -report | sed -n '/Live datanodes/,+8p'

./scripts/verify_hdfs_in_container.sh
```

Nếu vòng lặp kết thúc mà vẫn chưa thấy `Live datanodes (1)`, script dừng và
không chạy E2E. Script chạy 2 live HDFS tests và `examples.spark_hdfs_etl`
trong Docker network.

**Bước 4 — Phân biệt Java:**

- Java trên WSL là Java 17 dùng bởi PySpark client.
- Container HDFS dùng image Hadoop 3.2.1 với Java 8 bên trong image.
- Đây là hai runtime khác nhau; không cần ép container dùng Java 17.
- Kiểm tra nếu cần:
  ```bash
  docker compose -f docker-compose.hdfs.yml exec namenode java -version
  ```
  Có thể thấy `1.8.0...` trong container; điều này bình thường với image đã pin.
  Spark client trên WSL vẫn phải dùng Java 17.

**Bước 5 — Dừng:**

```bash
docker compose -f docker-compose.hdfs.yml down
```

Không thêm `-v` nếu không muốn xóa volume.

#### E. Expected output

```text
tests/test_spark.py::test_hdfs_real_integration PASSED
tests/test_spark.py::test_hdfs_spark_sql_parquet_end_to_end PASSED
2 passed, 7 deselected
```

Example in `checks`:

```json
{
  "input_rows_10": true,
  "dedup_rows_9": true,
  "prepared_rows_8": true,
  "aggregation_rows_6": true,
  "expected_aggregates": true,
  "parquet_exists": true
}
```

#### F. Kiểm chứng

```bash
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m pytest tests/test_spark.py -v -m 'spark and not hdfs'
```

Local `file://` test kiểm tra client plumbing, không thay thế HDFS live.

#### G. Bài tập

1. Đọc `HDFSClient.list(..., recursive=True)`.
2. Upload một file nhỏ rồi download lại.
3. Giải thích vì sao `file://` test không đủ để claim HDFS verified.

#### H. Hoàn thành bài này

- [ ] Biết NameNode/DataNode.
- [ ] Biết HDFS URI.
- [ ] Biết client methods.
- [ ] Biết WSL limitation.
- [ ] Biết teardown.

#### I. Chuyển sang bài tiếp theo

Client hoạt động; ghép Spark SQL và Parquet trong HDFS.

---

<a id="lab-54"></a>
### LAB 54 — CSV → HDFS → Spark SQL → Parquet

#### A. Mục tiêu

Chạy end-to-end chính xác với expected results.

#### B. Kiến thức cần hiểu

- Input CSV được upload lên HDFS.
- Spark đọc HDFS → exact dedup → drop null → SQL group.
- Output Parquet partition theo country nằm trong HDFS.
- Đọc lại Parquet để verify row count/schema.
- HDFS listing recursive để thấy part files.

#### C. Source code cần đọc

`examples/spark_hdfs_etl.py` toàn bộ; `EXPECTED` dict; `run_example`; `checks`.

#### D. Thực hành từng bước

**Bước 1 — Chạy cluster + example bằng script:**

```bash
./scripts/verify_hdfs_in_container.sh
```

Hoặc trong network:

```bash
HDFS_URI=hdfs://namenode:9000 \
  .venv312/bin/python -m examples.spark_hdfs_etl
```

**Bước 2 — Đọc JSON output.** Xác định:
- input 10; dedup 9; prepared 8; aggregation 6.
- `schema.amount_sum = double`.
- `aggregations` có 6 key.
- `hdfs_listing` có `_SUCCESS` và 3 partition country.
- `checks` all true.

**Bước 3 — Kiểm tra HDFS path:**

```bash
docker compose -f docker-compose.hdfs.yml exec namenode \
  hdfs dfs -ls -R /data-audit-pipeline/spark-hdfs-example/output
```

#### E. Expected output

Tổng hợp:

```text
VN/organic: rows=2, sum=80.0, mean=40.0
VN/paid: rows=1, sum=20.0, mean=20.0
US/organic: rows=1, sum=30.0, mean=30.0
US/paid: rows=2, sum=120.0, mean=60.0
UK/referral: rows=1, sum=60.0, mean=60.0
UK/organic: rows=1, sum=90.0, mean=90.0
```

Parquet output:

```text
.../aggregates.parquet/
  _SUCCESS
  country=UK/part-....snappy.parquet
  country=US/part-....snappy.parquet
  country=VN/part-....snappy.parquet
```

Tên part file, timestamp và kích thước là dynamic.

#### F. Kiểm chứng

```bash
HDFS_URI=hdfs://namenode:9000 REQUIRE_HDFS=1 \
  .venv312/bin/python -m pytest tests/test_spark.py -v -m hdfs
```

#### G. Bài tập

1. Thêm partition theo `acquisition_channel`; xem directory.
2. Đổi sample amount để expected thay đổi; cập nhật assertion.
3. Đọc Parquet trong HDFS bằng `client.read_spark`.
4. Giải thích tại sao không dùng `collect()` toàn bộ dataset.

#### H. Hoàn thành bài này

- [ ] Upload CSV lên HDFS.
- [ ] Spark SQL aggregation đúng.
- [ ] Parquet trong HDFS đọc lại được.
- [ ] Biết expected counts/schema.
- [ ] Biết WSL container-network limitation.

#### I. Chuyển sang bài tiếp theo

Bạn đã đi hết stack; capstone kiểm tra năng lực tự triển khai.

---

<a id="phase-22"></a>
## 23. Phase 22 — Final capstone

### Mục tiêu phase

Tự làm một bài end-to-end không có lời giải chi tiết.

---

<a id="lab-55"></a>
### LAB 55 — Capstone tự triển khai

#### A. Mục tiêu

Nhận một CSV mới, tự chọn cleaning/EDA/statistics/DB/Spark/HDFS và viết technical summary.

#### B. Bài toán

Bạn nhận một CSV mới chưa từng phân tích. Tạo file:

```text
outputs/learning/capstone/raw_orders.csv
```

Schema tối thiểu:

```text
order_id,customer_id,order_date,region,channel,amount,quantity,status
```

Yêu cầu:
- Có ít nhất 500 dòng.
- Có missing values.
- Có duplicate `order_id`.
- Có ít nhất một invalid date.
- Có amount âm hoặc outlier.
- Có category `status`, `region`, `channel`.

Bạn có thể tạo dữ liệu bằng Pandas, từ `data/synthetic/transactions.csv`, hoặc một nguồn công khai **không chứa dữ liệu nhạy cảm**. Không dùng dữ liệu production.

#### C. Deliverables bắt buộc

1. `outputs/learning/capstone/raw_orders.csv`
2. `outputs/learning/capstone/cleaned_orders.parquet`
3. `outputs/learning/capstone/eda/eda_report.html`
4. `outputs/learning/capstone/eda/eda_report.json`
5. `outputs/learning/capstone/eda/eda_report.md`
6. `outputs/learning/capstone/charts/` (ít nhất 5 chart)
7. `outputs/learning/capstone/technical_summary.md`
8. PostgreSQL table trên **test database** với dữ liệu cleaned.
9. Ít nhất 3 SQL query (JOIN/GROUP/CTE hoặc window).
10. Optional: Spark Parquet/HDFS output.

#### D. Thực hành theo thứ tự

1. Inspect dữ liệu bằng `read_dataset`; ghi shape/schema/warnings.
2. Ingest vào workspace hoặc đọc trực tiếp.
3. Infer schema; ghi semantic type và lý do.
4. Quality: completeness, uniqueness, validity, consistency, timeliness.
5. Clean: missing, duplicate, date, amount range, normalize.
6. Transform: filter/sort/group/join với một lookup table.
7. Feature: datetime, numeric transform, one-hot/frequency/group.
8. Optimize memory; ghi before/after.
9. Descriptive statistics + correlation.
10. Chọn một hypothesis test phù hợp; nêu assumption/limitation.
11. Outlier detection IQR/z-score.
12. Auto-EDA với target/date column.
13. Generate charts static/interactive.
14. Generate HTML/JSON/Markdown report.
15. Load cleaned vào PostgreSQL test database.
16. Viết SQL analytics và so sánh ít nhất một kết quả với Pandas.
17. Chạy Spark ETL trên cùng logical dataset (optional).
18. Lưu Parquet lên HDFS nếu có cluster.
19. Verify counts/schema/output paths.
20. Viết technical summary.

#### E. Acceptance criteria

- [ ] Raw input tồn tại và synthetic/anonymized.
- [ ] Cleaning report chứng minh mọi record bị remove/convert.
- [ ] Cleaned Parquet đọc lại được.
- [ ] Có ít nhất 500 dòng cleaned.
- [ ] EDA report có overview/schema/quality/insights/charts.
- [ ] JSON strict, không NaN/Infinity.
- [ ] HTML mở được và escape dữ liệu.
- [ ] PostgreSQL chỉ dùng test DB.
- [ ] SQL query chạy thật, không dùng Pandas thay thế.
- [ ] Spark/HDFS nếu chạy phải có output/verification thực; nếu không chạy, ghi rõ.
- [ ] Technical summary nêu limitation và không claim causality.

#### F. Câu hỏi kỹ thuật phải trả lời

1. Vì sao chọn cleaning strategy đó?
2. Missingness có khả năng informative không?
3. Duplicate key ảnh hưởng revenue/conversion thế nào?
4. Schema inference có cột nào sai/ambiguous?
5. Hypothesis test có assumption gì?
6. Effect size và CI nói gì ngoài p-value?
7. Sampling trong EDA ảnh hưởng kết quả nào?
8. Join có fan-out không? Bạn phát hiện bằng gì?
9. Memory optimization có làm mất precision không?
10. SQL và Pandas có cùng kết quả không? Chênh lệch do đâu?
11. Spark local khác cluster ở đâu?
12. HDFS output thực sự nằm ở đâu?

#### G. Bài tập mở rộng

1. So sánh Pandas và SQL cho 3 metric.
2. So sánh Pandas và Spark cho cùng aggregation.
3. Thêm data quality rule mới và regression test.

#### H. Hoàn thành bài này

- [ ] Có đủ deliverables.
- [ ] Chạy được lệnh từ một terminal mới.
- [ ] Có verification/limitations.
- [ ] Không dùng dữ liệu production.

#### I. Kết thúc

Bạn đã đi qua ingestion → cleaning → transform → feature → stats → EDA → visualization → report → DB/SQL → API/dashboard → Spark/HDFS. Đây là năng lực cần chứng minh khi phỏng vấn.

---

<a id="troubleshooting"></a>
## 24. Troubleshooting

Mỗi mục gồm dấu hiệu, nguyên nhân, lệnh kiểm tra, cách sửa và xác minh.

### 24.1. Python version sai

- **Dấu hiệu:** `.venv312/bin/python --version` không phải 3.12.x; import lỗi do wheel.
- **Nguyên nhân:** tạo venv bằng interpreter khác hoặc dùng Python hệ thống.
- **Kiểm tra:**
  ```bash
  .venv312/bin/python -c 'import sys; print(sys.executable, sys.version)'
  cat .venv312/pyvenv.cfg
  ```
- **Sửa:** tạo `.venv312` bằng `uv venv --python 3.12 --seed .venv312`.
- **Xác minh:** `.venv312/bin/python --version && .venv312/bin/python -m pip check`.

### 24.2. `.venv312` không hoạt động

- **Dấu hiệu:** executable không tồn tại hoặc interpreter lỗi.
- **Nguyên nhân:** venv bị move/khác user.
- **Kiểm tra:** `ls -l .venv312/bin/python`; `cat .venv312/pyvenv.cfg`.
- **Sửa:** tạo lại venv mới, không xóa `.venv` cũ nếu còn dùng.
- **Xác minh:** `uv pip install --python .venv312/bin/python -r requirements-dev.txt`.

### 24.3. uv không tìm thấy Python

- **Dấu hiệu:** `uv python find 3.12` lỗi.
- **Sửa:** `uv python install 3.12`; kiểm tra `uv python list`.
- **Xác minh:** `uv python find 3.12`.

### 24.4. Dependency conflict

- **Dấu hiệu:** resolver conflict; `pip check` báo broken.
- **Nguyên nhân:** cài package ngoài requirements hoặc mix NumPy/PyArrow sai.
- **Kiểm tra:** `.venv312/bin/python -m pip check`; `pip list`.
- **Sửa:** cài lại đúng requirements; PyArrow phải 18.1.0 với NumPy 1.26.4.
- **Xác minh:** `pip check` sạch và import pandas/pyarrow.

### 24.5. Docker daemon không chạy

- **Dấu hiệu:** `docker compose ps` báo cannot connect.
- **Sửa:** mở Docker Desktop, bật WSL integration, `docker info`.
- **Xác minh:** `docker compose up -d db`.

### 24.6. Port 5432 bị chiếm

- **Dấu hiệu:** container db không start hoặc kết nối nhầm server.
- **Kiểm tra:** `ss -ltn '( sport = :5432 )'`; `docker compose ps`.
- **Sửa:** stop service chiếm port hoặc đổi host port; không kill process lạ khi chưa xác định.
- **Xác minh:** `docker compose exec db pg_isready -U postgres`.

### 24.7. `DATABASE_URL` sai

- **Dấu hiệu:** auth failed / database không tồn tại.
- **Kiểm tra:** `.venv312/bin/python -m src.cli database health`; `cat .env`.
- **Sửa:** host `localhost` khi chạy WSL; host `db` khi trong Compose.
- **Xác minh:** health `ok: true`.

### 24.8. Không kết nối PostgreSQL

- **Kiểm tra:** `docker compose ps`; `pg_isready`; health.
- **Sửa:** start db; kiểm tra user/password/db name; không dùng URL Docker `db` từ host.
- **Xác minh:** `SELECT 1` qua health.

### 24.9. `TEST_DATABASE_URL` trỏ nhầm DB

- **Dấu hiệu:** test reset từ chối hoặc muốn xóa dev.
- **Nguyên nhân:** database name không chứa `test`.
- **Kiểm tra:** `echo $TEST_DATABASE_URL`; `src/config.py`.
- **Sửa:** trỏ `audit_pipeline_test`.
- **Xác minh:** `.venv312/bin/python -m pytest tests/test_db.py -v -m postgres`.

### 24.10. Java không tìm thấy

- **Dấu hiệu:** PySpark báo Java gateway/process.
- **Kiểm tra:** `java -version`, `echo $JAVA_HOME`.
- **Sửa:** cài OpenJDK 17; set `JAVA_HOME` nếu cần.
- **Xác minh:** `java -version` ≥17.

### 24.11. PySpark không khởi động

- **Dấu hiệu:** `BigDataDependencyError` hoặc JVM error.
- **Kiểm tra:** `pip show pyspark`; Java; `SPARK_LOCAL_IP`.
- **Sửa:** `uv pip install -r requirements-bigdata.txt`; set `SPARK_LOCAL_IP=127.0.0.1`.
- **Xác minh:** `SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m examples.spark_etl`.

### 24.12. Spark gateway/Python worker error

- **Dấu hiệu:** `Python worker failed to connect`.
- **Nguyên nhân:** `PYSPARK_PYTHON` trỏ interpreter không tồn tại.
- **Kiểm tra:** `echo $PYSPARK_PYTHON`; `SparkConfig.python_executable`.
- **Sửa:** dùng `.venv312/bin/python` hoặc để `sys.executable`; set biến môi trường.
- **Xác minh:** chạy lại Spark test.

### 24.13. Spark memory/shuffle

- **Dấu hiệu:** OOM, quá nhiều shuffle.
- **Nguyên nhân:** collect lớn, partition ít, join lớn.
- **Sửa:** `max_collect_rows`, tăng `shuffle_partitions`, filter/projection, Parquet, driver memory.
- **Xác minh:** xem `timings`, `collected_aggregates`, `spark_pdf` bounded.

### 24.14. NameNode không healthy

- **Kiểm tra:** `docker compose -f docker-compose.hdfs.yml ps`; logs namenode; `curl :9870`.
- **Sửa:** chờ healthy; restart service; không xóa volume.
- **Xác minh:** `curl -fs http://localhost:9870/`.

### 24.15. DataNode không kết nối

- **Dấu hiệu:** NameNode reachable nhưng Spark đọc HDFS timeout tới port 9866.
- **Nguyên nhân:** DataNode advertise internal Docker IP; WSL không route.
- **Sửa:** dùng `./scripts/verify_hdfs_in_container.sh`; Linux host có thể set `HDFS_USE_DATANODE_HOSTNAME=0`.
- **Xác minh:** script 2 HDFS tests + example pass.

### 24.16. Docker Desktop/WSL networking

- **Dấu hiệu:** `localhost:9000` sống nhưng `172.x:9866` timeout.
- **Sửa:** chạy client trong container network; không cố sửa bằng `file://` rồi claim HDFS.
- **Xác minh:** HDFS E2E checks all true.

### 24.17. Report thiếu chart assets

- **Dấu hiệu:** HTML mở nhưng ảnh broken.
- **Nguyên nhân:** move HTML ra khỏi output dir hoặc chart path relative.
- **Sửa:** mở report tại chỗ; dùng `build_full_eda_report`; giữ `charts/` cạnh report.
- **Xác minh:** JSON `charts.static[].relative_path` tồn tại; mở file.

### 24.18. API upload lỗi

- **Dấu hiệu:** 400/415/413/500.
- **Kiểm tra:** file extension, size, server logs, `curl -v`.
- **Sửa:** dùng CSV/XLSX/JSON/JSONL/Parquet; dưới `MAX_UPLOAD_BYTES`; API phải được start.
- **Xác minh:** upload trả 201 và `dataset_id`.

### 24.19. Streamlit không mở

- **Dấu hiệu:** connection refused/port conflict.
- **Kiểm tra:** process, port 8501.
- **Sửa:** `.venv312/bin/python -m streamlit run dashboard/app.py --server.port 8502`.
- **Xác minh:** mở URL hiển thị.

---

<a id="appendix"></a>
## 25. Phụ lục

### 25.1. Command cheat sheet

```bash
# environment
.venv312/bin/python --version
.venv312/bin/python -m pip check

# tests
.venv312/bin/python -m pytest tests/ -v
REQUIRE_POSTGRES=1 .venv312/bin/python -m pytest tests/ -v
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m pytest tests/test_spark.py -v -m 'spark and not hdfs'

# legacy CLI
.venv312/bin/python -m src.cli quality
.venv312/bin/python -m src.cli profile
.venv312/bin/python -m src.cli anomalies --column salary
.venv312/bin/python -m src.cli funnel
.venv312/bin/python -m src.cli experiment
.venv312/bin/python -m src.cli business
.venv312/bin/python -m src.pipeline --strict-db

# ingest/clean/EDA/report
.venv312/bin/python -m src.cli ingest --input data/synthetic/transactions.csv --format csv
.venv312/bin/python -m src.cli clean --input data/synthetic/transactions.csv --config /tmp/clean.json
.venv312/bin/python -m src.cli eda --input data/synthetic/transactions.csv
.venv312/bin/python -m src.cli visualize --input data/synthetic/transactions.csv --output-dir outputs/learning/charts --interactive
.venv312/bin/python -m src.cli report --input data/synthetic/transactions.csv --output-dir outputs/learning/report --no-optional-profilers

# DB/SQL
.venv312/bin/python -m src.cli database health
.venv312/bin/python -m src.cli database init
.venv312/bin/python -m src.cli database inspect
.venv312/bin/python -m src.cli database load-analytics --test-database --reset
.venv312/bin/python -m src.cli database all-queries --test-database

# API/dashboard
.venv312/bin/python -m uvicorn api.main:app --reload
.venv312/bin/python -m streamlit run dashboard/app.py

# Spark/HDFS
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python -m examples.spark_etl
docker compose -f docker-compose.hdfs.yml up -d
./scripts/verify_hdfs_in_container.sh
docker compose -f docker-compose.hdfs.yml down
```

### 25.2. Source symbol map

| Chủ đề | File | Symbol chính |
|---|---|---|
| Ingestion | `src/ingestion/core.py` | `read_dataset`, `write_dataframe`, `detect_format` |
| Readers | `src/ingestion/readers.py` | reader từng format, `sniff_delimiter` |
| Schema | `src/schema.py` | `infer_schema`, `infer_column_schema` |
| Cleaning | `src/cleaning.py` | `clean_dataframe`, `CleaningConfig`, `CleaningReport` |
| Transform | `src/transforms.py` | `filter_rows`, `groupby_aggregate`, `merge_frames`, `pivot_frame` |
| Features | `src/features.py` | `add_datetime_features`, `apply_feature_config` |
| Memory | `src/optimization.py` | `optimize_dataframe`, `chunked_aggregate` |
| Quality | `src/quality.py` | `completeness`, `validity`, `run_quality_checks` |
| Profiling | `src/profiling.py` | `profile_column`, `profile_dataset` |
| Statistics | `src/statistics.py` | `descriptive_stats`, `two_sample_ttest`, `linear_regression` |
| Anomaly | `src/anomaly.py` | `detect_anomalies`, `detect_multicolumn_anomalies` |
| EDA | `src/eda.py` | `analyze_dataset`, `EDAConfig` |
| Insights | `src/insights.py` | `generate_insights` |
| Visualization | `src/visualization.py` | `generate_standard_charts`, `save_histogram` |
| Reporting | `src/report.py` | `build_eda_report`, `build_full_eda_report` |
| Profilers | `src/profiler_adapters.py` | `generate_optional_reports` |
| Serialization | `src/serialization.py` | `to_jsonable`, `dumps_json` |
| DB | `src/db.py` | `get_engine`, `write_dataframe`, `transaction` |
| SQL | `src/sql_analytics.py` | `ensure_analytics_schema`, `run_query` |
| Business | `src/business.py` | `segment_value`, `channel_efficiency` |
| Funnel | `src/funnel.py` | `funnel_counts`, `cohort_retention` |
| Experiment | `src/experiment.py` | `experiment_summary` |
| Workspace | `src/datasets.py` | `DatasetWorkspace` |
| Services | `src/services.py` | `*_dataset`, `_execute` |
| CLI | `src/cli.py` | `build_parser`, `main` |
| Legacy pipeline | `src/pipeline.py` | `run_pipeline` |
| API | `api/main.py` | `create_app`, routes |
| Dashboard | `dashboard/app.py` | Streamlit app |
| Spark | `src/distributed/spark.py` | `create_spark_session`, `deduplicate` |
| Spark ETL | `src/distributed/pipeline.py` | `run_distributed_pipeline` |
| HDFS | `src/distributed/hdfs.py` | `HDFSClient`, `HDFSConfig` |

### 25.3. Test map

| Module | Test |
|---|---|
| ingestion | `tests/test_ingestion.py` |
| cleaning | `tests/test_cleaning.py` |
| transforms | `tests/test_transforms.py` |
| features | `tests/test_features.py` |
| optimization | `tests/test_optimization.py` |
| quality/profiling | `tests/test_quality.py`, `tests/test_profiling.py` |
| statistics/anomaly | `tests/test_statistics*.py`, `tests/test_anomaly.py` |
| EDA/reporting | `tests/test_eda.py`, `tests/test_reporting.py` |
| serialization | `tests/test_serialization.py` |
| DB/SQL | `tests/test_db.py`, `tests/test_sql_analytics.py` |
| API | `tests/test_api.py` |
| CLI/pipeline | `tests/test_cli.py`, `tests/test_pipeline.py` |
| dashboard | `tests/test_dashboard.py` |
| Spark/HDFS | `tests/test_spark.py` |
| regressions | `tests/test_regressions.py` |
| optional profilers | `tests/test_profiler_adapters.py` |
| MySQL | `tests/test_mysql.py` |

### 25.4. Glossary

| Thuật ngữ | Nghĩa trong project |
|---|---|
| Ingestion | Đọc file thành DataFrame + metadata/schema |
| Schema inference | Suy luận semantic type có evidence |
| Cleaning audit | Report ghi mọi thay đổi/loại bỏ |
| Semantic type | numeric/boolean/datetime/categorical/text |
| Feature | Cột dẫn xuất từ dữ liệu gốc |
| Downcast | Giảm dtype để tiết kiệm RAM |
| Chunking | Đọc/aggregate theo từng phần |
| EDA | Exploratory Data Analysis |
| Insight | Kết luận rule-based có evidence |
| Run | Một lần thực thi service, có run_id/status/artifacts |
| Dataset workspace | Vùng lưu raw/prepared/cleaned/report an toàn |
| CTE | Common Table Expression |
| Window function | Hàm tính trên partition/order |
| Driver | Tiến trình điều khiển Spark |
| Executor | Tiến trình chạy task Spark |
| Shuffle | Trao đổi dữ liệu giữa partition |
| NameNode | Quản lý metadata HDFS |
| DataNode | Lưu block HDFS |
| Replication | Số bản sao block |
| Synthetic data | Dữ liệu sinh bằng code, không phải thật |

### 25.5. Tài liệu liên quan

- [`../README.md`](../README.md)
- [`SETUP.md`](SETUP.md)
- [`BIGDATA.md`](BIGDATA.md)
- [`ARCHITECTURE.md`](ARCHITECTURE.md)
- [`DATASET_GUIDE.md`](DATASET_GUIDE.md)
- [`API.md`](API.md)
- [`LEARNING_GUIDE.md`](LEARNING_GUIDE.md)
- [`JD_COVERAGE_MATRIX.md`](JD_COVERAGE_MATRIX.md)
- [`BENCHMARK_RESULTS.md`](BENCHMARK_RESULTS.md)

---

## Kết luận giáo trình

Bạn đã có một lộ trình thực hành đầy đủ từ terminal đến Spark/HDFS. Điều quan trọng không phải chạy hết lệnh một lần, mà là với mỗi LAB:

1. Đọc đúng source symbol.
2. Viết code nhỏ.
3. Chạy và đọc output thật.
4. Chạy test tương ứng.
5. Ghi lại limitation.

Khi hoàn thành capstone, bạn có thể giải thích **tại sao** project hoạt động, không chỉ **project làm gì**.

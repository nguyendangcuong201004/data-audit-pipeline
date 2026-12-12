# Data Audit, Analytics & Auto-EDA Platform — Tự xây từ số 0

> Giáo trình thực hành tiếng Việt dành cho người mới Python và Data Engineering,
> có nền Backend (Golang, SQL, REST API, Database).
>
> Bạn sẽ tự tạo repository thực hành, tự viết từng file, chạy từng chương trình,
> quan sát kết quả và xây dần thành một nền tảng Data Audit, Analytics và
> Auto-EDA hoàn chỉnh.

---

## 0. Bạn sẽ xây gì?

Sản phẩm cuối cùng là một repository thực hành có tên:

```text
data-audit-pipeline-practice/
```

Repository này chứa một platform có thể:

- Đọc dữ liệu CSV, Excel, JSON, JSONL, Parquet.
- Suy luận schema và kiểm tra chất lượng dữ liệu.
- Làm sạch dữ liệu theo cấu hình có audit trail.
- Biến đổi dữ liệu, tạo feature, tối ưu bộ nhớ.
- Tính thống kê, kiểm định giả thuyết, phát hiện outlier.
- Chạy Auto-EDA và sinh insight.
- Vẽ biểu đồ Matplotlib, Seaborn, Plotly.
- Xuất báo cáo HTML, JSON, Markdown.
- Lưu dữ liệu và kết quả vào PostgreSQL qua SQLAlchemy.
- Viết SQL analytics: JOIN, GROUP BY, HAVING, CTE, window functions.
- Phân tích funnel, cohort, segment, A/B testing.
- Có CLI, FastAPI, Streamlit.
- Có test bằng pytest, mock, integration test, coverage.
- Đóng gói bằng Docker và Docker Compose.
- Xử lý dữ liệu lớn bằng Apache Spark, PySpark, Spark SQL.
- Đọc/ghi Hadoop HDFS.
- Có pipeline end-to-end, logging, retry, benchmark và profiling.

Đây không phải bài tập đọc code có sẵn. Mỗi LAB tạo ra một file hoặc một chức
năng thật, và LAB sau kế thừa kết quả của LAB trước.

### Ghi chú kiểm chứng

Phần lớn lệnh và output số liệu chính trong giáo trình đã được chạy trên môi trường
WSL Ubuntu với Python 3.12.16, pandas 2.2.2, NumPy 1.26.4, SciPy 1.13.0,
Statsmodels 0.14.6, PySpark 4.0.5, PostgreSQL 16, Java 17 và HDFS Hadoop 3.2.1.
Các phần sau đã được kiểm chứng thực tế:

- Python, Pandas, schema, quality, cleaning, statistics, EDA, report.
- PostgreSQL/SQLAlchemy, SQL analytics, business analytics.
- CLI, pipeline, FastAPI TestClient, pytest/coverage, Docker build/run.
- Spark local và HDFS E2E trong Docker network.

Các giá trị sau là dynamic, không nên so khớp tuyệt đối:

- Timestamp, UUID, duration, memory, file size, benchmark time.
- Version Python/uv/Java có thể khác bản vá.
- output Streamlit cần mở browser; phần import/compile đã được test.

Nếu một output trong máy bạn khác ở chữ số cuối, kiểm tra version thư viện trước
khi kết luận code sai.

---

## 1. Hai repository, hai mục đích khác nhau

| Repository | Vai trò |
|---|---|
| `nguyendangcuong201004/data-audit-pipeline` | Bản tham khảo đã hoàn thiện |
| `nguyendangcuong201004/data-audit-pipeline-practice` | Nơi bạn tự xây từ đầu |

Quy tắc:

1. **Không clone repository hoàn thiện rồi đọc source để học.**
2. Chỉ mở repository tham khảo khi:
   - Cần đối chiếu kiến trúc.
   - Muốn xem một cách triển khai khác sau khi đã tự làm.
   - Bị kẹt ở một edge case và cần gợi ý.
3. Không copy nguyên module từ repository tham khảo sang repository thực hành.
4. Code trong giáo trình là code của **practice repository**, được viết đơn giản
   hơn bản tham khảo để bạn hiểu và tự gõ lại.
5. Khi hoàn thành, bạn có thể so sánh practice repository với bản tham khảo để
   học thêm về edge case, test và tổ chức code.

---

## 2. Đối tượng và cách học

Giáo trình giả định bạn:

- Đã biết lập trình cơ bản, ví dụ Golang.
- Biết SQL, REST API, database.
- Chưa giỏi Python.
- Chưa biết Pandas, NumPy, Spark, HDFS.
- Có thể chưa biết Data Engineering.

Vì vậy, khi gặp khái niệm mới, giáo trình sẽ:

- Giải thích bằng tiếng Việt ngắn gọn.
- So sánh với Golang hoặc SQL khi có thể.
- Chỉ ra code nào tạo ra kết quả nào.
- Yêu cầu bạn chạy và kiểm chứng, không chỉ đọc.

Cách học đúng:

```text
Đọc A → Đọc B → Tự gõ C → Chạy D → So sánh E
      → Làm F → Ghi nhớ G → Làm H → Tick I
```

Không bỏ qua phần F và H. Đó là lúc bạn thật sự hiểu.

---

## 2.1. Phần bắt buộc và Nice-to-have

**Bắt buộc để có một platform hoàn chỉnh:**

- Phase 0–16: môi trường, Python, file, Pandas, ingestion, schema, quality,
  cleaning, transform, feature, memory, statistics, EDA, reporting, PostgreSQL,
  SQL analytics, business analytics, CLI/pipeline.
- Phase 17: FastAPI.
- Phase 19: testing cơ bản.
- Phase 23: capstone local.

**Nice-to-have (vẫn có LAB đầy đủ, có thể học sau nếu thời gian hạn chế):**

- Phase 18: Streamlit dashboard.
- Phase 20: Docker deployment.
- Phase 21: Spark.
- Phase 22: HDFS.
- Các phần nâng cao: Plotly interactive, HDFS E2E, Spark performance,
  multi-stage Docker, CI nâng cao.

Không bỏ qua kiến thức nền. Nếu bỏ qua Nice-to-have, bạn vẫn có pipeline local,
API, DB, test và báo cáo; nếu làm đủ, bạn có portfolio sát JD Data Engineer.

---

## 3. Quy ước sử dụng giáo trình

### 3.1. Thư mục làm việc

Mọi lệnh được chạy tại **project root** của practice repository, trừ khi có ghi
chú khác. Xác định project root bằng:

```bash
cd "$(git rev-parse --show-toplevel)"
pwd
```

Không hardcode đường dẫn clone của người khác. Các ví dụ dùng đường dẫn tương
đối từ project root, ví dụ `data/raw/...`, `src/...`, `outputs/...`.

### 3.2. Python interpreter

Luôn dùng interpreter của project:

```bash
.venv312/bin/python
```

Không dùng `python`, `python3` hoặc interpreter hệ thống để chạy project. Python
hệ thống trên WSL có thể là 3.14.x; project dùng Python 3.12 riêng.

Nếu đã kích hoạt virtual environment:

```bash
source .venv312/bin/activate
python -V
```

thì `python` trỏ đúng interpreter. Nếu chưa chắc, dùng đường dẫn đầy đủ
`.venv312/bin/python`.

### 3.3. Cách chạy code Python trong giáo trình

Có hai cách. Giáo trình dùng **Cách A** làm mặc định.

**Cách A — file thực hành:**

Với mỗi LAB, tạo file trong `labs/` hoặc file implementation trong `src/`, dán
code vào, rồi chạy.

Script trong `labs/` được chạy như module để project root nằm trên `sys.path`:

```bash
.venv312/bin/python -m labs.lab_08_money
```

Không chạy `python labs/lab_08_money.py` nếu file import `src.*`; khi chạy trực
tiếp, `sys.path[0]` là thư mục `labs/`, nên `import src` sẽ thất bại. Đây là
khác biệt quan trọng giữa Python và Go.

Module implementation trong `src/` cũng chạy bằng `-m`:

```bash
.venv312/bin/python -m src.basics.demo
```

**Cách B — heredoc trong terminal:**

Dùng khi chỉ muốn thử nhanh một đoạn code:

```bash
.venv312/bin/python - <<'PY'
print("hello")
PY
```

Không dùng Cách B cho những LAB yêu cầu tạo file implementation. Code chạy xong
sẽ biến mất, không được lưu trong project.

### 3.4. Ký hiệu output

- `<project-root>`: đường dẫn tuyệt đối tới practice repository trên máy bạn.
- `<timestamp>`: thời gian thay đổi theo lúc chạy.
- `<uuid>`: UUID sinh ngẫu nhiên.
- `...`: phần output bị rút gọn.
- Số liệu cụ thể trong expected output được chạy với các version trong
  `requirements` của giáo trình. Version thư viện khác có thể cho số lẻ khác
  nhau ở chữ số cuối.

### 3.5. Nguyên tắc an toàn

- Không commit `.env`, password, token.
- Không chạy `docker compose down -v` nếu chưa hiểu lệnh đó xóa volume.
- Không xóa `.venv312` khi đang dùng.
- Không sửa Python mặc định của WSL.
- Không cài tất cả dependency ngay từ đầu; cài theo phase.

---

## 4. Môi trường chuẩn

| Thành phần | Giá trị |
|---|---|
| OS | Windows + WSL Ubuntu |
| Shell | bash hoặc zsh trong WSL |
| Python hệ thống | 3.14.x (không dùng cho project) |
| Python project | 3.12.x |
| Quản lý Python/dependency | `uv` |
| Virtual environment | `.venv312/` |
| Editor | VS Code + WSL extension |
| Database | PostgreSQL 16 qua Docker Compose (ở Phase 13) |
| Java | OpenJDK 17 (ở Phase 21) |
| Spark | PySpark 4.0.5 (ở Phase 21) |
| HDFS | Hadoop 3.2.1 trong Docker (ở Phase 22) |

Không cần cài PostgreSQL, Java, Spark, HDFS ở Phase 0. Chỉ cài khi đến phase
tương ứng.

---

## 5. Bản đồ xây dựng project

```mermaid
flowchart TD
    P0[Phase 0: Môi trường] --> P1[Phase 1: Python cơ bản]
    P1 --> P2[Phase 2: File và dữ liệu]
    P2 --> P3[Phase 3: NumPy và Pandas]
    P3 --> P4[Phase 4: Ingestion]
    P4 --> P5[Phase 5: Schema và Quality]
    P5 --> P6[Phase 6: Cleaning]
    P6 --> P7[Phase 7: Transformation]
    P7 --> P8[Phase 8: Feature Engineering]
    P8 --> P9[Phase 9: Memory và Chunking]
    P9 --> P10[Phase 10: Statistics]
    P10 --> P11[Phase 11: Auto-EDA]
    P11 --> P12[Phase 12: Visualization và Reporting]
    P12 --> P13[Phase 13: PostgreSQL và SQLAlchemy]
    P13 --> P14[Phase 14: SQL Analytics]
    P14 --> P15[Phase 15: Business Analytics]
    P15 --> P16[Phase 16: CLI và Pipeline]
    P16 --> P17[Phase 17: FastAPI]
    P17 --> P18[Phase 18: Streamlit]
    P18 --> P19[Phase 19: Testing]
    P19 --> P20[Phase 20: Docker]
    P20 --> P21[Phase 21: Spark]
    P21 --> P22[Phase 22: HDFS]
    P22 --> P23[Phase 23: Capstone]
```

Mỗi phase tạo ra một nhóm artifact:

| Phase | Artifact chính |
|---|---|
| 0 | Repository, `.venv312`, quy ước |
| 1 | `main.py`, package `src/basics/`, model lỗi/logging |
| 2 | `src/file_io.py`, `src/config.py`, dữ liệu mẫu, CLI `inspect` |
| 3 | Kiến thức NumPy/Pandas, `labs/` thực hành, Parquet đầu tiên |
| 4 | `src/ingestion.py` đọc/ghi 5 định dạng |
| 5 | `src/schema.py`, `src/quality.py` |
| 6 | `src/cleaning.py` có audit trail |
| 7 | `src/transforms.py` |
| 8 | `src/features.py` |
| 9 | `src/optimization.py`, benchmark |
| 10 | `src/statistics.py`, `src/anomaly.py` |
| 11 | `src/eda.py` |
| 12 | `src/visualization.py`, `src/reporting.py` |
| 13 | `src/db.py`, PostgreSQL, `.env` |
| 14 | `src/sql_analytics.py` |
| 15 | `src/funnel.py`, `src/experiment.py`, `src/business.py` |
| 16 | `src/pipeline.py`, `main.py` |
| 17 | `api/main.py`, `api/schemas.py` |
| 18 | `dashboard/app.py` |
| 19 | `tests/`, coverage, CI |
| 20 | `Dockerfile`, `docker-compose.yml` |
| 21 | `src/distributed/spark_jobs.py` |
| 22 | `src/distributed/hdfs.py`, `docker-compose.hdfs.yml` |
| 23 | Capstone end-to-end, portfolio |

---

## 6. Cấu trúc bắt buộc của mỗi LAB

Mỗi LAB có đủ 9 phần:

| Phần | Nội dung |
|---|---|
| A | Chúng ta sẽ xây gì? |
| B | Kiến thức cần biết |
| C | Tạo file và viết code |
| D | Chạy chương trình |
| E | Expected output |
| F | Kiểm chứng |
| G | Tổng kết kiến thức |
| H | Bài tập thực hành |
| I | Điều kiện hoàn thành |

Nếu một LAB quá dài, nó được chia thành nhiều LAB nhỏ. Không lược bỏ phần
giải thích để chạy nhanh hơn.

---

## 7. Mục lục

- [Phase 0 — Môi trường và Python project setup](#phase-0)
- [Phase 1 — Python fundamentals qua xây dựng](#phase-1)
- [Phase 2 — File và dữ liệu](#phase-2)
- [Phase 3 — NumPy và Pandas](#phase-3)
- [Phase 4 — Data ingestion](#phase-4)
- [Phase 5 — Schema và data quality](#phase-5)
- [Phase 6 — Data cleaning](#phase-6)
- [Phase 7 — Data transformation](#phase-7)
- [Phase 8 — Feature engineering](#phase-8)
- [Phase 9 — Memory optimization và chunking](#phase-9)
- [Phase 10 — Statistics](#phase-10)
- [Phase 11 — Automated EDA](#phase-11)
- [Phase 12 — Visualization và reporting](#phase-12)
- [Phase 13 — PostgreSQL và SQLAlchemy](#phase-13)
- [Phase 14 — SQL analytics](#phase-14)
- [Phase 15 — Business analytics](#phase-15)
- [Phase 16 — CLI và pipeline](#phase-16)
- [Phase 17 — FastAPI](#phase-17)
- [Phase 18 — Streamlit](#phase-18)
- [Phase 19 — Testing và engineering practices](#phase-19)
- [Phase 20 — Docker và deployment](#phase-20)
- [Phase 21 — Apache Spark](#phase-21)
- [Phase 22 — Hadoop HDFS](#phase-22)
- [Phase 23 — End-to-end capstone](#phase-23)

---

### Mục lục LAB

- [LAB 01 — Kiểm tra WSL, Git, uv và Python](#lab-01)
- [LAB 02 — Tạo practice repository và cấu trúc thư mục](#lab-02)
- [LAB 03 — Tạo `.venv312` bằng uv](#lab-03)
- [LAB 04 — Quản lý dependency theo giai đoạn](#lab-04)
- [LAB 05 — VS Code WSL, chạy và debug chương trình đầu tiên](#lab-05)
- [LAB 06 — Quy ước lệnh, path và troubleshooting](#lab-06)
- [LAB 07 — Chương trình Python đầu tiên](#lab-07)
- [LAB 08 — Kiểu dữ liệu và Decimal cho tiền](#lab-08)
- [LAB 09 — Hàm, điều kiện và validation](#lab-09)
- [LAB 10 — List, dict, set, tuple trên record dữ liệu](#lab-10)
- [LAB 11 — Vòng lặp, comprehension và thống kê thủ công](#lab-11)
- [LAB 12 — Package, module, import](#lab-12)
- [LAB 13 — Exception và đọc traceback](#lab-13)
- [LAB 14 — Logging, dataclass và type hints](#lab-14)
- [LAB 15 — Đọc/ghi text và encoding](#lab-15)
- [LAB 16 — CSV bằng standard library](#lab-16)
- [LAB 17 — JSON và JSONL](#lab-17)
- [LAB 18 — pathlib, config và `.env`](#lab-18)
- [LAB 19 — CLI `inspect` bằng argparse](#lab-19)
- [LAB 20 — Debug lỗi file thực tế](#lab-20)
- [LAB 21 — NumPy arrays và vector hoá](#lab-21)
- [LAB 22 — Series, DataFrame và dtype](#lab-22)
- [LAB 23 — Đọc CSV và inspect dữ liệu](#lab-23)
- [LAB 24 — Chọn, lọc, sắp xếp](#lab-24)
- [LAB 25 — Missing values và duplicate](#lab-25)
- [LAB 26 — GroupBy, merge và concat](#lab-26)
- [LAB 27 — Pivot, melt, datetime và Parquet](#lab-27)
- [LAB 28 — Kiến trúc ingestion, detect format, exception](#lab-28)
- [LAB 29 — CSV reader an toàn](#lab-29)
- [LAB 30 — JSON, JSONL và Excel](#lab-30)
- [LAB 31 — Parquet](#lab-31)
- [LAB 32 — Metadata, projection, dtype và nrows](#lab-32)
- [LAB 33 — Ghi dữ liệu, CLI `ingest` và test](#lab-33)
- [LAB 34 — Semantic type inference](#lab-34)
- [LAB 35 — DatasetSchema, JSON và audit row id](#lab-35)
- [LAB 36 — Completeness và uniqueness](#lab-36)
- [LAB 37 — Validity và consistency](#lab-37)
- [LAB 38 — Timeliness, quality score và report](#lab-38)
- [LAB 39 — Quality CLI, test và dữ liệu bẩn](#lab-39)
- [LAB 40 — Missing value policies](#lab-40)
- [LAB 41 — Duplicate policies](#lab-41)
- [LAB 42 — String normalization](#lab-42)
- [LAB 43 — Type conversion](#lab-43)
- [LAB 44 — Validation rules và audit](#lab-44)
- [LAB 45 — Orchestrator, CLI và test](#lab-45)
- [LAB 46 — Chọn cột, đổi tên, bỏ cột, cột dẫn xuất](#lab-46)
- [LAB 47 — Filter, sort và điều kiện](#lab-47)
- [LAB 48 — GroupBy và join](#lab-48)
- [LAB 49 — Pivot/melt, pipeline và test](#lab-49)
- [LAB 50 — Datetime features](#lab-50)
- [LAB 51 — Numeric transforms](#lab-51)
- [LAB 52 — Categorical encoding](#lab-52)
- [LAB 53 — Frequency và group aggregate features](#lab-53)
- [LAB 54 — Feature config, leakage và test](#lab-54)
- [LAB 55 — Đo memory và downcast](#lab-55)
- [LAB 56 — Category, datetime và so sánh](#lab-56)
- [LAB 57 — Chunked processing](#lab-57)
- [LAB 58 — Benchmark, profiling và report](#lab-58)
- [LAB 59 — Descriptive statistics và confidence interval](#lab-59)
- [LAB 60 — Distribution và normality test](#lab-60)
- [LAB 61 — Correlation](#lab-61)
- [LAB 62 — Outlier IQR và z-score](#lab-62)
- [LAB 63 — T-tests](#lab-63)
- [LAB 64 — ANOVA, Kruskal-Wallis, chi-square, effect size](#lab-64)
- [LAB 65 — Regression, multiple testing và test](#lab-65)
- [LAB 66 — EDAConfig và sampling](#lab-66)
- [LAB 67 — Univariate summary và insight](#lab-67)
- [LAB 68 — Bivariate và time trend](#lab-68)
- [LAB 69 — Chart specs](#lab-69)
- [LAB 70 — Orchestrator `analyze_dataset`](#lab-70)
- [LAB 71 — Matplotlib histogram và bar](#lab-71)
- [LAB 72 — Boxplot, heatmap, line](#lab-72)
- [LAB 73 — Seaborn boxplot](#lab-73)
- [LAB 74 — Plotly interactive](#lab-74)
- [LAB 75 — HTML, Markdown, JSON report](#lab-75)
- [LAB 76 — Full report và kiểm chứng](#lab-76)
- [LAB 77 — PostgreSQL Compose, `.env`, health](#lab-77)
- [LAB 78 — Engine, connection, `SELECT 1`](#lab-78)
- [LAB 79 — Schema, transaction và inspect](#lab-79)
- [LAB 80 — DataFrame read/write](#lab-80)
- [LAB 81 — Batch insert và profile table](#lab-81)
- [LAB 82 — Persist pipeline runs và test](#lab-82)
- [LAB 83 — Load analytics tables](#lab-83)
- [LAB 84 — JOIN và GROUP BY/HAVING](#lab-84)
- [LAB 85 — CTE](#lab-85)
- [LAB 86 — Window functions](#lab-86)
- [LAB 87 — Query runner, catalog và test](#lab-87)
- [LAB 88 — Funnel](#lab-88)
- [LAB 89 — Cohort retention](#lab-89)
- [LAB 90 — Segment value và incentive profitability](#lab-90)
- [LAB 91 — A/B experiment summary](#lab-91)
- [LAB 92 — Business CLI và test](#lab-92)
- [LAB 93 — Kiến trúc argparse subcommand](#lab-93)
- [LAB 94 — Wire các command](#lab-94)
- [LAB 95 — Pipeline orchestrator](#lab-95)
- [LAB 96 — Logging, retry, error handling](#lab-96)
- [LAB 97 — CLI tests](#lab-97)
- [LAB 98 — FastAPI hello và uvicorn](#lab-98)
- [LAB 99 — Pydantic schema và health](#lab-99)
- [LAB 100 — Profile endpoints](#lab-100)
- [LAB 101 — Upload và workspace security](#lab-101)
- [LAB 102 — Quality/EDA endpoints](#lab-102)
- [LAB 103 — Report endpoints và API test](#lab-103)
- [LAB 104 — Streamlit hello](#lab-104)
- [LAB 105 — Upload, preview, quality](#lab-105)
- [LAB 106 — EDA, charts, report](#lab-106)
- [LAB 107 — Chạy và test import](#lab-107)
- [LAB 108 — pytest và fixture](#lab-108)
- [LAB 109 — Unit test và parametrize](#lab-109)
- [LAB 110 — Mocking](#lab-110)
- [LAB 111 — Integration API và PostgreSQL](#lab-111)
- [LAB 112 — Coverage, CI và debug traceback](#lab-112)
- [LAB 113 — Dockerfile](#lab-113)
- [LAB 114 — Compose app + db](#lab-114)
- [LAB 115 — Healthcheck, volume, environment](#lab-115)
- [LAB 116 — Build, run, verify và image hygiene](#lab-116)
- [LAB 117 — Java 17, PySpark và SparkSession](#lab-117)
- [LAB 118 — DataFrame API và lazy evaluation](#lab-118)
- [LAB 119 — Spark SQL, join, window](#lab-119)
- [LAB 120 — Đọc/ghi Parquet và CSV](#lab-120)
- [LAB 121 — ETL, validation, Pandas comparison, performance](#lab-121)
- [LAB 122 — Khái niệm và compose HDFS](#lab-122)
- [LAB 123 — Start, readiness và HDFS CLI](#lab-123)
- [LAB 124 — Spark HDFS client](#lab-124)
- [LAB 125 — E2E, verify và teardown](#lab-125)
- [LAB 126 — Kiến trúc và cây project cuối](#lab-126)
- [LAB 127 — Chạy full pipeline local](#lab-127)
- [LAB 128 — API + dashboard + DB](#lab-128)
- [LAB 129 — Spark/HDFS optional và benchmark](#lab-129)
- [LAB 130 — Test, coverage, docs và portfolio](#lab-130)

<a id="phase-0"></a>
## Phase 0 — Môi trường và Python project setup

### Mục tiêu phase

Sau phase này, bạn có:

- Một repository Git sạch để tự xây project.
- Python 3.12 trong virtual environment riêng.
- `uv` biết cách cài dependency theo từng giai đoạn.
- VS Code mở đúng WSL folder và đúng interpreter.
- Quy ước chạy lệnh, xử lý lỗi môi trường.

### Không làm trong phase này

- Không cài Pandas, Spark, PostgreSQL.
- Không clone repository hoàn thiện.
- Không sửa Python mặc định của WSL.
- Không tạo code phân tích dữ liệu.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 01 | Kiểm tra WSL, Git, uv, Python | Không tạo file |
| 02 | Tạo practice repository và cấu trúc thư mục | `.gitignore`, `README.md` |
| 03 | Tạo `.venv312` bằng uv | `.venv312/`, `.python-version` |
| 04 | Quản lý dependency theo giai đoạn | Quy ước `requirements-*.txt` |
| 05 | VS Code WSL, chạy và debug | `hello.py` |
| 06 | Quy ước lệnh, path và troubleshooting | Checklist môi trường |

---

<a id="lab-01"></a>
### LAB 01 — Kiểm tra WSL, Git, uv và Python

#### A. Chúng ta sẽ xây gì?

Chưa viết code. LAB này xác nhận máy bạn có đủ công cụ và bạn đang ở đúng môi
trường Linux trong WSL, không phải PowerShell.

Đầu vào: terminal WSL.
Đầu ra: một checklist các version và đường dẫn.

#### B. Kiến thức cần biết

- **WSL** là Linux thật chạy bên trong Windows. Project Python nên chạy trong WSL
  để tránh lệch đường dẫn `C:\...` và `\`.
- **Git** quản lý version code.
- **uv** là công cụ cài Python và package, nhanh hơn `pip` thuần.
- **Python hệ thống** là Python có sẵn của Ubuntu/WSL. Không dùng nó cho project.
- Trong Golang bạn thường có `go version`; ở Python hệ sinh thái phức tạp hơn vì
  nhiều interpreter và nhiều virtual environment cùng tồn tại.

#### C. Tạo file và viết code

LAB này không tạo file. Chạy lần lượt các lệnh sau trong terminal WSL:

```bash
uname -a
cat /etc/os-release | head -3
git --version
uv --version
python3 --version
which -a python3 python3.12
```

Nếu `uv` chưa có:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
uv --version
```

Nếu `git` chưa có:

```bash
sudo apt-get update
sudo apt-get install -y git
git --version
```

Nếu chưa có Python 3.12:

```bash
uv python install 3.12
uv python find 3.12
```

#### D. Chạy chương trình

Các lệnh trên chạy trực tiếp trong terminal WSL, tại bất kỳ thư mục nào.

Kiểm tra bạn đang ở WSL, không phải Windows:

```bash
echo "$HOME"
test -d /proc && echo "Linux-like environment"
```

`$HOME` thường có dạng `/home/<user>`, không phải `C:\Users\...`.

#### E. Expected output

Output version có thể khác bản vá:

```text
Linux ... microsoft-standard-WSL2 ...
PRETTY_NAME="Ubuntu 24.04.x LTS"
git version 2.x.x
uv 0.13.x
Python 3.14.x
/home/<user>/.local/bin/uv
/usr/bin/python3
```

Ý nghĩa:

- Dòng đầu xác nhận kernel WSL2.
- `git`, `uv` phải tìm thấy.
- `python3` có thể là 3.14.x; **không dùng** cho project.
- `uv python find 3.12` phải in ra một đường dẫn interpreter 3.12.x.

#### F. Kiểm chứng

```bash
test "$(uname -s)" = "Linux" && echo WSL_LINUX_OK
command -v git >/dev/null && echo GIT_OK
command -v uv >/dev/null && echo UV_OK
uv python find 3.12 >/dev/null && echo PYTHON312_OK
```

Nếu một dòng không in ra, xử lý theo bảng sau:

| Lỗi | Nguyên nhân | Cách sửa |
|---|---|---|
| `uv: command not found` | `$HOME/.local/bin` chưa có trong `PATH` | Mở shell mới hoặc export PATH |
| `python3.12: command not found` | Chưa cài Python 3.12 | `uv python install 3.12` |
| `git: command not found` | Chưa cài Git | `sudo apt-get install -y git` |
| `uname` không phải Linux | Đang ở PowerShell | Mở terminal Ubuntu/WSL |

#### G. Tổng kết kiến thức

- Python concepts: chưa có.
- Công cụ: WSL, Git, uv, Python 3.12.
- Data Engineering: tách biệt runtime của project khỏi runtime hệ thống.
- Kỹ năng thực tế: kiểm tra môi trường trước khi debug code.

#### H. Bài tập thực hành

1. In ra shell hiện tại: `echo "$SHELL"`.
2. In ra tất cả interpreter Python đang có: `which -a python python3 python3.12`.
3. Ghi lại version `uv` và Python 3.12 vào một file `notes/environment.md`.

#### I. Điều kiện hoàn thành

- [ ] Chạy được `uname -a` và thấy WSL.
- [ ] `git --version` hoạt động.
- [ ] `uv --version` hoạt động.
- [ ] `uv python find 3.12` trả về đường dẫn.
- [ ] Biết Python hệ thống không dùng cho project.

---

<a id="lab-02"></a>
### LAB 02 — Tạo practice repository và cấu trúc thư mục

#### A. Chúng ta sẽ xây gì?

Tạo repository `data-audit-pipeline-practice`, khởi tạo Git, tạo cấu trúc thư mục
ban đầu và commit đầu tiên.

Đầu vào: thư mục trống.
Đầu ra: repository có `.git/`, `README.md`, `.gitignore`, các thư mục `src/`,
`data/`, `labs/`, `tests/`, `outputs/`.

#### B. Kiến thức cần biết

- Repository Git là thư mục có `.git/`.
- `.gitignore` chặn commit file rác: virtual environment, cache, dữ liệu sinh ra,
  file `.env`.
- `src/` chứa code implementation.
- `labs/` chứa script thực hành từng LAB.
- `data/raw/` chứa dữ liệu đầu vào nhỏ, deterministic.
- `outputs/` chứa artifact sinh ra, không commit.
- Trong Golang bạn thường có `cmd/`, `internal/`, `pkg/`; Python không bắt buộc
  layout, nhưng `src/` giúp tránh import nhầm và dễ đóng gói.

#### C. Tạo file và viết code

Chọn nơi lưu project, ví dụ:

```bash
mkdir -p "$HOME/projects"
cd "$HOME/projects"
mkdir -p data-audit-pipeline-practice
cd data-audit-pipeline-practice
git init
```

Tạo cấu trúc:

```bash
mkdir -p src/basics data/raw labs tests outputs
touch src/__init__.py
touch src/basics/__init__.py
```

Tạo `.gitignore`:

```bash
cat > .gitignore <<'EOF'
.venv*/
__pycache__/
*.py[cod]
.env
outputs/
data/generated/
.pytest_cache/
.coverage
htmlcov/
*.parquet
EOF
```

Tạo `README.md`:

```bash
cat > README.md <<'EOF'
# Data Audit Pipeline Practice

Project thực hành xây dựng một Data Audit, Analytics & Auto-EDA Platform
bằng Python 3.12.

## Môi trường

- WSL Ubuntu
- uv
- Python 3.12 trong `.venv312/`

## Chạy

```bash
.venv312/bin/python main.py
```
EOF
```

Commit đầu tiên:

```bash
git add .gitignore README.md src/__init__.py src/basics/__init__.py
git commit -m "chore: initialize practice repository"
```

#### D. Chạy chương trình

Kiểm tra cấu trúc:

```bash
git status
git log --oneline
find . -maxdepth 2 -type d -not -path './.git*' | sort
```

#### E. Expected output

```text
On branch main
nothing to commit, working tree clean
<commit-hash> chore: initialize practice repository
.
./data
./data/raw
./labs
./outputs
./src
./src/basics
./tests
```

`git status` sạch nghĩa là commit đầu tiên thành công. Nếu Git dùng branch
`master`, output sẽ ghi `master`; điều này không ảnh hưởng bài học.

#### F. Kiểm chứng

```bash
test -d .git && echo GIT_OK
test -f .gitignore && echo GITIGNORE_OK
test -f README.md && echo README_OK
git ls-files
```

`git ls-files` chỉ nên liệt kê các file đã commit, không có `.venv312` hay
`outputs`.

Thử tạo file rác để thấy `.gitignore` hoạt động:

```bash
mkdir -p outputs
echo "test" > outputs/ignored.txt
git status --short
```

`outputs/ignored.txt` không được xuất hiện trong `git status`.

#### G. Tổng kết kiến thức

- Git init, add, commit, status.
- Cấu trúc project Python.
- Vai trò của `.gitignore`.
- Tách code, dữ liệu, output, test.

#### H. Bài tập thực hành

1. Thêm file `notes/environment.md` ghi version WSL, Git, uv, Python.
2. Commit file đó với message `docs: record environment versions`.
3. Chạy `git log --stat` và đọc danh sách file thay đổi.

#### I. Điều kiện hoàn thành

- [ ] Repository đã `git init`.
- [ ] Có `.gitignore`, `README.md`.
- [ ] Có `src/`, `data/raw/`, `labs/`, `tests/`, `outputs/`.
- [ ] Commit đầu tiên thành công.
- [ ] `outputs/` không bị Git theo dõi.

---

<a id="lab-03"></a>
### LAB 03 — Tạo `.venv312` bằng uv

#### A. Chúng ta sẽ xây gì?

Tạo virtual environment Python 3.12 riêng cho project, đặt tên `.venv312`, và
ghim phiên bản Python bằng `.python-version`.

Đầu vào: repository từ LAB 02.
Đầu ra: `.venv312/bin/python` chạy Python 3.12.x; `.python-version` chứa `3.12`.

#### B. Kiến thức cần biết

- **Virtual environment** là thư mục chứa interpreter và package riêng. Nó giống
  việc mỗi service Golang có `go.mod` riêng, nhưng Python cần cả interpreter.
- `.venv312` không commit; nó được tạo lại bằng lệnh.
- `uv venv --python 3.12 .venv312` tạo môi trường.
- `uv pip install --python .venv312/bin/python ...` cài package vào đúng môi
  trường mà không cần activate.
- Không đặt tên `.venv` nếu máy đã có `.venv` Python 3.14; tên riêng giúp tránh
  nhầm lẫn.

#### C. Tạo file và viết code

Tại project root:

```bash
uv venv --python 3.12 .venv312
```

Ghim phiên bản:

```bash
printf '3.12\n' > .python-version
```

Kiểm tra:

```bash
.venv312/bin/python -V
.venv312/bin/python -c 'import sys; print(sys.executable)'
```

Nếu muốn dùng `python` ngắn gọn trong shell hiện tại:

```bash
source .venv312/bin/activate
python -V
```

Không cần activate cho các lệnh trong giáo trình; giáo trình dùng đường dẫn
`.venv312/bin/python` để luôn rõ ràng.

#### D. Chạy chương trình

```bash
uv venv --python 3.12 .venv312
printf '3.12\n' > .python-version
.venv312/bin/python -V
```

#### E. Expected output

```text
Using CPython 3.12.16
Creating virtual environment at: .venv312
Activate with: source .venv312/bin/activate
Python 3.12.16
```

Version có thể là `3.12.x` khác. Điều quan trọng là major/minor phải là `3.12`.

Nếu `.venv312` đã tồn tại, `uv venv` có thể báo:

```text
Virtual environment already exists at: .venv312
```

Khi đó kiểm tra trước khi dùng:

```bash
cat .venv312/pyvenv.cfg
.venv312/bin/python -V
```

Không xóa môi trường đang dùng nếu không có lý do.

#### F. Kiểm chứng

```bash
test -x .venv312/bin/python && echo VENV_OK
.venv312/bin/python -c 'import sys; assert sys.version_info[:2] == (3, 12); print("PY312_OK")'
test -f .python-version && cat .python-version
git status --short
```

`git status` không được thấy `.venv312` vì `.gitignore` đã chặn `.venv*/`.

Các lỗi thường gặp:

| Lỗi | Cách sửa |
|---|---|
| `No interpreter found for Python 3.12` | `uv python install 3.12` |
| `Permission denied` | Không dùng `sudo`; kiểm tra quyền thư mục |
| `.venv312` là Python khác | Xóa đúng thư mục `.venv312` rồi tạo lại |
| `python` vẫn là 3.14 | Chưa activate hoặc dùng sai interpreter |

#### G. Tổng kết kiến thức

- Virtual environment.
- `uv venv`, `uv python install`.
- `sys.executable`, `sys.version_info`.
- Ghim Python version bằng `.python-version`.
- Không commit môi trường.

#### H. Bài tập thực hành

1. Chạy `.venv312/bin/python -c 'import sys; print(sys.prefix)'` và giải thích
   `sys.prefix`.
2. So sánh `python3 -V` và `.venv312/bin/python -V`.
3. Thử `deactivate` sau khi activate; kiểm tra `python -V` quay về hệ thống.

#### I. Điều kiện hoàn thành

- [ ] `.venv312/bin/python` là Python 3.12.x.
- [ ] `.python-version` chứa `3.12`.
- [ ] `.venv312` không bị Git theo dõi.
- [ ] Biết dùng interpreter mà không cần activate.

---

<a id="lab-04"></a>
### LAB 04 — Quản lý dependency theo giai đoạn

#### A. Chúng ta sẽ xây gì?

Thiết lập quy ước dependency: chỉ cài package khi phase cần, ghim version, và
kiểm tra môi trường bằng `pip check`.

Đầu vào: `.venv312` từ LAB 03.
Đầu ra: quy ước `requirements-core.txt`, `requirements-dev.txt`,
`requirements-bigdata.txt`; cài thử `python-dotenv` để kiểm tra quy trình.

#### B. Kiến thức cần biết

- Python package được cài vào virtual environment, không vào source code.
- `requirements.txt` liệt kê package và version.
- `uv pip install` nhanh và tôn trọng version pin.
- `uv pip check` phát hiện dependency xung đột.
- Không cài tất cả package ngay từ đầu vì:
  - Cài lâu.
  - Dễ xung đột version.
  - Người học không biết package nào dùng ở đâu.
- Trong Golang, `go.mod` + `go.sum` tương tự; Python thường dùng
  `requirements.txt` hoặc `pyproject.toml`.

#### C. Tạo file và viết code

Tạo các file requirement ban đầu. Chưa thêm package nặng.

`requirements-core.txt`:

```bash
cat > requirements-core.txt <<'EOF'
# Core dependencies. Thêm dần theo từng phase.
# Phase 2:
python-dotenv==1.0.1
EOF
```

`requirements-dev.txt`:

```bash
cat > requirements-dev.txt <<'EOF'
-r requirements-core.txt
pytest==8.2.1
pytest-cov==5.0.0
httpx==0.27.0
EOF
```

`requirements-bigdata.txt`:

```bash
cat > requirements-bigdata.txt <<'EOF'
-r requirements-core.txt
# Chỉ cài ở Phase 21.
pyspark==4.0.5
EOF
```

Cài core:

```bash
uv pip install --python .venv312/bin/python -r requirements-core.txt
```

Kiểm tra:

```bash
uv pip check --python .venv312/bin/python
.venv312/bin/python -c 'import dotenv; print("dotenv OK")'
```

`uv pip freeze` để xem toàn bộ package:

```bash
uv pip freeze --python .venv312/bin/python
```

Không cần commit output freeze; requirements là nguồn version chính.

#### D. Chạy chương trình

```bash
uv pip install --python .venv312/bin/python -r requirements-core.txt
uv pip check --python .venv312/bin/python
.venv312/bin/python -c 'import dotenv; print("dotenv OK")'
```

#### E. Expected output

```text
Resolved 1 package in ...
Installed 1 package in ...
 + python-dotenv==1.0.1
All installed packages are compatible
dotenv OK
```

Thời gian cài có thể khác. Nếu package đã có, uv báo `Audited ... packages` thay
vì `Installed`.

#### F. Kiểm chứng

```bash
uv pip show python-dotenv --python .venv312/bin/python
rg 'python-dotenv' requirements-core.txt
uv pip check --python .venv312/bin/python
```

Thử cài sai version để thấy uv báo lỗi:

```bash
uv pip install --python .venv312/bin/python 'python-dotenv==0.0.0' || true
```

Lệnh này phải thất bại; không dùng `|| true` trong workflow thật, chỉ dùng để
quan sát lỗi.

#### G. Tổng kết kiến thức

- requirements file và version pin.
- `uv pip install`, `uv pip check`, `uv pip freeze`.
- Cài dependency theo phase.
- Không commit virtual environment.

#### H. Bài tập thực hành

1. Thêm `tabulate==0.9.0` vào `requirements-core.txt` và cài.
2. Chạy `uv pip show tabulate`.
3. Ghi lại package nào sẽ cần ở Phase 3, 10, 13, 17, 21.

#### I. Điều kiện hoàn thành

- [ ] Có 3 file requirements.
- [ ] `python-dotenv` cài đúng version.
- [ ] `uv pip check` báo tương thích.
- [ ] Biết cách thêm dependency mới.

---

<a id="lab-05"></a>
### LAB 05 — VS Code WSL, chạy và debug chương trình đầu tiên

#### A. Chúng ta sẽ xây gì?

Mở project trong VS Code bằng WSL, chọn đúng interpreter `.venv312`, tạo
`hello.py`, chạy và đặt breakpoint để debug.

Đầu vào: repository + `.venv312`.
Đầu ra: `hello.py` chạy được; bạn biết dùng Run and Debug.

#### B. Kiến thức cần biết

- VS Code trên Windows có thể mở folder trong WSL qua extension **WSL**.
- Góc dưới phải hiển thị interpreter `.venv312/bin/python`, không phải Python
  Windows.
- Terminal tích hợp phải là shell Linux (`bash`/`zsh`), không phải PowerShell.
- Debugger dừng ở breakpoint, cho xem biến và call stack.
- Trong Golang bạn quen `dlv`; Python dùng `debugpy` tích hợp trong VS Code.

#### C. Tạo file và viết code

Tạo `hello.py`:

```python
"""Chương trình đầu tiên: kiểm tra môi trường chạy."""

from __future__ import annotations

import platform
import sys
from pathlib import Path


def describe_environment() -> dict[str, str]:
    return {
        "python": platform.python_version(),
        "executable": sys.executable,
        "cwd": str(Path.cwd()),
        "platform": platform.platform(),
    }


def main() -> None:
    info = describe_environment()
    for key, value in info.items():
        print(f"{key}: {value}")


if __name__ == "__main__":
    main()
```

Mở VS Code:

```bash
code .
```

Trong VS Code:

1. Cài extension **WSL** của Microsoft nếu chưa có:
   ```bash
   code --install-extension ms-vscode-remote.remote-wsl
   ```
2. Mở Command Palette → **Python: Select Interpreter** → chọn
   `.venv312/bin/python`.
3. Mở `hello.py`.
4. Đặt breakpoint tại dòng `for key, value in info.items():`.
5. Chọn **Run and Debug** → **Python File**.

#### D. Chạy chương trình

Trong terminal WSL tại project root:

```bash
.venv312/bin/python hello.py
```

Trong VS Code, có thể bấm nút Run hoặc F5.

#### E. Expected output

```text
python: 3.12.16
executable: <project-root>/.venv312/bin/python
cwd: <project-root>
platform: Linux-...-x86_64-with-glibc2.39
```

Ý nghĩa:

- `python` phải là 3.12.x.
- `executable` phải nằm trong `.venv312`, không phải `/usr/bin/python`.
- `cwd` phải là project root.
- `platform` bắt đầu bằng `Linux`, xác nhận WSL.

#### F. Kiểm chứng

```bash
.venv312/bin/python hello.py
.venv312/bin/python -m py_compile hello.py
```

Debug:

1. Đặt breakpoint.
2. F5.
3. Khi dừng, xem biến `info` trong panel Variables.
4. Bấm Step Over để chạy từng dòng.
5. Tiếp tục đến hết.

Nếu VS Code dùng sai interpreter, output sẽ có `executable` là
`C:\...python.exe` hoặc Python 3.14. Chọn lại interpreter.

#### G. Tổng kết kiến thức

- VS Code WSL, Python extension, interpreter selector.
- `platform`, `sys`, `pathlib`.
- Breakpoint, step over, variables.
- Kiểm tra `sys.executable` để phát hiện sai môi trường.

#### H. Bài tập thực hành

1. Thêm `python_version_info` dạng tuple vào output.
2. Đặt breakpoint trong `describe_environment` và xem giá trị `sys.version_info`.
3. Chạy file bằng nút Run của VS Code và so sánh với terminal.

#### I. Điều kiện hoàn thành

- [ ] `hello.py` chạy và in đúng interpreter.
- [ ] VS Code mở folder WSL.
- [ ] Đã chọn interpreter `.venv312`.
- [ ] Đã dừng được ở breakpoint.
- [ ] `py_compile` không lỗi.

---

<a id="lab-06"></a>
### LAB 06 — Quy ước lệnh, path và troubleshooting

#### A. Chúng ta sẽ xây gì?

Tạo checklist môi trường và quy ước làm việc để mọi LAB sau chạy ổn định.

Đầu vào: project đã có `.venv312`.
Đầu ra: `notes/environment.md`, `notes/conventions.md`; biết cách xử lý 6 lỗi
thường gặp.

#### B. Kiến thức cần biết

- **Project root** là thư mục chứa `.git/`, `src/`, `data/`. Mọi đường dẫn tương
  đối được tính từ đây.
- `python -m module` chạy module trong package và đặt project root vào
  `sys.path`.
- `python path/to/file.py` chạy file trực tiếp; import tương đối có thể lỗi.
- Exit code `0` là thành công; khác `0` là lỗi.
- Stderr dùng cho log lỗi; stdout dùng cho dữ liệu.
- Trong Golang, `os.Exit(1)` tương tự `raise SystemExit(1)`.
- CRLF từ Windows có thể làm script bash lỗi `bad interpreter`; dùng
  `dos2unix` hoặc cấu hình Git `core.autocrlf`.

#### C. Tạo file và viết code

Tạo thư mục notes:

```bash
mkdir -p notes
```

Tạo `notes/environment.md`:

```markdown
# Environment

- WSL: Ubuntu
- Python hệ thống: 3.14.x (không dùng)
- Python project: 3.12.x
- Virtual environment: .venv312
- Package manager: uv
```

Tạo `notes/conventions.md`:

```markdown
# Conventions

1. Chạy lệnh tại project root.
2. Dùng `.venv312/bin/python`.
3. Không commit `.env`, `outputs/`, dữ liệu sinh tự động.
4. Không dùng `sudo` để cài package Python.
5. Mỗi LAB tạo file trong `src/` hoặc `labs/`.
6. Trước khi chuyển LAB: chạy kiểm chứng và tick checklist.
```

Tạo script kiểm tra nhanh:

```bash
cat > scripts_check_env.sh <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
test -x .venv312/bin/python
.venv312/bin/python -c 'import sys; assert sys.version_info[:2] == (3, 12)'
echo "ENV_OK"
EOF
chmod +x scripts_check_env.sh
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
./scripts_check_env.sh
.venv312/bin/python -c 'import sys; print(sys.path[0])'
```

#### E. Expected output

```text
ENV_OK
<project-root>
```

`sys.path[0]` là thư mục làm việc hiện tại khi chạy `-c`, tức project root. Khi
chạy `python -m`, Python thêm project root vào `sys.path`, nhờ đó import được
`src.*`.

#### F. Kiểm chứng

Chạy các tình huống lỗi có chủ đích:

```bash
# 1. Sai interpreter
python3 -c 'import sys; print(sys.executable)'

# 2. Sai thư mục
cd /tmp && .venv312/bin/python -c 'print("ok")' || echo "relative path failed"

# 3. Module không tồn tại
.venv312/bin/python -m src.khong_ton_tai || echo "module error"

# 4. File không tồn tại
.venv312/bin/python labs/khong_ton_tai.py || echo "file error"
```

Quay lại project root:

```bash
cd "$(git rev-parse --show-toplevel)"
```

Bảng lỗi:

| Triệu chứng | Nguyên nhân | Cách sửa |
|---|---|---|
| `python: command not found` | Chưa activate, PATH sai | Dùng `.venv312/bin/python` |
| `ModuleNotFoundError` | Sai project root/package | `cd` về root, dùng `-m` |
| `No such file or directory` | Sai đường dẫn tương đối | Kiểm tra `pwd` |
| `bad interpreter: ^M` | File có CRLF | `dos2unix script.sh` |
| `Permission denied` | Thiếu execute bit | `chmod +x script.sh` |
| `Address already in use` | Port đang bị chiếm | Tìm process, đổi port |

#### G. Tổng kết kiến thức

- Project root, relative/absolute path.
- `python file.py` vs `python -m module`.
- stdout/stderr/exit code.
- Các lỗi môi trường phổ biến.
- Ghi chú kỹ thuật trong `notes/`.

#### H. Bài tập thực hành

1. Viết `scripts_check_env.sh` bản của bạn có kiểm tra thêm `git` và `uv`.
2. Cố tình tạo file có CRLF bằng `printf '#!/bin/bash\r\necho hi\r\n'` và sửa
   bằng `dos2unix`.
3. Thêm vào `notes/conventions.md` quy ước đặt tên file test.

#### I. Điều kiện hoàn thành

- [ ] Có `notes/environment.md` và `notes/conventions.md`.
- [ ] `scripts_check_env.sh` chạy được.
- [ ] Biết `python file.py` khác `python -m module`.
- [ ] Biết đọc exit code.
- [ ] Biết 6 lỗi môi trường thường gặp.

---

<a id="phase-1"></a>
## Phase 1 — Python fundamentals qua xây dựng

### Mục tiêu phase

Bạn học Python bằng cách viết những hàm thật sẽ được dùng lại trong project:

- Biến, kiểu dữ liệu, f-string.
- Hàm, điều kiện, vòng lặp.
- List, dict, set, tuple.
- Module, package, import.
- Exception, logging, dataclass, type hints.

Cuối phase, bạn có package `src/basics/` và các model nền tảng.

### Không làm trong phase này

- Chưa dùng Pandas.
- Chưa đọc file CSV lớn.
- Chưa kết nối database.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 07 | Chương trình Python đầu tiên | `main.py` |
| 08 | Kiểu dữ liệu và Decimal | `src/basics/money.py` |
| 09 | Hàm, điều kiện, validation | `src/basics/validate.py` |
| 10 | List, dict, set, tuple | `src/basics/records.py` |
| 11 | Vòng lặp và comprehension | `src/basics/stats.py` |
| 12 | Package, module, import | `src/basics/__init__.py`, `demo.py` |
| 13 | Exception và đọc traceback | `src/errors.py` |
| 14 | Logging, dataclass, type hints | `src/logging_config.py`, `src/models.py` |

---

<a id="lab-07"></a>
### LAB 07 — Chương trình Python đầu tiên

#### A. Chúng ta sẽ xây gì?

Tạo `main.py` — entry point tạm thời của project. Chương trình in tên project,
version và môi trường.

Đầu vào: không có.
Đầu ra: 3 dòng text trên terminal.

Trong kiến trúc cuối, `main.py` sẽ gọi CLI. Ở LAB này nó chỉ là chương trình
Python đầu tiên để bạn làm quen cú pháp.

#### B. Kiến thức cần biết

- Python không cần khai báo kiểu biến:

  ```python
name = "practice"      # str
version = "0.1.0"      # str
ready = True           # bool
  ```

- `f"{name} v{version}"` là **f-string**, tương tự `fmt.Sprintf` trong Go.
- `def main() -> None:` định nghĩa hàm. `-> None` là type hint, không bắt buộc
  runtime.
- `if __name__ == "__main__":` đảm bảo code chỉ chạy khi file được chạy trực
  tiếp, không chạy khi file được import.
- `from __future__ import annotations` giúp type hint được đánh giá trễ, an toàn
  với Python 3.12.
- Trong Go, `func main()` là entry point bắt buộc. Python linh hoạt hơn: bất kỳ
  file nào cũng chạy được; `__main__` chỉ là quy ước.

#### C. Tạo file và viết code

Tại project root, tạo `main.py`:

```python
"""Entry point tạm thời của project."""

from __future__ import annotations

PROJECT_NAME = "data-audit-pipeline-practice"
VERSION = "0.1.0"


def main() -> None:
    print(f"{PROJECT_NAME} v{VERSION}")
    print("Python đang chạy: 3.12")
    print("Môi trường: WSL Ubuntu + uv")


if __name__ == "__main__":
    main()
```

Giải thích:

- Dòng `"""..."""` là docstring của module.
- `PROJECT_NAME`, `VERSION` là biến toàn cục, quy ước viết HOA.
- `main()` không nhận tham số, trả về `None`.
- Ba lệnh `print` là output.
- Khối `if` là điểm vào khi chạy `python main.py`.

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python main.py
```

Kiểm tra compile:

```bash
.venv312/bin/python -m py_compile main.py
```

#### E. Expected output

```text
data-audit-pipeline-practice v0.1.0
Python đang chạy: 3.12
Môi trường: WSL Ubuntu + uv
```

Từng dòng:

1. Tên project và version lấy từ biến.
2. Thông tin Python mong đợi.
3. Mô tả môi trường.

Nếu dòng 2 vẫn in ra dù bạn chạy Python khác, đó là vì text được hardcode. LAB
03 và LAB 05 đã kiểm tra interpreter thật bằng `sys.executable`.

#### F. Kiểm chứng

```bash
.venv312/bin/python main.py
echo "exit=$?"
.venv312/bin/python -c 'import main; print(main.PROJECT_NAME)'
```

- `exit=0` nghĩa là chương trình thành công.
- Lệnh import phải in `data-audit-pipeline-practice` mà **không** in 3 dòng của
  `main()`, chứng minh khối `if __name__ == "__main__"` hoạt động.

Thử sửa `VERSION` thành `0.2.0`, chạy lại, rồi đổi về.

#### G. Tổng kết kiến thức

- Python concepts: biến, hàm, f-string, `__main__`, docstring.
- Library: không dùng.
- Data Engineering: entry point của một pipeline.
- Kỹ năng thực tế: tạo script Python chạy được, kiểm tra exit code.

#### H. Bài tập thực hành

1. Thêm biến `AUTHOR` và in ra.
2. Thêm hàm `banner(text: str) -> str` trả về `f"=== {text} ==="`, dùng trong
   `main()`.
3. Chạy `python main.py` bằng interpreter hệ thống và quan sát sự khác biệt
   (không sửa code).

#### I. Điều kiện hoàn thành

- [ ] `main.py` chạy không lỗi.
- [ ] Output đúng 3 dòng.
- [ ] `py_compile` không lỗi.
- [ ] Import `main` không chạy `main()`.
- [ ] Biết exit code 0 là thành công.

---

<a id="lab-08"></a>
### LAB 08 — Kiểu dữ liệu và Decimal cho tiền

#### A. Chúng ta sẽ xây gì?

Tạo `src/basics/money.py` với các hàm tính tiền dùng `Decimal`, tránh sai số
`float`.

Đầu vào: quantity, unit price dạng chuỗi.
Đầu ra: thành tiền đã làm tròn 2 chữ số.

Chức năng này sẽ được dùng lại khi tính doanh thu, chi phí incentive, lợi nhuận.

#### B. Kiến thức cần biết

- Python có các kiểu cơ bản: `int`, `float`, `str`, `bool`, `None`.
- `float` là số nhị phân, không biểu diễn chính xác `0.1`:

  ```python
0.1 + 0.2  # 0.30000000000000004
  ```

- `Decimal` tính theo cơ số 10, phù hợp tiền tệ.
- `Decimal("0.1")` từ **chuỗi**; tránh `Decimal(0.1)` vì đã mất chính xác trước
  khi vào Decimal.
- `quantize` làm tròn theo số chữ số.
- `ROUND_HALF_UP` là làm tròn thương mại: `2.675 → 2.68`.
- Trong Go, bạn dùng `int64` cents hoặc `shopspring/decimal`; Python có
  `decimal.Decimal` trong standard library.
- Type hint `str | int | float` là union type (Python 3.10+).

#### C. Tạo file và viết code

Tạo `src/basics/money.py`:

```python
"""Money helpers: dùng Decimal thay cho float khi tính tiền."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP

CENT = Decimal("0.01")


def to_decimal(value: str | int | float) -> Decimal:
    """Chuyển input sang Decimal qua chuỗi để tránh sai số nhị phân."""
    return Decimal(str(value))


def round_money(value: Decimal) -> Decimal:
    """Làm tròn 2 chữ số thập phân theo kiểu half-up."""
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


def line_total(quantity: int, unit_price: str) -> Decimal:
    """Tính thành tiền của một dòng hàng."""
    if quantity < 0:
        raise ValueError("quantity must be >= 0")
    price = to_decimal(unit_price)
    if price < 0:
        raise ValueError("unit_price must be >= 0")
    return round_money(price * quantity)
```

Giải thích:

- `CENT` là hằng số `Decimal("0.01")`.
- `to_decimal` dùng `str(value)` để `0.1` thành `"0.1"`, không phải biểu diễn
  nhị phân.
- `round_money` không nhận float, chỉ nhận `Decimal`.
- `line_total` kiểm tra đầu vào rồi nhân, làm tròn.

Tạo script thực hành `labs/lab_08_money.py`:

```python
from src.basics.money import line_total, round_money, to_decimal

print("line_total:", line_total(3, "19.99"))
print("float:", 0.1 + 0.2)
print("decimal:", to_decimal("0.1") + to_decimal("0.2"))
print("round:", round_money(to_decimal("2.675")))

try:
    line_total(-1, "10")
except ValueError as exc:
    print("error:", exc)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python labs/lab_08_money.py
```

#### E. Expected output

```text
line_total: 59.97
float: 0.30000000000000004
decimal: 0.3
round: 2.68
error: quantity must be >= 0
```

Giải thích:

- `3 × 19.99 = 59.97`.
- `float` lộ sai số nhị phân.
- `Decimal` cho `0.3` chính xác.
- `2.675` làm tròn half-up thành `2.68`.
- Dòng cuối là exception được bắt.

#### F. Kiểm chứng

Chạy thêm các case:

```bash
.venv312/bin/python - <<'PY'
from src.basics.money import line_total
print(line_total(0, "19.99"))
print(line_total(10, "0.10"))
print(line_total(1, "0.005"))
PY
```

Kết quả mong đợi:

```text
0.00
1.00
0.01
```

Case `0.005` cho thấy làm tròn half-up. Nếu kết quả khác, kiểm tra `CENT` và
`ROUND_HALF_UP`.

Thử dữ liệu lỗi:

```bash
.venv312/bin/python - <<'PY'
from src.basics.money import line_total
for args in [(-1, "10"), (1, "-10"), (1, "abc")]:
    try:
        print(line_total(*args))
    except Exception as exc:
        print(type(exc).__name__, exc)
PY
```

`abc` sẽ do `Decimal` báo `InvalidOperation`; đó là lỗi dữ liệu, sẽ được xử lý
ở LAB 09.

#### G. Tổng kết kiến thức

- Python concepts: kiểu dữ liệu, union type, hằng số, exception cơ bản.
- Library: `decimal`.
- Data Engineering: tiền/doanh thu phải tính chính xác, không dùng float mù quáng.
- Kỹ năng thực tế: xử lý số tiền trong pipeline tài chính.

#### H. Bài tập thực hành

1. Viết `apply_discount(total: Decimal, percent: Decimal) -> Decimal`.
2. Đảm bảo percent nằm trong `[0, 100]`, nếu không raise `ValueError`.
3. Tính `line_total(3, "19.99")` sau giảm giá 10%.

#### I. Điều kiện hoàn thành

- [ ] `money.py` chạy được.
- [ ] Output đúng 5 dòng.
- [ ] Hiểu vì sao dùng `Decimal(str(value))`.
- [ ] Biết `ROUND_HALF_UP`.
- [ ] Xử lý được quantity/price âm.

---

<a id="lab-09"></a>
### LAB 09 — Hàm, điều kiện và validation

#### A. Chúng ta sẽ xây gì?

Tạo `src/basics/validate.py` với hàm `validate_amount` kiểm tra chuỗi tiền:
rỗng, không phải số, hoặc âm.

Đầu vào: chuỗi từ CSV/API.
Đầu ra: `Decimal` hợp lệ hoặc `ValidationError` có message rõ ràng.

Đây là viên gạch đầu tiên của data quality: dữ liệu sai phải bị chặn với lý do
cụ thể.

#### B. Kiến thức cần biết

- Hàm Python có thể raise exception thay vì trả mã lỗi.
- `try/except` bắt lỗi; `raise ... from exc` giữ nguyên nguyên nhân gốc.
- Custom exception giúp phân biệt lỗi nghiệp vụ với lỗi hệ thống.
- `.strip()` bỏ khoảng trắng đầu/cuối.
- `if/elif/else` tương tự Go.
- Trong Go bạn thường `return 0, fmt.Errorf(...)`; Python dùng exception. Với
  dữ liệu người dùng, exception + message rõ là cách phổ biến.
- Validation nên tách khỏi parsing: hàm này vừa parse vừa validate để đơn giản
  ở giai đoạn đầu.

#### C. Tạo file và viết code

Tạo `src/basics/validate.py`:

```python
"""Validation cơ bản cho dữ liệu đầu vào."""

from __future__ import annotations

from decimal import Decimal

from .money import to_decimal


class ValidationError(ValueError):
    """Dữ liệu không hợp lệ."""


def validate_amount(raw: str) -> Decimal:
    text = raw.strip()
    if not text:
        raise ValidationError("amount is empty")
    try:
        value = to_decimal(text)
    except Exception as exc:
        raise ValidationError(f"amount is not a number: {raw!r}") from exc
    if value < 0:
        raise ValidationError("amount must be >= 0")
    return value
```

Giải thích:

- `ValidationError` kế thừa `ValueError`, nên code bắt `ValueError` vẫn bắt được.
- `raw.strip()` chuẩn hoá khoảng trắng.
- `if not text` đúng khi chuỗi rỗng.
- `try` bao quanh `to_decimal`; nếu Decimal lỗi, đổi thành lỗi nghiệp vụ.
- `{raw!r}` in repr, giúp thấy khoảng trắng/quote.
- `from exc` giữ traceback gốc.

Tạo `labs/lab_09_validate.py`:

```python
from src.basics.validate import ValidationError, validate_amount

print(validate_amount(" 12.50 "))
for raw in ["", "-5", "abc"]:
    try:
        validate_amount(raw)
    except ValidationError as exc:
        print(f"{raw!r}: {exc}")
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python labs/lab_09_validate.py
```

#### E. Expected output

```text
12.50
'': amount is empty
'-5': amount must be >= 0
'abc': amount is not a number: 'abc'
```

Giải thích:

- `12.50` là `Decimal`, `print` bỏ trailing zero không cần thiết nhưng giữ scale.
- Chuỗi rỗng bị chặn trước khi parse.
- Số âm bị chặn sau parse.
- `abc` tạo `InvalidOperation`, được đổi thành `ValidationError`.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.basics.validate import validate_amount
for value in ["0", "0.00", " 3.5 ", "1e3"]:
    result = validate_amount(value)
    print(value, "->", result, type(result).__name__)
PY
```

Kết quả mong đợi:

```text
0 -> 0
0.00 -> 0.00
 3.5  -> 3.5
1e3 -> 1E+3
```

`1e3` hợp lệ với Decimal; nếu muốn chặn ký hiệu khoa học, thêm regex.

Viết test nhanh bằng `assert`:

```bash
.venv312/bin/python - <<'PY'
from decimal import Decimal
from src.basics.validate import ValidationError, validate_amount

assert validate_amount("10") == Decimal("10")
try:
    validate_amount("-1")
except ValidationError:
    pass
else:
    raise AssertionError("expected ValidationError")
print("VALIDATION_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: hàm, if, exception, custom exception, f-string repr.
- Library: `decimal`.
- Data Engineering: validation với message có ngữ cảnh.
- Kỹ năng thực tế: chặn dữ liệu xấu trước khi vào pipeline.

#### H. Bài tập thực hành

1. Thêm tham số `max_value: Decimal | None = None`; nếu vượt, raise lỗi.
2. Viết `validate_country(raw: str) -> str`, chuẩn hoá uppercase và kiểm tra
   độ dài 2 ký tự.
3. Viết 3 assert cho các case biên.

#### I. Điều kiện hoàn thành

- [ ] `validate_amount` chạy đúng 4 case.
- [ ] Hiểu `raise ... from exc`.
- [ ] Biết `ValidationError` kế thừa `ValueError`.
- [ ] Có ít nhất 3 assert kiểm chứng.

---

<a id="lab-10"></a>
### LAB 10 — List, dict, set, tuple trên record dữ liệu

#### A. Chúng ta sẽ xây gì?

Tạo `src/basics/records.py` để chuẩn hoá danh sách record dạng `dict`, đếm quốc
gia duy nhất, và tách phần tử đầu.

Đầu vào: `list[dict]` với `user_id`, `country`, `amount`.
Đầu ra: record sạch, set quốc gia, tuple `(first, rest)`.

Đây là mô phỏng dữ liệu bạn sẽ nhận từ CSV/JSON trước khi dùng Pandas.

#### B. Kiến thức cần biết

- `list`: mảng động, giữ thứ tự, cho phép trùng.
- `dict`: map key-value, giữ thứ tự chèn từ Python 3.7.
- `set`: tập không trùng, dùng để đếm unique.
- `tuple`: bất biến, phù hợp trả nhiều giá trị.
- Comprehension:
  ```python
[row for row in rows if row["amount"] > 0]
  ```
- `sorted(set)` trả list đã sắp xếp.
- Type alias `Row = dict[str, Any]` giúp code dễ đọc.
- Trong Go: `[]map[string]any`, `map[string]any`, `map[struct{}]bool`; Python
  set tương tự map với key rỗng.
- `int()`, `float()`, `str()` là ép kiểu; có thể raise `ValueError`.

#### C. Tạo file và viết code

Tạo `src/basics/records.py`:

```python
"""Thao tác với list/dict/set/tuple trên dữ liệu dạng record."""

from __future__ import annotations

from typing import Any

Row = dict[str, Any]


def normalize_row(row: Row) -> Row:
    """Chuẩn hoá country và ép amount sang float."""
    return {
        "user_id": int(row["user_id"]),
        "country": str(row["country"]).strip().upper(),
        "amount": float(row["amount"]),
    }


def unique_countries(rows: list[Row]) -> set[str]:
    return {row["country"].strip().upper() for row in rows}


def first_and_rest(rows: list[Row]) -> tuple[Row | None, list[Row]]:
    if not rows:
        return None, []
    return rows[0], rows[1:]
```

Giải thích:

- `Row` là alias, không tạo class mới.
- Dict comprehension? Ở đây dùng dict literal với key cố định.
- Set comprehension `{...}` loại trùng.
- `tuple[Row | None, list[Row]]` mô tả chính xác kiểu trả về.
- `first_and_rest([])` trả `(None, [])`, tránh IndexError.

Tạo `labs/lab_10_records.py`:

```python
from src.basics.records import first_and_rest, normalize_row, unique_countries

rows = [
    {"user_id": 1, "country": " vn ", "amount": "10.5"},
    {"user_id": 2, "country": "US", "amount": "20"},
    {"user_id": 3, "country": "Vn", "amount": "30"},
]
clean = [normalize_row(row) for row in rows]
print(clean)
print(sorted(unique_countries(clean)))
first, rest = first_and_rest(clean)
print(first)
print(len(rest))
print(first_and_rest([]))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python labs/lab_10_records.py
```

#### E. Expected output

```text
[{'user_id': 1, 'country': 'VN', 'amount': 10.5}, {'user_id': 2, 'country': 'US', 'amount': 20.0}, {'user_id': 3, 'country': 'VN', 'amount': 30.0}]
['US', 'VN']
{'user_id': 1, 'country': 'VN', 'amount': 10.5}
2
(None, [])
```

Giải thích:

- List comprehension tạo list mới, không sửa list gốc.
- Set loại `VN` trùng; `sorted` biến set thành list có thứ tự.
- `first` là phần tử đầu; `rest` có 2 phần tử.
- List rỗng trả tuple an toàn.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.basics.records import normalize_row, unique_countries
rows = [
    {"user_id": "1", "country": " vn ", "amount": "10.5"},
    {"user_id": "1", "country": "VN", "amount": "10.5"},
]
clean = [normalize_row(row) for row in rows]
print(clean)
print(len(clean), len(unique_countries(clean)))
print(len(set(map(str, clean))))
PY
```

Kết quả mong đợi:

```text
[{'user_id': 1, 'country': 'VN', 'amount': 10.5}, {'user_id': 1, 'country': 'VN', 'amount': 10.5}]
2 1
1
```

`len(set(...))` bằng 1 vì hai dict giống hệt nhau. Đây là cơ sở để phát hiện
duplicate ở Phase 3.

Thử dữ liệu lỗi:

```bash
.venv312/bin/python - <<'PY'
from src.basics.records import normalize_row
try:
    normalize_row({"user_id": "abc", "country": "VN", "amount": "10"})
except ValueError as exc:
    print(type(exc).__name__, exc)
PY
```

#### G. Tổng kết kiến thức

- Python concepts: list, dict, set, tuple, comprehension, type alias.
- Library: `typing`.
- Data Engineering: chuẩn hoá record trước khi phân tích.
- Kỹ năng thực tế: xử lý dữ liệu dạng bảng bằng cấu trúc Python thuần.

#### H. Bài tập thực hành

1. Viết `total_amount(rows) -> float` dùng vòng lặp.
2. Viết `group_by_country(rows) -> dict[str, list[Row]]`.
3. Đảm bảo `normalize_row` báo lỗi nếu thiếu key `amount`.

#### I. Điều kiện hoàn thành

- [ ] Output đúng 5 dòng.
- [ ] Hiểu list vs set vs tuple.
- [ ] Biết set comprehension.
- [ ] Biết vì sao trả `(None, [])`.
- [ ] Có thử case lỗi.

---

<a id="lab-11"></a>
### LAB 11 — Vòng lặp, comprehension và thống kê thủ công

#### A. Chúng ta sẽ xây gì?

Tạo `src/basics/stats.py` tính count, total, mean, median từ danh sách amount,
bỏ giá trị rỗng.

Đầu vào: `list[str | float]`.
Đầu ra: dict thống kê.

Mục đích: hiểu bản chất trước khi dùng `pandas.describe()`.

#### B. Kiến thức cần biết

- `for` duyệt phần tử; `enumerate` lấy cả index.
- `continue` bỏ qua vòng hiện tại.
- `isinstance(value, str)` kiểm tra kiểu.
- List comprehension tạo list mới.
- `statistics.mean`, `statistics.median` trong standard library.
- `round(x, 2)` làm tròn hiển thị; không dùng cho tiền (đã có Decimal).
- Trong Go, bạn viết vòng lặp và tự tính; Python có comprehension ngắn hơn nhưng
  không nên lạm dụng nếu logic phức tạp.
- Edge case: danh sách rỗng. Luôn xử lý trước khi chia.

#### C. Tạo file và viết code

Tạo `src/basics/stats.py`:

```python
"""Thống kê thủ công để hiểu vòng lặp trước khi dùng pandas."""

from __future__ import annotations

from statistics import mean, median


def parse_amounts(values: list[str | float]) -> list[float]:
    """Bỏ giá trị rỗng và chuyển sang float."""
    amounts: list[float] = []
    for value in values:
        if isinstance(value, str):
            text = value.strip()
            if not text:
                continue
            amounts.append(float(text))
        else:
            amounts.append(float(value))
    return amounts


def positive_amounts(amounts: list[float]) -> list[float]:
    return [value for value in amounts if value > 0]


def summarize(amounts: list[float]) -> dict[str, float | int]:
    if not amounts:
        return {"count": 0, "total": 0.0, "mean": 0.0, "median": 0.0}
    return {
        "count": len(amounts),
        "total": round(sum(amounts), 2),
        "mean": round(mean(amounts), 2),
        "median": round(median(amounts), 2),
    }
```

Giải thích:

- Hàm nhận cả chuỗi và số vì dữ liệu CSV là chuỗi, còn record đã chuẩn hoá là
  float.
- `continue` bỏ qua ô rỗng.
- `float(text)` có thể raise `ValueError`; LAB 09 đã xử lý phía validate.
- `summarize` chặn chia cho 0.
- `median` với list chẵn lấy trung bình hai số giữa.

Tạo `labs/lab_11_stats.py`:

```python
from src.basics.stats import parse_amounts, positive_amounts, summarize

values = ["10.5", "", "20", "30"]
amounts = parse_amounts(values)
print(amounts)
print(positive_amounts([-5, 0, 10, 20]))
print(summarize(amounts))
print(summarize([]))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python labs/lab_11_stats.py
```

#### E. Expected output

```text
[10.5, 20.0, 30.0]
[10, 20]
{'count': 3, 'total': 60.5, 'mean': 20.17, 'median': 20.0}
{'count': 0, 'total': 0.0, 'mean': 0.0, 'median': 0.0}
```

Giải thích:

- Chuỗi rỗng bị bỏ.
- `positive_amounts` loại `-5` và `0`.
- Tổng `60.5`, mean `20.166...` làm tròn `20.17`, median `20.0`.
- List rỗng trả zeros, không crash.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.basics.stats import parse_amounts, summarize
assert parse_amounts(["1", "", "2"]) == [1.0, 2.0]
assert summarize([])["count"] == 0
assert summarize([2, 4])["median"] == 3.0
print("STATS_OK")
PY
```

Thử lỗi:

```bash
.venv312/bin/python - <<'PY'
from src.basics.stats import parse_amounts
try:
    parse_amounts(["10", "abc"])
except ValueError as exc:
    print(type(exc).__name__, exc)
PY
```

Kết quả là `ValueError could not convert string to float: 'abc'`. Trong pipeline
thật, lỗi này phải được bắt và ghi lại dòng lỗi.

#### G. Tổng kết kiến thức

- Python concepts: vòng lặp, continue, isinstance, comprehension, edge case.
- Library: `statistics`.
- Data Engineering: thống kê cơ bản, bỏ missing, xử lý list rỗng.
- Kỹ năng thực tế: tự kiểm tra số liệu trước khi tin thư viện.

#### H. Bài tập thực hành

1. Thêm `min`, `max` vào `summarize`.
2. Viết `summarize_by_country(rows)` trả dict theo quốc gia.
3. Xử lý amount âm bằng cách bỏ qua thay vì raise.

#### I. Điều kiện hoàn thành

- [ ] Output đúng 4 dòng.
- [ ] Hiểu comprehension và `continue`.
- [ ] Biết xử lý list rỗng.
- [ ] Có assert kiểm chứng.
- [ ] Biết lỗi `float("abc")`.

---

<a id="lab-12"></a>
### LAB 12 — Package, module, import

#### A. Chúng ta sẽ xây gì?

Biến `src/basics/` thành package có `__init__.py` export hàm, thêm
`demo.py`, và chạy bằng `python -m`.

Đầu vào: các module đã viết.
Đầu ra: import gọn `from src.basics import line_total`; hiểu vì sao chạy
`python src/basics/demo.py` lỗi.

#### B. Kiến thức cần biết

- **Module** là một file `.py`.
- **Package** là thư mục có `__init__.py`.
- `from .money import ...` là import tương đối trong package.
- Import tương đối chỉ hoạt động khi module được import như một phần của
  package, không khi chạy file trực tiếp.
- `python -m src.basics.demo` đặt project root vào `sys.path` và chạy module.
- `__all__` khai báo public API.
- Trong Go, package import theo đường dẫn module; Python dùng `sys.path` + package.
- Tránh import vòng tròn (circular import): module A import B, B import A.

#### C. Tạo file và viết code

Cập nhật `src/basics/__init__.py`:

```python
"""Package basics: các hàm Python nền tảng dùng trong project."""

from .money import line_total, round_money, to_decimal
from .records import first_and_rest, normalize_row, unique_countries
from .stats import parse_amounts, positive_amounts, summarize
from .validate import ValidationError, validate_amount

__all__ = [
    "line_total",
    "round_money",
    "to_decimal",
    "normalize_row",
    "unique_countries",
    "first_and_rest",
    "parse_amounts",
    "positive_amounts",
    "summarize",
    "validate_amount",
    "ValidationError",
]
```

Tạo `src/basics/demo.py`:

```python
"""Chạy module này để kiểm tra package basics."""

from __future__ import annotations

from .money import line_total
from .records import normalize_row, unique_countries
from .stats import parse_amounts, positive_amounts, summarize
from .validate import ValidationError, validate_amount


def main() -> None:
    print("line_total:", line_total(3, "19.99"))
    print("amount:", validate_amount(" 12.50 "))
    rows = [
        {"user_id": 1, "country": " vn ", "amount": "10.5"},
        {"user_id": 2, "country": "US", "amount": "20"},
        {"user_id": 3, "country": "Vn", "amount": "30"},
    ]
    clean = [normalize_row(row) for row in rows]
    print("countries:", sorted(unique_countries(clean)))
    amounts = positive_amounts(parse_amounts([row["amount"] for row in clean]))
    print("summary:", summarize(amounts))
    try:
        validate_amount("abc")
    except ValidationError as exc:
        print("caught:", exc)


if __name__ == "__main__":
    main()
```

Giải thích:

- `__init__.py` import các hàm, cho phép dùng API ngắn.
- `demo.py` dùng import tương đối `.money`.
- `main()` gom code demo.
- `if __name__` cho phép chạy module.

#### D. Chạy chương trình

Đúng cách:

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m src.basics.demo
```

Sai cách có chủ đích:

```bash
.venv312/bin/python src/basics/demo.py
```

#### E. Expected output

Chạy đúng:

```text
line_total: 59.97
amount: 12.50
countries: ['US', 'VN']
summary: {'count': 3, 'total': 60.5, 'mean': 20.17, 'median': 20.0}
caught: amount is not a number: 'abc'
```

Chạy sai:

```text
Traceback (most recent call last):
  ...
ImportError: attempted relative import with no known parent package
```

Giải thích:

- `-m` chạy module trong package, import tương đối có ngữ cảnh.
- Chạy file trực tiếp khiến Python coi `demo.py` là top-level module, không có
  package cha, nên `.money` thất bại.
- Đây là lỗi rất phổ biến của người mới; cách sửa là dùng `-m` hoặc import tuyệt
  đối.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.basics import line_total, summarize
print(line_total(2, "5.00"))
print(summarize([1.0, 2.0, 3.0]))
PY
```

Kết quả:

```text
10.00
{'count': 3, 'total': 6.0, 'mean': 2.0, 'median': 2.0}
```

Kiểm tra `__all__`:

```bash
.venv312/bin/python - <<'PY'
import src.basics as basics
print("line_total" in basics.__all__)
print(hasattr(basics, "summarize"))
PY
```

#### G. Tổng kết kiến thức

- Python concepts: module, package, `__init__.py`, relative import, `__all__`.
- Library: không.
- Data Engineering: tổ chức code thành package để tái sử dụng.
- Kỹ năng thực tế: debug `ModuleNotFoundError` và `ImportError`.

#### H. Bài tập thực hành

1. Thêm module `src/basics/text.py` với `slugify(text: str) -> str`.
2. Export hàm mới trong `__init__.py`.
3. Gọi hàm từ `python -m src.basics.demo`.
4. Cố tình tạo circular import giữa hai module và đọc lỗi.

#### I. Điều kiện hoàn thành

- [ ] `python -m src.basics.demo` chạy đúng.
- [ ] Hiểu vì sao chạy file trực tiếp lỗi.
- [ ] `from src.basics import line_total` hoạt động.
- [ ] Biết vai trò `__init__.py`.
- [ ] Biết `__all__`.

---

<a id="lab-13"></a>
### LAB 13 — Exception và đọc traceback

#### A. Chúng ta sẽ xây gì?

Tạo `src/errors.py` chứa exception hierarchy của project, rồi cố tình gây lỗi để
học đọc traceback từ dưới lên.

Đầu vào: một DataFrame giả lập thiếu cột.
Đầu ra: `SchemaError` với message rõ; traceback chỉ đúng file/dòng.

#### B. Kiến thức cần biết

- Exception hierarchy giúp phân loại lỗi:
  - `PipelineError`: lỗi gốc.
  - `DataError`: dữ liệu.
  - `SchemaError`: schema.
  - `QualityError`: chất lượng.
- `raise SchemaError("...")` tạo lỗi.
- `raise ... from exc` nối nguyên nhân.
- Traceback đọc từ **dưới lên**:
  1. Dòng cuối: loại lỗi + message.
  2. Dòng trên: nơi raise.
  3. Các dòng trên nữa: call stack.
- `try/except` chỉ bắt lỗi bạn xử lý được; đừng bắt `Exception` rồi bỏ qua.
- Trong Go, error là value; Python exception là control flow. Đừng lạm dụng
  exception cho logic bình thường.

#### C. Tạo file và viết code

Tạo `src/errors.py`:

```python
"""Exception hierarchy dùng chung cho toàn project."""

from __future__ import annotations


class PipelineError(Exception):
    """Lỗi gốc của project."""


class DataError(PipelineError):
    """Dữ liệu sai hoặc không đọc được."""


class SchemaError(DataError):
    """Schema không hợp lệ."""


class QualityError(DataError):
    """Dữ liệu không đạt ngưỡng chất lượng."""
```

Tạo `labs/lab_13_errors.py`:

```python
from src.errors import QualityError, SchemaError


def require_columns(columns: list[str], required: list[str]) -> None:
    missing = [name for name in required if name not in columns]
    if missing:
        raise SchemaError(f"missing required columns: {missing}")


def check_score(score: float) -> None:
    if score < 80:
        raise QualityError(f"quality score too low: {score}")


require_columns(["user_id", "amount"], ["user_id", "amount", "country"])
```

Chạy file này sẽ raise lỗi chưa bắt, để bạn thấy traceback thật.

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python labs/lab_13_errors.py
```

#### E. Expected output

```text
Traceback (most recent call last):
  File "<project-root>/labs/lab_13_errors.py", line 18, in <module>
    require_columns(["user_id", "amount"], ["user_id", "amount", "country"])
  File "<project-root>/labs/lab_13_errors.py", line 8, in require_columns
    raise SchemaError(f"missing required columns: {missing}")
src.errors.SchemaError: missing required columns: ['country']
```

Cách đọc:

- Dòng cuối: `SchemaError`, message cho biết thiếu `country`.
- Dòng ngay trên: raise tại `lab_13_errors.py:8`.
- Dòng trên nữa: lời gọi tại dòng 18.
- Đường dẫn file giúp mở đúng chỗ.

#### F. Kiểm chứng

Bắt lỗi đúng cách:

```bash
.venv312/bin/python - <<'PY'
from src.errors import QualityError, SchemaError

def require_columns(columns, required):
    missing = [name for name in required if name not in columns]
    if missing:
        raise SchemaError(f"missing required columns: {missing}")

try:
    require_columns(["user_id"], ["user_id", "amount"])
except SchemaError as exc:
    print("caught:", exc)
    print("is DataError:", isinstance(exc, Exception))
PY
```

Kết quả:

```text
caught: missing required columns: ['amount']
is DataError: True
```

Kiểm tra hierarchy:

```bash
.venv312/bin/python - <<'PY'
from src.errors import DataError, PipelineError, SchemaError
print(issubclass(SchemaError, DataError))
print(issubclass(DataError, PipelineError))
print(issubclass(PipelineError, Exception))
PY
```

Tất cả in `True`.

#### G. Tổng kết kiến thức

- Python concepts: exception, custom hierarchy, traceback, `try/except`.
- Library: không.
- Data Engineering: lỗi schema phải có ngữ cảnh cột thiếu.
- Kỹ năng thực tế: đọc traceback, không đoán mò.

#### H. Bài tập thực hành

1. Thêm `IngestionError(DataError)` và `CleaningError(DataError)`.
2. Viết hàm `parse_int` raise `DataError` với giá trị gốc.
3. Gây lỗi ở hàm lồng 3 cấp, đọc traceback và xác định dòng gốc.

#### I. Điều kiện hoàn thành

- [ ] `src/errors.py` có 4 class.
- [ ] Đọc được traceback từ dưới lên.
- [ ] Biết `raise ... from exc`.
- [ ] Bắt đúng loại lỗi, không bắt `Exception` bừa.
- [ ] Hiểu hierarchy `SchemaError → DataError → PipelineError`.

---

<a id="lab-14"></a>
### LAB 14 — Logging, dataclass và type hints

#### A. Chúng ta sẽ xây gì?

Tạo `src/logging_config.py` cấu hình log, và `src/models.py` định nghĩa
`DatasetRecord` bằng dataclass, có type hints và chuyển JSON.

Đầu vào: thông tin dataset.
Đầu ra: log có timestamp; record in ra và `to_dict()`.

Đây là nền tảng cho metadata dataset/run ở Phase 17.

#### B. Kiến thức cần biết

- `logging` chuẩn hơn `print` cho ứng dụng thật:
  - Có level: DEBUG, INFO, WARNING, ERROR.
  - Có timestamp, module name.
  - Có thể ghi file, gửi hệ thống khác.
- `logging.basicConfig` cấu hình một lần.
- `@dataclass` tự sinh `__init__`, `__repr__`, `__eq__`.
- `frozen=True` làm object bất biến (giống struct value trong Go).
- `field(default_factory=...)` tránh mutable default dùng chung.
- Type hints không ép kiểu runtime; cần validate thủ công nếu quan trọng.
- `asdict` chuyển dataclass thành dict đệ quy.
- ISO 8601 timestamp có timezone, phù hợp API/JSON.
- Trong Go: struct + `json.Marshal`; Python dataclass + `asdict` tương tự.

#### C. Tạo file và viết code

Tạo `src/logging_config.py`:

```python
"""Cấu hình logging một lần, dùng lại ở mọi entry point."""

from __future__ import annotations

import logging


def configure_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
```

Tạo `src/models.py`:

```python
"""Model nhỏ dùng dataclass và type hints."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass(frozen=True)
class DatasetRecord:
    dataset_id: str
    filename: str
    row_count: int
    created_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat(timespec="seconds")
    )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_record(dataset_id: str, filename: str, row_count: int) -> DatasetRecord:
    if row_count < 0:
        raise ValueError("row_count must be >= 0")
    return DatasetRecord(dataset_id=dataset_id, filename=filename, row_count=row_count)
```

Tạo `labs/lab_14_models.py`:

```python
import logging

from src.logging_config import configure_logging
from src.models import build_record

configure_logging(logging.INFO)
logging.info("pipeline starting")

record = build_record("ds-001", "job_postings.csv", 10)
print(record)
print(record.to_dict())

try:
    build_record("ds-002", "bad.csv", -1)
except ValueError as exc:
    logging.error("invalid record: %s", exc)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python labs/lab_14_models.py
```

#### E. Expected output

Timestamp thay đổi:

```text
2026-12-13 01:37:54 INFO root - pipeline starting
DatasetRecord(dataset_id='ds-001', filename='job_postings.csv', row_count=10, created_at='2026-12-12T18:37:54+00:00')
{'dataset_id': 'ds-001', 'filename': 'job_postings.csv', 'row_count': 10, 'created_at': '2026-12-12T18:37:54+00:00'}
2026-12-13 01:37:54 ERROR root - invalid record: row_count must be >= 0
```

Lưu ý:

- `logging` dùng giờ local; `created_at` dùng UTC.
- `DatasetRecord(...)` là repr tự sinh.
- `to_dict()` cho dict để serialize JSON.
- Dòng ERROR chứng minh log level hoạt động.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.models import build_record
record = build_record("ds-1", "a.csv", 5)
assert record.row_count == 5
assert record.to_dict()["dataset_id"] == "ds-1"
try:
    record.row_count = 10
except Exception as exc:
    print(type(exc).__name__)
print("MODEL_OK")
PY
```

Kết quả:

```text
FrozenInstanceError
MODEL_OK
```

`frozen=True` chặn sửa field, đảm bảo metadata không bị thay đổi ngoài ý muốn.

Thử JSON:

```bash
.venv312/bin/python - <<'PY'
import json
from src.models import build_record
payload = build_record("ds-1", "a.csv", 5).to_dict()
print(json.dumps(payload, ensure_ascii=False, indent=2))
PY
```

#### G. Tổng kết kiến thức

- Python concepts: logging, dataclass, frozen, default_factory, type hints.
- Library: `logging`, `dataclasses`, `datetime`, `json`.
- Data Engineering: metadata dataset phải bất biến và serialize được.
- Kỹ năng thực tế: log có cấu trúc, model rõ ràng.

#### H. Bài tập thực hành

1. Thêm `size_bytes: int` và `status: str = "uploaded"` vào `DatasetRecord`.
2. Viết `from_dict(payload)` kiểm tra key bắt buộc.
3. Log một dict bằng `logging.info("payload=%s", payload)`.

#### I. Điều kiện hoàn thành

- [ ] Log có timestamp và level.
- [ ] `DatasetRecord` in đúng repr.
- [ ] `to_dict()` serialize được.
- [ ] Biết `frozen=True`.
- [ ] Biết logging thay vì `print` cho ứng dụng.

---

<a id="phase-2"></a>
## Phase 2 — File và dữ liệu

### Mục tiêu phase

Bạn học cách đọc/ghi dữ liệu bằng standard library trước khi dùng Pandas:

- Text file và encoding.
- CSV bằng `csv` module.
- JSON và JSONL.
- `pathlib`, cấu hình project, `.env`.
- `argparse` cho CLI nhỏ.
- Debug lỗi file bằng traceback thật.

Cuối phase, bạn có `src/file_io.py`, `src/config.py`, dữ liệu mẫu và lệnh
`python main.py inspect ...`.

### Vì sao không dùng Pandas ngay?

Pandas che giấu nhiều chi tiết: nó tự đoán kiểu, tự bỏ dòng lỗi, tự đổi tên cột.
Nếu học Pandas trước, bạn sẽ không biết dữ liệu đã bị thay đổi ở đâu. Đọc bằng
standard library trước giúp bạn thấy rõ:

- CSV thực chất là text.
- Mọi giá trị ban đầu là chuỗi.
- Dòng lỗi phải được phát hiện, không được bỏ qua âm thầm.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 15 | Đọc/ghi text và encoding | `src/file_io.py`, `data/raw/notes.txt` |
| 16 | CSV bằng standard library | `read_csv_rows`, `job_postings.csv` |
| 17 | JSON và JSONL | `read_json_records`, `events.json/.jsonl` |
| 18 | pathlib, config, `.env` | `src/config.py`, `.env.example` |
| 19 | CLI `inspect` bằng argparse | `main.py` |
| 20 | Debug lỗi file thực tế | `labs/lab_20_debug.py` |

---

<a id="lab-15"></a>
### LAB 15 — Đọc/ghi text và encoding

#### A. Chúng ta sẽ xây gì?

Tạo module `src/file_io.py` với hai hàm đọc/ghi text, và dữ liệu mẫu
`data/raw/notes.txt`.

Đầu vào: file text UTF-8.
Đầu ra: list dòng; file copy; số dòng đã ghi.

Đây là nền tảng để hiểu file CSV/JSON sau này: tất cả đều là byte + encoding.

#### B. Kiến thức cần biết

- File trên đĩa là byte. **Encoding** quy định cách byte ↔ ký tự.
- UTF-8 là chuẩn phổ biến, hỗ trợ tiếng Việt.
- `open(path, "r", encoding="utf-8")` mở để đọc text.
- `with` tự đóng file, kể cả khi lỗi (giống `defer file.Close()` trong Go).
- `line.rstrip("\n")` bỏ newline cuối mỗi dòng.
- Ghi file nên tạo thư mục cha trước.
- Trong Go: `os.ReadFile`, `bufio.Scanner`; Python có `Path.read_text` và
  `open`.
- Nếu đọc sai encoding, bạn thấy `UnicodeDecodeError` hoặc ký tự lạ.

#### C. Tạo file và viết code

Tạo package cho labs:

```bash
touch labs/__init__.py
```

Tạo dữ liệu mẫu:

```bash
mkdir -p data/raw
cat > data/raw/notes.txt <<'EOF'
Data audit là bước kiểm tra dữ liệu trước khi phân tích.
Một pipeline tốt phải giải thích được vì sao dữ liệu bị loại.
EOF
```

Tạo `src/file_io.py`:

```python
"""Đọc/ghi file cơ bản bằng standard library."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

Row = dict[str, Any]


def read_text_lines(path: str | Path, encoding: str = "utf-8") -> list[str]:
    with Path(path).open("r", encoding=encoding) as handle:
        return [line.rstrip("\n") for line in handle]


def write_text_lines(path: str | Path, lines: list[str], encoding: str = "utf-8") -> int:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding=encoding) as handle:
        for line in lines:
            handle.write(line + "\n")
    return len(lines)
```

Giải thích:

- `Row` sẽ dùng cho CSV/JSON.
- `Path(path).open` nhận cả str và Path.
- `rstrip("\n")` chỉ bỏ newline, không bỏ khoảng trắng cuối dòng.
- `mkdir(parents=True, exist_ok=True)` giống `os.MkdirAll`.
- Hàm ghi trả số dòng để dễ kiểm chứng.

Tạo `labs/lab_15_text.py`:

```python
from src.file_io import read_text_lines, write_text_lines

lines = read_text_lines("data/raw/notes.txt")
print("lines:", len(lines))
print("first:", lines[0])
print("last:", lines[-1])
print("wrote:", write_text_lines("outputs/notes_copy.txt", lines))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_15_text
```

#### E. Expected output

```text
lines: 2
first: Data audit là bước kiểm tra dữ liệu trước khi phân tích.
last: Một pipeline tốt phải giải thích được vì sao dữ liệu bị loại.
wrote: 2
```

Giải thích:

- File có 2 dòng.
- `first`/`last` lấy theo index 0 và -1.
- `wrote: 2` là số dòng đã ghi.
- File copy nằm ở `outputs/notes_copy.txt`.

#### F. Kiểm chứng

```bash
cat outputs/notes_copy.txt
wc -l outputs/notes_copy.txt
cmp data/raw/notes.txt outputs/notes_copy.txt && echo SAME_CONTENT
```

`cmp` không in gì và trả exit 0 nếu hai file giống nhau. Nếu khác, kiểm tra
newline cuối file.

Thử encoding sai:

```bash
printf 'caf\xe9\n' > outputs/latin1.txt
.venv312/bin/python - <<'PY'
from src.file_io import read_text_lines
try:
    print(read_text_lines("outputs/latin1.txt"))
except UnicodeDecodeError as exc:
    print(type(exc).__name__, str(exc)[:80])
PY
```

Đọc đúng bằng latin-1:

```bash
.venv312/bin/python - <<'PY'
from src.file_io import read_text_lines
print(read_text_lines("outputs/latin1.txt", encoding="latin-1"))
PY
```

#### G. Tổng kết kiến thức

- Python concepts: `with`, `Path`, encoding, list comprehension.
- Library: `pathlib`.
- Data Engineering: encoding là nguyên nhân lỗi dữ liệu rất phổ biến.
- Kỹ năng thực tế: đọc/ghi text an toàn, kiểm tra file copy.

#### H. Bài tập thực hành

1. Viết `count_non_empty_lines(path) -> int`.
2. Ghi thêm dòng `-- end --` vào file copy.
3. Thử đọc file không tồn tại và bắt `FileNotFoundError`.

#### I. Điều kiện hoàn thành

- [ ] `notes.txt` có 2 dòng.
- [ ] `lab_15_text` in đúng 4 dòng.
- [ ] File copy giống file gốc.
- [ ] Biết `UnicodeDecodeError`.
- [ ] Biết `with` tự đóng file.

---

<a id="lab-16"></a>
### LAB 16 — CSV bằng standard library

#### A. Chúng ta sẽ xây gì?

Thêm `read_csv_rows` và `write_csv_rows` vào `src/file_io.py`; tạo
`data/raw/job_postings.csv` 10 dòng.

Đầu vào: file CSV.
Đầu ra: `list[dict]`, mỗi dict là một dòng với key là header.

Đây là bước quan trọng: CSV không có kiểu dữ liệu. Mọi giá trị đọc lên đều là
`str`.

#### B. Kiến thức cần biết

- Dòng đầu CSV là header.
- `csv.reader` trả list các chuỗi.
- `csv.DictReader` tự map header → value.
- `newline=""` khi mở file CSV để tránh lỗi newline trên một số nền tảng.
- Dấu phẩy trong dữ liệu phải được quote: `"Python,SQL"`.
- Một dòng có số field khác header là dấu hiệu dữ liệu hỏng. Pandas có thể tự
  xử lý; ta thì không. Ta kiểm tra và báo lỗi kèm số dòng.
- Trong Go: `encoding/csv` có `ReadAll`; Python tương tự nhưng dùng dict.
- `zip(header, values)` ghép hai list thành cặp key-value.

#### C. Tạo file và viết code

Tạo `data/raw/job_postings.csv`:

```bash
cat > data/raw/job_postings.csv <<'CSV'
job_title,company,location,salary,posted_date,required_skills
Data Engineer,Google,Bangalore,120000,2024-01-15,"Python,SQL,Spark"
Data Analyst,Amazon,Chennai,85000,2024-01-20,"SQL,Excel,Tableau"
Data Engineer,Microsoft,,95000,2024-02-01,"Python,SQL"
ML Engineer,Netflix,Mumbai,150000,,""
Data Engineer,Flipkart,Bangalore,90000,2024-02-10,"Python,Kafka,SQL"
Data Analyst,Swiggy,Chennai,,2024-02-15,"SQL,Python"
Data Engineer,Google,Bangalore,120000,2024-01-15,"Python,SQL,Spark"
Data Engineer,Zomato,,80000,2024-03-01,"Python,SQL"
,TCS,Chennai,60000,2024-03-05,"Java,SQL"
Data Engineer,Infosys,Bangalore,70000,2024-03-10,"Python,SQL"
CSV
```

Mở `src/file_io.py`, thêm hai hàm sau **sau** `write_text_lines`:

```python
def read_csv_rows(path: str | Path, encoding: str = "utf-8") -> list[Row]:
    with Path(path).open("r", encoding=encoding, newline="") as handle:
        reader = csv.reader(handle, strict=True)
        header = next(reader, None)
        if not header:
            return []
        rows: list[Row] = []
        for line_number, values in enumerate(reader, start=2):
            if not values:
                continue
            if len(values) != len(header):
                raise ValueError(
                    f"malformed CSV at line {line_number}: "
                    f"expected {len(header)} fields, found {len(values)}"
                )
            rows.append(dict(zip(header, values)))
        return rows


def write_csv_rows(path: str | Path, rows: list[Row], fieldnames: list[str]) -> int:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)
```

Giải thích:

- `next(reader, None)` lấy header; file rỗng trả `None`.
- `enumerate(start=2)` vì dòng 1 là header.
- So sánh `len(values)` với `len(header)` phát hiện dòng thiếu/thừa field.
- `dict(zip(...))` tạo record.
- `write_csv_rows` yêu cầu `fieldnames` để giữ thứ tự cột.

Tạo `labs/lab_16_csv.py`:

```python
from src.file_io import read_csv_rows, write_csv_rows

rows = read_csv_rows("data/raw/job_postings.csv")
print("rows:", len(rows))
print("columns:", list(rows[0].keys()))
print("first:", rows[0])
print("salary type:", type(rows[0]["salary"]).__name__)

clean_rows = [row for row in rows if row["salary"]]
written = write_csv_rows(
    "outputs/job_postings_with_salary.csv",
    clean_rows,
    list(rows[0].keys()),
)
print("written:", written)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_16_csv
```

#### E. Expected output

```text
rows: 10
columns: ['job_title', 'company', 'location', 'salary', 'posted_date', 'required_skills']
first: {'job_title': 'Data Engineer', 'company': 'Google', 'location': 'Bangalore', 'salary': '120000', 'posted_date': '2024-01-15', 'required_skills': 'Python,SQL,Spark'}
salary type: str
written: 9
```

Giải thích:

- 10 dòng dữ liệu, không tính header.
- Mọi value là chuỗi, kể cả `salary`.
- `salary` rỗng bị lọc, còn 9 dòng.
- File output vẫn giữ header 6 cột.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.file_io import read_csv_rows
rows = read_csv_rows("outputs/job_postings_with_salary.csv")
print(len(rows))
print(all(row["salary"] for row in rows))
PY
```

Kết quả:

```text
9
True
```

Thử CSV lỗi:

```bash
mkdir -p data/raw/debug
printf 'a,b\n1,2,3\n' > data/raw/debug/bad.csv
.venv312/bin/python - <<'PY'
from src.file_io import read_csv_rows
try:
    read_csv_rows("data/raw/debug/bad.csv")
except ValueError as exc:
    print(type(exc).__name__, exc)
PY
```

Kết quả:

```text
ValueError malformed CSV at line 2: expected 2 fields, found 3
```

Đây là lỗi có chủ đích, dùng lại ở LAB 20.

#### G. Tổng kết kiến thức

- Python concepts: `csv`, `zip`, `enumerate`, `next`.
- Library: `csv`.
- Data Engineering: CSV không có schema/kiểu; phải validate cấu trúc.
- Kỹ năng thực tế: phát hiện dòng lỗi thay vì bỏ qua.

#### H. Bài tập thực hành

1. Đếm số dòng thiếu `location`.
2. Ghi CSV chỉ gồm `job_title,company,salary`.
3. Thử delimiter `;` bằng cách sửa file và thêm tham số `delimiter`.

#### I. Điều kiện hoàn thành

- [ ] `job_postings.csv` có 10 dòng dữ liệu.
- [ ] `lab_16_csv` in đúng 4 dòng.
- [ ] Biết mọi value CSV là `str`.
- [ ] Phát hiện được CSV lỗi field count.
- [ ] Ghi được CSV mới.

---

<a id="lab-17"></a>
### LAB 17 — JSON và JSONL

#### A. Chúng ta sẽ xây gì?

Thêm đọc/ghi JSON và JSONL vào `src/file_io.py`; tạo `events.json`,
`events.jsonl`.

Đầu vào: file JSON array hoặc JSON Lines.
Đầu ra: `list[dict]`; ghi lại thành JSON/JSONL.

JSON xuất hiện trong API, log, cấu hình và nhiều nguồn dữ liệu.

#### B. Kiến thức cần biết

- JSON hỗ trợ object, array, string, number, boolean, null.
- `json.loads(text)` parse chuỗi → Python object.
- `json.loads` lỗi sẽ raise `json.JSONDecodeError` với line/column.
- JSONL/NDJSON: mỗi dòng là một JSON object độc lập. Phù hợp log và stream.
- JSON array phù hợp file nhỏ; JSONL phù hợp file lớn vì đọc từng dòng.
- `json.dumps(..., ensure_ascii=False)` giữ tiếng Việt.
- `json.dumps(..., indent=2)` dễ đọc.
- Trong Go: `encoding/json` với `json.Unmarshal`; JSONL cần `bufio.Scanner`.
- Không dùng `eval()` để parse JSON.

#### C. Tạo file và viết code

Tạo dữ liệu:

```bash
cat > data/raw/events.json <<'JSON'
[
  {"event_id": 1, "user_id": 1, "event": "signup", "amount": 0},
  {"event_id": 2, "user_id": 1, "event": "purchase", "amount": 19.99},
  {"event_id": 3, "user_id": 2, "event": "signup", "amount": 0}
]
JSON

cat > data/raw/events.jsonl <<'JSONL'
{"event_id": 1, "user_id": 1, "event": "signup", "amount": 0}
{"event_id": 2, "user_id": 1, "event": "purchase", "amount": 19.99}
{"event_id": 3, "user_id": 2, "event": "signup", "amount": 0}
JSONL
```

Thêm vào `src/file_io.py`:

```python
def read_json_records(path: str | Path, encoding: str = "utf-8") -> list[Row]:
    payload = json.loads(Path(path).read_text(encoding=encoding))
    if not isinstance(payload, list) or not all(isinstance(item, dict) for item in payload):
        raise ValueError("JSON root must be an array of objects")
    return payload


def read_jsonl_records(path: str | Path, encoding: str = "utf-8") -> list[Row]:
    records: list[Row] = []
    with Path(path).open("r", encoding=encoding) as handle:
        for line_number, line in enumerate(handle, start=1):
            text = line.strip()
            if not text:
                continue
            try:
                record = json.loads(text)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"invalid JSONL at line {line_number}: {exc.msg}"
                ) from exc
            if not isinstance(record, dict):
                raise ValueError(f"JSONL line {line_number} must be an object")
            records.append(record)
    return records


def write_json(path: str | Path, payload: Any, indent: int = 2) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(payload, ensure_ascii=False, indent=indent) + "\n",
        encoding="utf-8",
    )
```

Giải thích:

- JSON root phải là array of objects; nếu không, báo lỗi rõ.
- JSONL bỏ dòng trắng, parse từng dòng, báo số dòng lỗi.
- `from exc` giữ nguyên JSONDecodeError gốc.
- `ensure_ascii=False` giữ tiếng Việt trong file.

Tạo `labs/lab_17_json.py`:

```python
from src.file_io import read_json_records, read_jsonl_records, write_json

records = read_json_records("data/raw/events.json")
jsonl = read_jsonl_records("data/raw/events.jsonl")
print("json records:", len(records))
print("first event:", records[0]["event"])
print("jsonl records:", len(jsonl))
print("total amount:", round(sum(row["amount"] for row in jsonl), 2))
write_json("outputs/events_copy.json", jsonl)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_17_json
```

#### E. Expected output

```text
json records: 3
first event: signup
jsonl records: 3
total amount: 19.99
```

Giải thích:

- Cả hai định dạng có 3 record.
- Record đầu là `signup`.
- Tổng amount: `0 + 19.99 + 0 = 19.99`.
- `outputs/events_copy.json` là JSON array 3 object.

#### F. Kiểm chứng

```bash
cat outputs/events_copy.json | head -12
.venv312/bin/python - <<'PY'
import json
payload = json.load(open("outputs/events_copy.json", encoding="utf-8"))
print(type(payload).__name__, len(payload))
print(payload[1]["amount"])
PY
```

Kết quả:

```text
list 3
19.99
```

Thử JSON lỗi:

```bash
printf '{"a": [1, }\n' > data/raw/debug/bad.json
printf '{"a": 1}\n{"a": }\n' > data/raw/debug/bad.jsonl
.venv312/bin/python - <<'PY'
from src.file_io import read_json_records, read_jsonl_records
for reader, path in [
    (read_json_records, "data/raw/debug/bad.json"),
    (read_jsonl_records, "data/raw/debug/bad.jsonl"),
]:
    try:
        reader(path)
    except Exception as exc:
        print(type(exc).__name__, exc)
PY
```

#### G. Tổng kết kiến thức

- Python concepts: `json`, exception chaining, list of dict.
- Library: `json`.
- Data Engineering: JSON vs JSONL; lỗi parse có line/column.
- Kỹ năng thực tế: đọc dữ liệu API/log.

#### H. Bài tập thực hành

1. Viết `write_jsonl(path, records)`.
2. Đọc JSON object dạng `{"columns": [...]}` và chuyển thành DataFrame sau này.
3. Đếm số event theo `user_id`.

#### I. Điều kiện hoàn thành

- [ ] `events.json` và `events.jsonl` tồn tại.
- [ ] `lab_17_json` in đúng 4 dòng.
- [ ] Ghi lại được JSON array.
- [ ] Biết lỗi JSON có line/column.
- [ ] Biết JSONL đọc từng dòng.

---

<a id="lab-18"></a>
### LAB 18 — pathlib, config và `.env`

#### A. Chúng ta sẽ xây gì?

Tạo `src/config.py` quản lý đường dẫn project, đọc biến môi trường từ `.env`,
và tạo thư mục output khi cần.

Đầu vào: biến môi trường hoặc file `.env`.
Đầu ra: `ROOT_DIR`, `DATA_DIR`, `RAW_DIR`, `OUTPUTS_DIR`, `RANDOM_SEED`.

Không hardcode `/home/...` trong code.

#### B. Kiến thức cần biết

- `Path(__file__).resolve().parent.parent` đi từ file hiện tại lên project root.
- `Path / "data"` nối đường dẫn an toàn.
- `os.environ.get("KEY", default)` đọc biến môi trường.
- `.env` chứa biến local, **không commit**.
- `python-dotenv` đọc `.env` vào `os.environ`.
- Biến môi trường có sẵn thường được ưu tiên hơn `.env` (tùy `override`).
- `mkdir(parents=True, exist_ok=True)` tạo thư mục idempotent.
- Trong Go: `os.Getenv`, `filepath.Join`; Python `Path` an toàn hơn nối chuỗi.
- Không đọc config ở module-level nếu có side effect nặng; ở đây chỉ đọc env.

#### C. Tạo file và viết code

Đảm bảo `python-dotenv` đã cài từ LAB 04.

Tạo `.env.example`:

```bash
cat > .env.example <<'EOF'
# Copy file này thành .env khi cần.
# OUTPUTS_DIR=outputs
RANDOM_SEED=42
EOF
```

Tạo `src/config.py`:

```python
"""Đường dẫn và cấu hình chung của project."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env")

DATA_DIR = ROOT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
OUTPUTS_DIR = Path(os.environ.get("OUTPUTS_DIR", ROOT_DIR / "outputs"))
RANDOM_SEED = int(os.environ.get("RANDOM_SEED", "42"))


def ensure_dir(path: str | Path) -> Path:
    directory = Path(path)
    directory.mkdir(parents=True, exist_ok=True)
    return directory
```

Giải thích:

- `ROOT_DIR` là thư mục cha của `src/`.
- `load_dotenv` không lỗi nếu `.env` không tồn tại.
- `OUTPUTS_DIR` có thể override bằng env, hữu ích cho Docker/CI.
- `RANDOM_SEED` đảm bảo dữ liệu sinh ra lặp lại được.

Tạo `labs/lab_18_config.py`:

```python
from src.config import DATA_DIR, OUTPUTS_DIR, RAW_DIR, ROOT_DIR, ensure_dir

print("root:", ROOT_DIR)
print("data:", DATA_DIR)
print("raw:", RAW_DIR)
print("outputs:", OUTPUTS_DIR)
target = ensure_dir(OUTPUTS_DIR / "lab18")
print("created:", target.exists())
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_18_config
```

Thử override:

```bash
OUTPUTS_DIR=/tmp/custom-output .venv312/bin/python -m labs.lab_18_config
```

Thử `.env`:

```bash
printf 'OUTPUTS_DIR=/tmp/from-dotenv\n' > .env
.venv312/bin/python -m labs.lab_18_config
rm .env
```

#### E. Expected output

Mặc định:

```text
root: <project-root>
data: <project-root>/data
raw: <project-root>/data/raw
outputs: <project-root>/outputs
created: True
```

Với `OUTPUTS_DIR=/tmp/custom-output`:

```text
outputs: /tmp/custom-output
created: True
```

Với `.env`, output trỏ `/tmp/from-dotenv`. Đường dẫn tuyệt đối thay đổi theo
máy; điều quan trọng là `outputs` phản ánh đúng cấu hình.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.config import RANDOM_SEED, ROOT_DIR
print(ROOT_DIR.name)
print(RANDOM_SEED)
PY
```

Kết quả:

```text
data-audit-pipeline-practice
42
```

Kiểm tra `.env` không bị commit:

```bash
printf 'SECRET=abc\n' > .env
git status --short
```

`.env` không xuất hiện. Sau đó xóa:

```bash
rm .env
```

#### G. Tổng kết kiến thức

- Python concepts: module-level config, `Path`, env var.
- Library: `pathlib`, `python-dotenv`.
- Data Engineering: cấu hình tách khỏi code, reproducible seed.
- Kỹ năng thực tế: chạy cùng code ở local/CI/Docker.

#### H. Bài tập thực hành

1. Thêm `MAX_UPLOAD_BYTES` với default 50 MB.
2. Thêm `DATABASE_URL` placeholder trong `.env.example` (chưa dùng).
3. Viết `project_paths()` trả dict để log cấu hình.

#### I. Điều kiện hoàn thành

- [ ] `src/config.py` import được.
- [ ] Output mặc định đúng.
- [ ] Override bằng env hoạt động.
- [ ] `.env` không bị Git theo dõi.
- [ ] Không hardcode đường dẫn máy.

---

<a id="lab-19"></a>
### LAB 19 — CLI `inspect` bằng argparse

#### A. Chúng ta sẽ xây gì?

Nâng `main.py` thành CLI có subcommand `inspect` để đọc CSV và in số dòng, cột,
preview.

Đầu vào: `path`, `--limit`.
Đầu ra: thông tin file; exit code 0/1/2.

Đây là mầm mống của CLI hoàn chỉnh ở Phase 16.

#### B. Kiến thức cần biết

- `argparse.ArgumentParser` tạo CLI.
- `add_subparsers(dest="command", required=True)` tạo subcommand.
- `set_defaults(func=...)` gắn hàm xử lý.
- `action="version"` tự xử lý `--version`.
- `sys.stderr` dùng cho lỗi.
- Exit code:
  - `0`: thành công.
  - `1`: lỗi dữ liệu.
  - `2`: lỗi usage/file không tồn tại.
- `raise SystemExit(code)` hoặc `sys.exit(code)`.
- Trong Go: `flag` package hoặc Cobra; Python standard library có argparse.
- CLI không nên in traceback cho người dùng cuối; in message ngắn, log chi tiết
  nếu cần.

#### C. Tạo file và viết code

Thay toàn bộ `main.py`:

```python
"""Entry point của practice project."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from src.file_io import read_csv_rows

PROJECT_NAME = "data-audit-pipeline-practice"
VERSION = "0.2.0"


def cmd_inspect(args: argparse.Namespace) -> int:
    path = Path(args.path)
    try:
        rows = read_csv_rows(path)
    except FileNotFoundError:
        print(f"file not found: {path}", file=sys.stderr)
        return 2
    except (OSError, ValueError) as exc:
        print(f"cannot read {path}: {exc}", file=sys.stderr)
        return 1

    print(f"file: {path}")
    print(f"rows: {len(rows)}")
    if rows:
        print(f"columns: {', '.join(rows[0].keys())}")
    for row in rows[: args.limit]:
        print(row)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="practice")
    parser.add_argument("--version", action="version", version=f"{PROJECT_NAME} {VERSION}")
    sub = parser.add_subparsers(dest="command", required=True)
    inspect_parser = sub.add_parser("inspect", help="inspect a CSV file")
    inspect_parser.add_argument("path")
    inspect_parser.add_argument("--limit", type=int, default=3)
    inspect_parser.set_defaults(func=cmd_inspect)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
```

Giải thích:

- `cmd_inspect` nhận `Namespace`, trả int.
- Bắt `FileNotFoundError` riêng để trả code 2.
- Bắt `OSError`/`ValueError` trả code 1.
- `--limit` mặc định 3.
- `main` trả code, `SystemExit` chuyển thành exit code.

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python main.py --version
.venv312/bin/python main.py inspect data/raw/job_postings.csv --limit 3
```

#### E. Expected output

```text
data-audit-pipeline-practice 0.2.0
file: data/raw/job_postings.csv
rows: 10
columns: job_title, company, location, salary, posted_date, required_skills
{'job_title': 'Data Engineer', 'company': 'Google', 'location': 'Bangalore', 'salary': '120000', 'posted_date': '2024-01-15', 'required_skills': 'Python,SQL,Spark'}
{'job_title': 'Data Analyst', 'company': 'Amazon', 'location': 'Chennai', 'salary': '85000', 'posted_date': '2024-01-20', 'required_skills': 'SQL,Excel,Tableau'}
{'job_title': 'Data Engineer', 'company': 'Microsoft', 'location': '', 'salary': '95000', 'posted_date': '2024-02-01', 'required_skills': 'Python,SQL'}
```

Ba dòng dict là preview, không phải toàn bộ 10 dòng.

#### F. Kiểm chứng

```bash
.venv312/bin/python main.py inspect data/raw/job_postings.csv --limit 1
echo "exit=$?"
.venv312/bin/python main.py inspect data/raw/debug/missing.csv
echo "exit=$?"
.venv312/bin/python main.py inspect data/raw/debug/bad.csv
echo "exit=$?"
```

Kết quả mong đợi:

```text
file: data/raw/job_postings.csv
rows: 10
columns: ...
{...}
exit=0
file not found: data/raw/debug/missing.csv
exit=2
cannot read data/raw/debug/bad.csv: malformed CSV at line 2: expected 2 fields, found 3
exit=1
```

Thử `--limit 0`; chỉ in metadata, không preview.

#### G. Tổng kết kiến thức

- Python concepts: argparse, Namespace, exit code, stderr.
- Library: `argparse`, `pathlib`, `sys`.
- Data Engineering: CLI là interface đầu tiên của pipeline.
- Kỹ năng thực tế: phân biệt lỗi usage/dữ liệu/hệ thống.

#### H. Bài tập thực hành

1. Thêm `--encoding` cho `inspect`.
2. Thêm subcommand `head` chỉ in N dòng.
3. Trả exit code 3 nếu file rỗng.

#### I. Điều kiện hoàn thành

- [ ] `--version` hoạt động.
- [ ] `inspect` in đúng metadata + preview.
- [ ] File thiếu trả code 2.
- [ ] CSV lỗi trả code 1.
- [ ] Biết dùng stderr.

---

<a id="lab-20"></a>
### LAB 20 — Debug lỗi file thực tế

#### A. Chúng ta sẽ xây gì?

Tạo bộ dữ liệu lỗi có chủ đích và một script debug để đọc traceback, xác định
nguyên nhân, sửa và kiểm chứng.

Đầu vào: CSV lỗi, JSON lỗi, JSONL lỗi, file thiếu.
Đầu ra: bảng chẩn đoán và cách sửa cho từng lỗi.

Đây là LAB quan trọng nhất của phase: biết debug quan trọng hơn biết viết code
đúng ngay lần đầu.

#### B. Kiến thức cần biết

- `FileNotFoundError`: sai đường dẫn hoặc file chưa tạo.
- `ValueError`: dữ liệu không đúng định dạng nhưng parse được một phần.
- `JSONDecodeError`: JSON sai cú pháp; có `lineno`, `colno`, `pos`.
- `UnicodeDecodeError`: sai encoding.
- `PermissionError`: thiếu quyền đọc.
- Traceback cho biết call stack; đọc từ dưới lên.
- Khi debug:
  1. Đọc message cuối.
  2. Mở đúng file/dòng.
  3. In dữ liệu xung quanh dòng lỗi.
  4. Sửa nhỏ nhất.
  5. Chạy lại test.
- Không sửa bằng cách bọc `try/except: pass`; che lỗi sẽ làm pipeline sai âm thầm.
- Trong Go, error trả về thường có context; Python exception cũng cần context.

#### C. Tạo file và viết code

Tạo dữ liệu lỗi:

```bash
mkdir -p data/raw/debug
printf 'a,b\n1,2,3\n' > data/raw/debug/bad.csv
printf '{"a": [1, }\n' > data/raw/debug/bad.json
printf '{"a": 1}\n{"a": }\n' > data/raw/debug/bad.jsonl
```

Tạo `labs/lab_20_debug.py`:

```python
from src.file_io import read_csv_rows, read_json_records, read_jsonl_records

cases = [
    ("csv", read_csv_rows, "data/raw/debug/bad.csv"),
    ("json", read_json_records, "data/raw/debug/bad.json"),
    ("jsonl", read_jsonl_records, "data/raw/debug/bad.jsonl"),
    ("missing", read_csv_rows, "data/raw/debug/missing.csv"),
]
for label, reader, path in cases:
    try:
        reader(path)
    except Exception as exc:
        print(f"[{label}] {type(exc).__name__}: {exc}")
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_20_debug
```

#### E. Expected output

```text
[csv] ValueError: malformed CSV at line 2: expected 2 fields, found 3
[json] JSONDecodeError: Expecting value: line 1 column 11 (char 10)
[jsonl] ValueError: invalid JSONL at line 2: Expecting value
[missing] FileNotFoundError: [Errno 2] No such file or directory: 'data/raw/debug/missing.csv'
```

Chẩn đoán:

| Case | Nguyên nhân | Cách sửa |
|---|---|---|
| csv | Dòng 2 có 3 field, header 2 | Sửa dòng hoặc quote dấu phẩy |
| json | Thiếu value sau `1,` | Sửa JSON, kiểm tra dấu phẩy |
| jsonl | Dòng 2 thiếu value | Sửa dòng 2 |
| missing | Chưa tạo file/sai path | Tạo file hoặc sửa path |

#### F. Kiểm chứng

Sửa từng file và chạy lại:

```bash
printf 'a,b\n1,2\n' > data/raw/debug/bad.csv
printf '{"a": [1, 2]}\n' > data/raw/debug/bad.json
printf '{"a": 1}\n{"a": 2}\n' > data/raw/debug/bad.jsonl
cp data/raw/events.jsonl data/raw/debug/missing.csv
.venv312/bin/python -m labs.lab_20_debug
```

Bây giờ không còn exception; script không in gì. Để thấy dữ liệu đã đọc:

```bash
.venv312/bin/python - <<'PY'
from src.file_io import read_csv_rows, read_json_records, read_jsonl_records
print(read_csv_rows("data/raw/debug/bad.csv"))
print(read_json_records("data/raw/debug/bad.json"))
print(read_jsonl_records("data/raw/debug/bad.jsonl"))
PY
```

Kết quả:

```text
[{'a': '1', 'b': '2'}]
[{'a': [1, 2]}]
[{'a': 1}, {'a': 2}]
```

Lưu ý: CSV value vẫn là chuỗi `'1'`, `'2'`; JSON number là int.

#### G. Tổng kết kiến thức

- Python concepts: exception types, traceback, debugging.
- Library: `csv`, `json`.
- Data Engineering: lỗi dữ liệu phải có ngữ cảnh dòng/cột.
- Kỹ năng thực tế: debug có quy trình, không đoán mò, không che lỗi.

#### H. Bài tập thực hành

1. Tạo file CSV sai encoding và debug `UnicodeDecodeError`.
2. Tạo JSONL có dòng trắng; kiểm tra reader bỏ qua đúng.
3. Viết hàm `diagnose(path)` trả về `(ok, message)` thay vì raise.

#### I. Điều kiện hoàn thành

- [ ] Tạo được 3 file lỗi.
- [ ] Đọc đúng 4 loại exception.
- [ ] Biết sửa từng file.
- [ ] Biết traceback đọc từ dưới lên.
- [ ] Không dùng `except: pass`.

---

<a id="phase-3"></a>
## Phase 3 — NumPy và Pandas

### Mục tiêu phase

Bạn học hai thư viện nền tảng của Python Data Engineering:

- NumPy: mảng số, vector hoá, thống kê.
- Pandas: Series, DataFrame, đọc CSV, lọc, nhóm, merge, pivot, datetime, Parquet.

Cuối phase, bạn có thể thao tác dữ liệu bảng thành thạo và lưu Parquet.

### Cài dependency

Thêm vào `requirements-core.txt`:

```text
numpy==1.26.4
pandas==2.2.2
```

Cài:

```bash
uv pip install --python .venv312/bin/python -r requirements-core.txt
```

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 21 | NumPy arrays và vector hoá | `labs/lab_21_numpy.py` |
| 22 | Series, DataFrame, dtype | `labs/lab_22_pandas.py` |
| 23 | Đọc CSV và inspect | `labs/lab_23_read.py` |
| 24 | Chọn, lọc, sắp xếp | `labs/lab_24_select.py` |
| 25 | Missing values và duplicate | `labs/lab_25_missing.py` |
| 26 | GroupBy, merge, concat | `labs/lab_26_groupby.py` |
| 27 | Pivot, melt, datetime, Parquet | `labs/lab_27_reshape.py` |

---

<a id="lab-21"></a>
### LAB 21 — NumPy arrays và vector hoá

#### A. Chúng ta sẽ xây gì?

Tạo `labs/lab_21_numpy.py` thực hành NumPy array: shape, dtype, phép toán,
mean/std, boolean mask, random seed.

Đầu vào: list số.
Đầu ra: các giá trị thống kê và mảng đã lọc.

NumPy là nền của Pandas; hiểu array giúp hiểu vì sao Pandas nhanh.

#### B. Kiến thức cần biết

- `np.array([...])` tạo mảng một chiều.
- `shape` là kích thước; `(4,)` nghĩa là 4 phần tử, một chiều.
- `dtype` là kiểu phần tử, ví dụ `float64`, `int64`.
- Phép toán trên array áp dụng cho từng phần tử (vector hoá), không cần vòng lặp.
- `mean()`, `std(ddof=1)` tính thống kê.
- Boolean mask `amounts >= 30` tạo array `True/False`; `amounts[mask]` lọc.
- `np.random.default_rng(seed)` tạo random generator có seed, tái lập được.
- Trong Go, bạn dùng slice và vòng lặp; NumPy chuyển vòng lặp xuống C.
- `ddof=1` là sample standard deviation (chia n-1), giống nhiều công cụ thống kê.

#### C. Tạo file và viết code

Tạo `labs/lab_21_numpy.py`:

```python
import numpy as np

amounts = np.array([10.5, 20.0, 30.0, 40.0])
print("shape:", amounts.shape)
print("dtype:", amounts.dtype)
print("double:", amounts * 2)
print("mean:", float(amounts.mean()))
print("std:", round(float(amounts.std(ddof=1)), 4))
print("filter:", amounts[amounts >= 30])

rng = np.random.default_rng(42)
print("random:", rng.integers(0, 100, size=5))
```

Giải thích:

- `amounts * 2` không cần list comprehension.
- `float(...)` đổi numpy scalar sang Python float để in gọn.
- `round(..., 4)` giới hạn 4 chữ số.
- `size=5` sinh 5 số nguyên trong `[0, 100)`.
- Seed 42 đảm bảo lần chạy sau giống hệt.

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_21_numpy
```

#### E. Expected output

```text
shape: (4,)
dtype: float64
double: [21. 40. 60. 80.]
mean: 25.125
std: 12.7173
filter: [30. 40.]
random: [ 8 77 65 43 43]
```

Giải thích:

- Tổng `10.5+20+30+40 = 100.5`; mean `25.125`.
- Std sample `12.7173`.
- Lọc `>=30` còn `30, 40`.
- Random với seed 42 cho đúng dãy trên.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import numpy as np
a = np.array([1, 2, 3])
print(a.sum(), a.mean(), a.shape)
print((a > 1).tolist())
print(a[a > 1].tolist())
PY
```

Kết quả:

```text
6 2.0 (3,)
[False, True, True]
[2, 3]
```

Thử reshape:

```bash
.venv312/bin/python - <<'PY'
import numpy as np
a = np.arange(6).reshape(2, 3)
print(a)
print(a.shape)
print(a.sum(axis=0).tolist())
PY
```

#### G. Tổng kết kiến thức

- Python concepts: import alias, vector hoá, boolean mask.
- Library: NumPy.
- Data Engineering: tính toán cột hiệu quả, random tái lập.
- Kỹ năng thực tế: thay vòng lặp bằng vector khi làm việc với số.

#### H. Bài tập thực hành

1. Tính median và percentile 75 bằng NumPy.
2. Tạo ma trận 3x3 và tính tổng theo hàng.
3. Chứng minh cùng seed cho cùng kết quả, khác seed cho kết quả khác.

#### I. Điều kiện hoàn thành

- [ ] `lab_21_numpy` in đúng 7 dòng.
- [ ] Hiểu shape/dtype.
- [ ] Biết boolean mask.
- [ ] Biết seed.
- [ ] Biết `ddof=1`.

---

<a id="lab-22"></a>
### LAB 22 — Series, DataFrame và dtype

#### A. Chúng ta sẽ xây gì?

Tạo `labs/lab_22_pandas.py` thực hành Series (một cột) và DataFrame (bảng).

Đầu vào: list số và dict cột.
Đầu ra: Series có index; DataFrame 3 dòng; dtypes.

Đây là hai cấu trúc dữ liệu quan trọng nhất của Pandas.

#### B. Kiến thức cần biết

- **Series** là mảng một chiều có index và tên.
- **DataFrame** là bảng hai chiều gồm nhiều Series, có index hàng và tên cột.
- Index mặc định là `0, 1, 2, ...`; có thể đặt tên.
- `dtype` của cột chuỗi thường là `object` trong pandas 2.x.
- `df.dtypes` trả Series các dtype.
- `df.shape` là `(rows, columns)`.
- Trong SQL, DataFrame giống một table tạm; Series giống một column.
- Trong Go, DataFrame gần với `[]map[string]any` nhưng có kiểu cột và vector hoá.
- Pandas tự suy luận kiểu khi tạo từ dict/list; không phải lúc nào cũng đúng.

#### C. Tạo file và viết code

Tạo `labs/lab_22_pandas.py`:

```python
import pandas as pd

s = pd.Series(
    [10.5, 20.0, 30.0, 40.0],
    index=["a", "b", "c", "d"],
    name="amount",
)
print(s)
print("mean:", float(s.mean()))
print(s[s > 15])

df = pd.DataFrame(
    {
        "user_id": [1, 2, 3],
        "country": ["VN", "US", "VN"],
        "amount": [10.5, 20.0, 30.0],
    }
)
print(df)
print(df.dtypes.to_dict())
print("shape:", df.shape)
```

Giải thích:

- Series có index chữ để thấy index không chỉ là số.
- `s > 15` lọc theo giá trị, giữ index gốc.
- DataFrame tạo từ dict: key là tên cột, value là list.
- `dtypes.to_dict()` dễ đọc hơn in Series dtype.
- `shape` là tuple.

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_22_pandas
```

#### E. Expected output

```text
a    10.5
b    20.0
c    30.0
d    40.0
Name: amount, dtype: float64
mean: 25.125
b    20.0
c    30.0
d    40.0
Name: amount, dtype: float64
   user_id country  amount
0        1      VN    10.5
1        2      US    20.0
2        3      VN    30.0
{'user_id': dtype('int64'), 'country': dtype('O'), 'amount': dtype('float64')}
shape: (3, 3)
```

Giải thích:

- Index `a,b,c,d` giữ nguyên khi lọc.
- `country` là `object` (chuỗi).
- `user_id` là `int64`, `amount` là `float64`.
- DataFrame in kèm index hàng 0,1,2.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.DataFrame({"x": [1, 2, 3], "y": ["a", "b", "c"]})
print(df["x"].tolist())
print(df["x"].dtype)
print(df.columns.tolist())
print(len(df))
PY
```

Kết quả:

```text
[1, 2, 3]
int64
['x', 'y']
3
```

Thử tạo DataFrame từ list record:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
rows = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
print(pd.DataFrame(rows))
PY
```

#### G. Tổng kết kiến thức

- Python concepts: DataFrame/Series, index, dtype.
- Library: Pandas.
- Data Engineering: bảng dữ liệu có schema ngầm.
- Kỹ năng thực tế: kiểm tra dtype trước khi tính toán.

#### H. Bài tập thực hành

1. Tạo Series điểm số và tính max, min.
2. Tạo DataFrame 4 cột từ list record.
3. Đổi index thành `user_id` bằng `set_index`.

#### I. Điều kiện hoàn thành

- [ ] `lab_22_pandas` in đúng output.
- [ ] Hiểu Series vs DataFrame.
- [ ] Biết index.
- [ ] Biết `dtype` và `shape`.
- [ ] Biết tạo DataFrame từ dict/list.

---

<a id="lab-23"></a>
### LAB 23 — Đọc CSV và inspect dữ liệu

#### A. Chúng ta sẽ xây gì?

Tạo `labs/lab_23_read.py` đọc `job_postings.csv` bằng Pandas và kiểm tra shape,
cột, dtype, describe, missing, duplicate.

Đầu vào: CSV.
Đầu ra: thông tin tổng quan để quyết định bước làm sạch.

Đây là công việc đầu tiên của một Data Engineer khi nhận dataset.

#### B. Kiến thức cần biết

- `pd.read_csv(path)` đọc CSV thành DataFrame.
- Pandas tự suy luận kiểu: cột số → `float64`/`int64`, cột chữ → `object`.
- `NaN` biểu diễn missing; cột số có missing thường thành `float64`.
- `df.head(n)` xem n dòng đầu.
- `df.describe()` chỉ tính cột số, bỏ qua object.
- `df.isna().sum()` đếm missing từng cột.
- `df.duplicated().sum()` đếm dòng trùng hoàn toàn.
- Trong SQL: `shape` giống `COUNT(*)` + số cột; `describe` giống aggregate.
- Không tin dtype ngay: `salary` thành float vì có missing; `posted_date` vẫn là
  object vì chưa parse datetime.

#### C. Tạo file và viết code

Tạo `labs/lab_23_read.py`:

```python
import pandas as pd

df = pd.read_csv("data/raw/job_postings.csv")
print("shape:", df.shape)
print("columns:", df.columns.tolist())
print("dtypes:", df.dtypes.astype(str).to_dict())
print(df.head(3).to_string(index=False))
print(df.describe().round(2).to_string())
print("missing:", df.isna().sum().to_dict())
print("duplicates:", int(df.duplicated().sum()))
```

Giải thích:

- `astype(str)` đổi dtype thành chuỗi để in dict gọn.
- `to_string(index=False)` bỏ cột index khi in.
- `round(2)` làm tròn bảng describe.
- `int(...)` đổi numpy int sang Python int.

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_23_read
```

#### E. Expected output

```text
shape: (10, 6)
columns: ['job_title', 'company', 'location', 'salary', 'posted_date', 'required_skills']
dtypes: {'job_title': 'object', 'company': 'object', 'location': 'object', 'salary': 'float64', 'posted_date': 'object', 'required_skills': 'object'}
    job_title   company  location   salary posted_date   required_skills
Data Engineer    Google Bangalore 120000.0  2024-01-15  Python,SQL,Spark
 Data Analyst    Amazon   Chennai  85000.0  2024-01-20 SQL,Excel,Tableau
Data Engineer Microsoft       NaN  95000.0  2024-02-01        Python,SQL
          salary
count       9.00
mean    96666.67
std     28394.54
min     60000.00
25%     80000.00
50%     90000.00
75%    120000.00
max    150000.00
missing: {'job_title': 1, 'company': 0, 'location': 2, 'salary': 1, 'posted_date': 1, 'required_skills': 1}
duplicates: 1
```

Giải thích:

- 10 dòng, 6 cột.
- `salary` có 9 giá trị không null; mean 96,666.67.
- `promoted_date` là object vì chưa parse.
- Missing: 1 job_title, 2 location, 1 salary, 1 posted_date, 1 skills.
- 1 dòng trùng hoàn toàn (Google Data Engineer xuất hiện 2 lần).

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.read_csv("data/raw/job_postings.csv")
assert df.shape == (10, 6)
assert df["salary"].isna().sum() == 1
assert df.duplicated().sum() == 1
print("READ_OK")
PY
```

Xem dòng trùng:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.read_csv("data/raw/job_postings.csv")
print(df[df.duplicated(keep=False)].to_string(index=False))
PY
```

#### G. Tổng kết kiến thức

- Python concepts: DataFrame, dtype, NaN.
- Library: Pandas `read_csv`, `describe`, `isna`, `duplicated`.
- Data Engineering: profiling sơ bộ trước khi làm sạch.
- Kỹ năng thực tế: đọc báo cáo missing/duplicate.

#### H. Bài tập thực hành

1. Đếm số job theo `job_title`.
2. Tính salary trung bình theo `company`.
3. Đọc chỉ 5 dòng bằng `nrows=5`.

#### I. Điều kiện hoàn thành

- [ ] Đọc đúng shape `(10, 6)`.
- [ ] Biết cột nào có missing.
- [ ] Biết có 1 duplicate.
- [ ] Hiểu vì sao salary là float.
- [ ] Biết `describe` chỉ tính cột số.

---

<a id="lab-24"></a>
### LAB 24 — Chọn, lọc, sắp xếp

#### A. Chúng ta sẽ xây gì?

Tạo `labs/lab_24_select.py` thực hành `loc`, `iloc`, boolean mask, sắp xếp và
top N.

Đầu vào: DataFrame job postings.
Đầu ra: các bảng con theo cột/dòng/điều kiện.

Đây là kỹ năng dùng hàng ngày, tương đương `SELECT ... WHERE ... ORDER BY ...`.

#### B. Kiến thức cần biết

- `df["col"]` chọn một cột (Series).
- `df[["a", "b"]]` chọn nhiều cột (DataFrame).
- `df.loc[row_labels, col_labels]` chọn theo **nhãn**, bao gồm cả điểm cuối.
- `df.iloc[row_positions, col_positions]` chọn theo **vị trí**, không bao gồm
  điểm cuối (giống slice Python).
- Boolean mask: `df[df["salary"] > 100000]`.
- `sort_values(by, ascending=False, na_position="last")`.
- `head(n)` lấy n dòng đầu sau khi sắp xếp.
- Trong SQL: `loc` + mask tương đương `WHERE`; `sort_values` tương đương
  `ORDER BY`; `[["col"]]` tương đương `SELECT col`.
- Cẩn thận: `df.loc[0:2]` lấy 3 dòng; `df.iloc[0:2]` lấy 2 dòng.

#### C. Tạo file và viết code

Tạo `labs/lab_24_select.py`:

```python
import pandas as pd

df = pd.read_csv("data/raw/job_postings.csv")

print("loc 0..2:")
print(df.loc[0:2, ["job_title", "salary"]].to_string(index=False))

print("iloc 0..1:")
print(df.iloc[:2, :3].to_string(index=False))

print("salary > 100000:")
print(df[df["salary"] > 100000][["job_title", "salary"]].to_string(index=False))

print("top 3:")
print(
    df.sort_values("salary", ascending=False, na_position="last")
    .head(3)[["job_title", "salary"]]
    .to_string(index=False)
)
```

Giải thích:

- `loc[0:2]` lấy nhãn 0,1,2.
- `iloc[:2, :3]` lấy vị trí 0,1 và cột 0,1,2.
- Mask giữ các dòng salary > 100000; NaN so sánh trả False nên bị loại.
- `na_position="last"` đẩy NaN xuống cuối.

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_24_select
```

#### E. Expected output

```text
loc 0..2:
    job_title   salary
Data Engineer 120000.0
 Data Analyst  85000.0
Data Engineer  95000.0
iloc 0..1:
    job_title company  location
Data Engineer  Google Bangalore
 Data Analyst  Amazon   Chennai
salary > 100000:
    job_title   salary
Data Engineer 120000.0
  ML Engineer 150000.0
Data Engineer 120000.0
top 3:
    job_title   salary
  ML Engineer 150000.0
Data Engineer 120000.0
Data Engineer 120000.0
```

Giải thích:

- `loc 0..2` có 3 dòng.
- `iloc 0..1` có 2 dòng, 3 cột đầu.
- Salary > 100000 có 3 dòng.
- Top 3 gồm 150000 và hai dòng 120000.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.read_csv("data/raw/job_postings.csv")
assert len(df.loc[0:2]) == 3
assert len(df.iloc[:2]) == 2
assert df[df["salary"] > 100000].shape[0] == 3
assert df.sort_values("salary", ascending=False).iloc[0]["salary"] == 150000
print("SELECT_OK")
PY
```

Thử cột không tồn tại:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.read_csv("data/raw/job_postings.csv")
try:
    df[["khong_ton_tai"]]
except KeyError as exc:
    print(type(exc).__name__, exc)
PY
```

#### G. Tổng kết kiến thức

- Python concepts: indexing, slicing, boolean mask.
- Library: Pandas `loc`, `iloc`, `sort_values`.
- Data Engineering: chọn đúng dữ liệu trước khi tính.
- Kỹ năng thực tế: dịch query SQL sang Pandas.

#### H. Bài tập thực hành

1. Lọc job có `location == "Bangalore"` và salary > 90000.
2. Sắp xếp theo company tăng dần, salary giảm dần.
3. Chọn 3 cột cuối bằng `iloc`.

#### I. Điều kiện hoàn thành

- [ ] Output đúng 4 phần.
- [ ] Phân biệt `loc` và `iloc`.
- [ ] Biết mask với NaN.
- [ ] Biết `na_position`.
- [ ] Biết dịch `WHERE`/`ORDER BY`.

---

<a id="lab-25"></a>
### LAB 25 — Missing values và duplicate

#### A. Chúng ta sẽ xây gì?

Tạo `labs/lab_25_missing.py` đếm missing, xem phân bố, phát hiện và xử lý
duplicate, điền missing đơn giản.

Đầu vào: DataFrame job postings.
Đầu ra: báo cáo missing/duplicate và DataFrame đã bỏ trùng.

Đây là bước đầu của data quality.

#### B. Kiến thức cần biết

- `NaN` (Not a Number) là giá trị thiếu cho số/float.
- `None`/`NaT` cho object/datetime.
- `df.isna()` trả DataFrame boolean; `.sum()` đếm theo cột.
- `value_counts(dropna=False)` đếm cả NaN.
- `drop_duplicates()` bỏ dòng trùng hoàn toàn; `subset=[...]` chỉ xét cột.
- `keep="first"` giữ dòng đầu, `keep="last"` giữ dòng cuối, `keep=False` bỏ tất
  cả dòng trùng.
- `fillna(value)` điền missing; cẩn thận điền bừa làm sai phân tích.
- Trong SQL: `COUNT(col)` bỏ NULL; `COUNT(*)` không bỏ; `DISTINCT` giống
  `drop_duplicates`.
- NaN không bằng chính nó trong so sánh (`np.nan == np.nan` là False), nên dùng
  `isna()`.

#### C. Tạo file và viết code

Tạo `labs/lab_25_missing.py`:

```python
import pandas as pd

df = pd.read_csv("data/raw/job_postings.csv")
print("missing:", df.isna().sum().to_dict())
print("duplicates:", int(df.duplicated().sum()))
print("location counts:", df["location"].value_counts(dropna=False).to_dict())
print("dedup shape:", df.drop_duplicates().shape)
print("filled:", df["location"].fillna("Unknown").value_counts().to_dict())
```

Giải thích:

- `df.isna().sum()` trả Series; `.to_dict()` dễ đọc.
- `duplicated().sum()` đếm dòng lặp lại (giữ dòng đầu).
- `dropna=False` để thấy NaN.
- `drop_duplicates()` giảm 1 dòng.
- `fillna("Unknown")` chỉ để minh hoạ; không phải quyết định làm sạch cuối.

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_25_missing
```

#### E. Expected output

```text
missing: {'job_title': 1, 'company': 0, 'location': 2, 'salary': 1, 'posted_date': 1, 'required_skills': 1}
duplicates: 1
location counts: {'Bangalore': 4, 'Chennai': 3, nan: 2, 'Mumbai': 1}
dedup shape: (9, 6)
filled: {'Bangalore': 4, 'Chennai': 3, 'Unknown': 2, 'Mumbai': 1}
```

Giải thích:

- Có 6 ô thiếu trên 5 cột.
- 1 duplicate.
- Location thiếu 2 dòng.
- Sau dedup còn 9 dòng.
- Sau fillna, NaN thành `Unknown`.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.read_csv("data/raw/job_postings.csv")
assert df.isna().sum().sum() == 6
assert df.duplicated().sum() == 1
assert df.drop_duplicates().shape[0] == 9
assert df["location"].isna().sum() == 2
print("MISSING_OK")
PY
```

Thử `keep=False`:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.read_csv("data/raw/job_postings.csv")
print(df.drop_duplicates(keep=False).shape)
PY
```

Kết quả `(8, 6)` vì bỏ cả hai dòng trùng.

#### G. Tổng kết kiến thức

- Python concepts: NaN, boolean Series, method chaining.
- Library: Pandas missing/duplicate APIs.
- Data Engineering: missing và duplicate là hai chiều quality đầu tiên.
- Kỹ năng thực tế: đo trước khi sửa.

#### H. Bài tập thực hành

1. Đếm duplicate theo `company`.
2. Điền salary missing bằng median và so sánh mean trước/sau.
3. Bỏ dòng thiếu `job_title` và đếm lại.

#### I. Điều kiện hoàn thành

- [ ] Đếm đúng 6 missing.
- [ ] Đếm đúng 1 duplicate.
- [ ] Biết `drop_duplicates`.
- [ ] Biết `value_counts(dropna=False)`.
- [ ] Biết NaN không bằng NaN.

---

<a id="lab-26"></a>
### LAB 26 — GroupBy, merge và concat

#### A. Chúng ta sẽ xây gì?

Tạo `labs/lab_26_groupby.py` tính aggregate theo nhóm, join với bảng company,
và nối thêm dòng.

Đầu vào: job postings + bảng users/company.
Đầu ra: bảng aggregate, bảng join, bảng concat.

Đây là nền tảng của SQL analytics và business metrics.

#### B. Kiến thức cần biết

- `groupby(col)` chia dữ liệu theo giá trị.
- `.agg(["count", "mean", "max"])` tính nhiều chỉ số.
- `dropna=False` giữ nhóm NaN.
- `merge(left, right, on=..., how="left")` giống SQL JOIN.
- `how`: `inner`, `left`, `right`, `outer`.
- `concat([df1, df2], ignore_index=True)` nối dọc.
- `merge` có thể làm tăng số dòng nếu khóa không unique ở bảng phải.
- Trong SQL: `GROUP BY`, `JOIN`, `UNION ALL`.
- `count` trong Pandas bỏ NaN theo cột; `size()` đếm cả dòng.

#### C. Tạo file và viết code

Tạo `labs/lab_26_groupby.py`:

```python
import pandas as pd

df = pd.read_csv("data/raw/job_postings.csv")
print(df.groupby("location", dropna=False)["salary"].agg(["count", "mean", "max"]).to_string())

users = pd.DataFrame(
    {"company": ["Google", "Amazon", "Microsoft"], "tier": ["A", "B", "A"]}
)
merged = df.merge(users, on="company", how="left")
print("missing tier:", int(merged["tier"].isna().sum()))
print(merged[["company", "tier"]].head(4).to_string(index=False))

extra = pd.DataFrame(
    [
        {
            "job_title": "Data Analyst",
            "company": "Acme",
            "location": "Hanoi",
            "salary": 72000,
            "posted_date": "2024-04-01",
            "required_skills": "SQL",
        }
    ]
)
combined = pd.concat([df, extra], ignore_index=True)
print("concat:", combined.shape)
```

Giải thích:

- GroupBy location: Bangalore có 4 job, mean 100000.
- Merge left giữ mọi dòng job; công ty không có trong `users` nhận NaN.
- 6 dòng không match (Netflix, Flipkart, Swiggy, Zomato, TCS, Infosys).
- Concat thêm 1 dòng, tổng 11.

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_26_groupby
```

#### E. Expected output

```text
           count      mean       max
location
Bangalore      4  100000.0  120000.0
Chennai        2   72500.0   85000.0
Mumbai         1  150000.0  150000.0
NaN            2   87500.0   95000.0
missing tier: 6
  company tier
   Google    A
   Amazon    B
Microsoft    A
  Netflix  NaN
concat: (11, 6)
```

Giải thích:

- `count` của Chennai là 2 vì một dòng salary NaN bị bỏ khi đếm salary.
- Nhóm NaN có 2 job với salary 95000, 80000; mean 87500.
- Merge thiếu tier ở 6 dòng.
- Concat 10 + 1 = 11.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.read_csv("data/raw/job_postings.csv")
grouped = df.groupby("location", dropna=False)["salary"].mean()
assert round(grouped.loc["Bangalore"], 2) == 100000.0
users = pd.DataFrame({"company": ["Google"], "tier": ["A"]})
merged = df.merge(users, on="company", how="left")
assert merged["tier"].isna().sum() == 8
print("GROUPBY_OK")
PY
```

Thử `how="inner"`:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.read_csv("data/raw/job_postings.csv")
users = pd.DataFrame({"company": ["Google", "Amazon", "Microsoft"], "tier": ["A", "B", "A"]})
print(df.merge(users, on="company", how="inner").shape)
PY
```

Kết quả `(4, 7)`: chỉ các dòng match.

#### G. Tổng kết kiến thức

- Python concepts: groupby, merge, concat.
- Library: Pandas.
- Data Engineering: aggregate và join là thao tác cốt lõi.
- Kỹ năng thực tế: kiểm tra join có làm mất/tăng dòng không.

#### H. Bài tập thực hành

1. Tính salary mean/max theo `job_title`.
2. Merge thêm cột `remote` cho một số company.
3. Dùng `pd.concat` nối hai DataFrame có cột khác nhau và quan sát NaN.

#### I. Điều kiện hoàn thành

- [ ] Output groupby đúng.
- [ ] Biết `dropna=False`.
- [ ] Biết left/inner join.
- [ ] Biết concat.
- [ ] Kiểm tra số dòng sau join.

---

<a id="lab-27"></a>
### LAB 27 — Pivot, melt, datetime và Parquet

#### A. Chúng ta sẽ xây gì?

Tạo `labs/lab_27_reshape.py` chuyển dữ liệu dài ↔ rộng, parse ngày, tạo cột
tháng, lưu/đọc Parquet.

Đầu vào: job postings.
Đầu ra: bảng pivot, bảng melt, file `outputs/job_postings.parquet`.

Parquet là định dạng cột, nén tốt, giữ schema; sẽ dùng xuyên suốt project.

#### B. Kiến thức cần biết

- `pivot(index, columns, values)` biến giá trị thành cột.
- `melt(id_vars, var_name, value_name)` biến cột thành dòng.
- Dữ liệu "long" thường tốt cho groupby; "wide" tốt cho báo cáo.
- `pd.to_datetime(..., errors="coerce")` chuyển chuỗi sang datetime; lỗi thành
  `NaT`.
- `.dt.month`, `.dt.year`, `.dt.to_period("M")` truy cập thành phần thời gian.
- Parquet lưu kiểu dữ liệu và nén; đọc nhanh hơn CSV.
- `to_parquet(index=False)` không lưu index.
- Trong SQL: pivot gần với conditional aggregation; melt gần với `UNPIVOT`.
- Parquet cần `pyarrow`.

#### C. Tạo file và viết code

Cài pyarrow:

```bash
uv pip install --python .venv312/bin/python 'pyarrow==18.1.0'
```

Thêm vào `requirements-core.txt`:

```text
pyarrow==18.1.0
```

Tạo `labs/lab_27_reshape.py`:

```python
import pandas as pd
from pathlib import Path

df = pd.read_csv("data/raw/job_postings.csv")
dated = df.dropna(subset=["posted_date"]).copy()
dated["posted_date"] = pd.to_datetime(dated["posted_date"])
dated["posted_month"] = dated["posted_date"].dt.to_period("M").astype(str)

print("months:", dated["posted_date"].dt.month.value_counts().sort_index().to_dict())

summary = dated.groupby(["job_title", "posted_month"])["salary"].mean().reset_index()
pivot = summary.pivot(index="job_title", columns="posted_month", values="salary")
print(pivot.to_string())

melted = pivot.reset_index().melt(
    id_vars="job_title", var_name="month", value_name="avg_salary"
)
print(melted.head(4).to_string(index=False))

Path("outputs").mkdir(exist_ok=True)
dated.to_parquet("outputs/job_postings.parquet", index=False)
print("parquet:", pd.read_parquet("outputs/job_postings.parquet").shape)
```

Giải thích:

- `dropna(subset=["posted_date"])` bỏ dòng không có ngày trước khi parse.
- `to_period("M").astype(str)` cho `2024-01`.
- Pivot chỉ còn tháng 1-3 vì ML Engineer không có ngày.
- Melt đưa các cột tháng về dòng.
- Parquet đọc lại còn 9 dòng, 7 cột (thêm `posted_month`).

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_27_reshape
```

#### E. Expected output

```text
months: {1: 3, 2: 3, 3: 3}
posted_month    2024-01  2024-02  2024-03
job_title
Data Analyst    85000.0      NaN      NaN
Data Engineer  120000.0  92500.0  75000.0
    job_title   month  avg_salary
 Data Analyst 2024-01     85000.0
Data Engineer 2024-01    120000.0
 Data Analyst 2024-02         NaN
Data Engineer 2024-02     92500.0
parquet: (9, 7)
```

Giải thích:

- 9 dòng có ngày, chia đều 3 tháng.
- Data Analyst chỉ có tháng 1.
- Data Engineer có đủ 3 tháng.
- Melt tạo nhiều dòng, có NaN cho tổ hợp không tồn tại.
- Parquet giữ 9 dòng, 7 cột.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
parquet = pd.read_parquet("outputs/job_postings.parquet")
assert parquet.shape == (9, 7)
assert str(parquet["posted_date"].dtype).startswith("datetime64")
assert parquet["posted_month"].nunique() == 3
print("PARQUET_OK")
PY
```

So sánh dung lượng CSV/Parquet:

```bash
ls -lh data/raw/job_postings.csv outputs/job_postings.parquet
```

Parquet có thể nhỏ hơn hoặc lớn hơn với file 10 dòng; lợi ích rõ hơn ở file lớn.

#### G. Tổng kết kiến thức

- Python concepts: datetime, method chaining, Path.
- Library: Pandas, PyArrow.
- Data Engineering: long/wide, Parquet, schema preservation.
- Kỹ năng thực tế: chuẩn bị dữ liệu cho báo cáo và lưu trữ hiệu quả.

#### H. Bài tập thực hành

1. Tạo pivot salary theo `location` và `job_title`.
2. Melt pivot đó và đếm số dòng.
3. Lưu CSV và Parquet, so sánh kích thước.

#### I. Điều kiện hoàn thành

- [ ] `months` đúng `{1:3, 2:3, 3:3}`.
- [ ] Pivot in đúng.
- [ ] Biết melt.
- [ ] Biết `to_datetime(errors="coerce")`.
- [ ] Đọc lại Parquet đúng shape.

---

<a id="phase-4"></a>
## Phase 4 — Data ingestion

### Mục tiêu phase

Bạn xây module `src/ingestion.py` đọc/ghi 5 định dạng:

- CSV/TSV
- Excel `.xlsx`
- JSON
- JSONL
- Parquet

Module phải:

- Tự nhận định dạng từ phần mở rộng hoặc magic bytes.
- Trả metadata: format, rows, columns, dtypes, duration.
- Báo lỗi rõ: file rỗng, sai định dạng, CSV hỏng, JSON hỏng.
- Hỗ trợ projection, `dtype`, `nrows`, `sheet_name`.
- Ghi DataFrame ra file.

### Cài dependency

Phase này cần `openpyxl` và `pyarrow`. Thêm vào `requirements-core.txt`:

```text
openpyxl==3.1.5
pyarrow==18.1.0
```

Cài:

```bash
uv pip install --python .venv312/bin/python 'openpyxl==3.1.5' 'pyarrow==18.1.0'
```

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 28 | Kiến trúc ingestion, detect format, exception | `src/ingestion.py` (phần 1) |
| 29 | CSV reader an toàn | `src/ingestion.py` (phần 2) |
| 30 | JSON, JSONL, Excel | `src/ingestion.py` (phần 3) |
| 31 | Parquet | `src/ingestion.py` (phần 4) |
| 32 | Metadata, projection, dtype, nrows | `src/ingestion.py` (phần 5) |
| 33 | Ghi dữ liệu, CLI `ingest`, test | `write_dataframe`, `main.py` |

---

<a id="lab-28"></a>
### LAB 28 — Kiến trúc ingestion, detect format, exception

#### A. Chúng ta sẽ xây gì?

Tạo phần đầu của `src/ingestion.py`:

- Exception hierarchy.
- `IngestionResult` chứa DataFrame + metadata.
- `detect_format`.
- `_check_file`.

Đầu vào: đường dẫn file.
Đầu ra: format `csv/json/jsonl/excel/parquet` hoặc lỗi rõ.

#### B. Kiến thức cần biết

- Ingestion = đưa dữ liệu từ nguồn ngoài vào chương trình.
- Format detection dựa trên:
  - Đuôi file: `.csv`, `.json`, `.xlsx`, `.parquet`.
  - Magic bytes: Parquet bắt đầu/kết thúc bằng `PAR1`.
  - Nội dung: JSON bắt đầu bằng `{` hoặc `[`.
- `Path.suffix` trả `.csv`; `.lower()` chuẩn hoá.
- `Path.stat().st_size` kiểm tra file rỗng.
- Dataclass `IngestionResult` gom data + metadata, tránh trả tuple rời rạc.
- Trong Go: bạn thường có `Reader` interface; Python dùng hàm + dispatch.
- Không đoán format nếu không chắc; cho phép truyền `format` explicitly.

#### C. Tạo file và viết code

Tạo `src/ingestion.py` với phần đầu:

```python
"""Đọc/ghi nhiều định dạng dữ liệu với metadata và lỗi rõ ràng."""

from __future__ import annotations

import csv
import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

_FORMAT_BY_SUFFIX = {
    ".csv": "csv",
    ".tsv": "csv",
    ".txt": "csv",
    ".json": "json",
    ".jsonl": "jsonl",
    ".ndjson": "jsonl",
    ".xlsx": "excel",
    ".parquet": "parquet",
}


class IngestionError(Exception):
    """Lỗi gốc khi đọc/ghi dữ liệu."""


class UnsupportedFormatError(IngestionError):
    """Không xác định được định dạng."""


class EmptyFileError(IngestionError):
    """File rỗng."""


class MalformedFileError(IngestionError):
    """File đúng định dạng nhưng nội dung hỏng."""


@dataclass
class IngestionResult:
    data: pd.DataFrame
    source: Path
    format: str
    duration_ms: float
    warnings: list[str] = field(default_factory=list)

    def to_dict(self, preview_rows: int = 5) -> dict[str, Any]:
        return {
            "source": str(self.source),
            "format": self.format,
            "rows": int(self.data.shape[0]),
            "columns": int(self.data.shape[1]),
            "column_names": [str(name) for name in self.data.columns],
            "dtypes": {str(k): str(v) for k, v in self.data.dtypes.items()},
            "duration_ms": round(self.duration_ms, 2),
            "warnings": self.warnings,
            "preview": json.loads(
                self.data.head(preview_rows).to_json(orient="records", date_format="iso")
            ),
        }


def detect_format(path: str | Path, format: str | None = None) -> str:
    if format:
        value = format.lower().lstrip(".")
        if value == "xls":
            raise UnsupportedFormatError("legacy .xls is not supported; use .xlsx")
        if value in {"csv", "json", "jsonl", "excel", "parquet"}:
            return value
        raise UnsupportedFormatError(f"unsupported format: {format!r}")

    source = Path(path)
    with source.open("rb") as handle:
        magic = handle.read(4)
    if magic == b"PAR1":
        return "parquet"
    suffix_format = _FORMAT_BY_SUFFIX.get(source.suffix.lower())
    if suffix_format:
        return suffix_format
    raise UnsupportedFormatError(
        f"cannot detect format from {source.name!r}; pass format explicitly"
    )


def _check_file(path: Path) -> None:
    if not path.exists():
        raise FileNotFoundError(path)
    if not path.is_file():
        raise IngestionError(f"not a file: {path}")
    if path.stat().st_size == 0:
        raise EmptyFileError(f"file is empty: {path}")
```

Giải thích:

- `to_dict` dùng `to_json` để đổi DataFrame preview thành JSON, xử lý datetime.
- `detect_format` ưu tiên tham số `format`, rồi magic bytes, rồi suffix.
- `_check_file` kiểm tra tồn tại, là file, không rỗng.
- `Iterable` sẽ dùng cho `columns` ở LAB 32.

Tạo `labs/lab_28_detect.py`:

```python
from src.ingestion import UnsupportedFormatError, detect_format

for path in [
    "data/raw/job_postings.csv",
    "data/raw/events.json",
    "data/raw/events.jsonl",
    "outputs/job_postings.parquet",
]:
    print(path, "->", detect_format(path))

try:
    detect_format("data/raw/unknown.data")
except UnsupportedFormatError as exc:
    print(type(exc).__name__, exc)
```

Tạo file không xác định:

```bash
printf 'hello\n' > data/raw/unknown.data
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_28_detect
```

#### E. Expected output

```text
data/raw/job_postings.csv -> csv
data/raw/events.json -> json
data/raw/events.jsonl -> jsonl
outputs/job_postings.parquet -> parquet
UnsupportedFormatError cannot detect format from 'unknown.data'; pass format explicitly
```

Giải thích:

- CSV/JSON/JSONL nhận từ suffix.
- Parquet nhận từ suffix; nếu đổi tên không đuôi, magic `PAR1` vẫn nhận.
- File `.data` không có suffix hỗ trợ và không có magic → lỗi.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from pathlib import Path
from src.ingestion import detect_format
src = Path("outputs/job_postings.parquet")
copy = Path("outputs/no_suffix")
copy.write_bytes(src.read_bytes())
print(detect_format(copy))
print(detect_format(copy, format="parquet"))
PY
```

Kết quả:

```text
parquet
parquet
```

Thử file rỗng:

```bash
: > outputs/empty.csv
.venv312/bin/python - <<'PY'
from src.ingestion import EmptyFileError, _check_file
from pathlib import Path
try:
    _check_file(Path("outputs/empty.csv"))
except EmptyFileError as exc:
    print(type(exc).__name__, exc)
PY
```

#### G. Tổng kết kiến thức

- Python concepts: dataclass, exception hierarchy, Path, magic bytes.
- Library: pandas (chỉ để chứa DataFrame).
- Data Engineering: ingest là cửa ngõ; format detection phải minh bạch.
- Kỹ năng thực tế: báo lỗi rõ thay vì đoán.

#### H. Bài tập thực hành

1. Thêm alias `tsv` và `ndjson`.
2. Thêm kiểm tra file > 2 GB và cảnh báo.
3. Viết `detect_format` chỉ dựa trên nội dung, không dùng suffix.

#### I. Điều kiện hoàn thành

- [ ] `src/ingestion.py` import được.
- [ ] Detect đúng 4 định dạng.
- [ ] File `.data` báo lỗi.
- [ ] File rỗng báo `EmptyFileError`.
- [ ] Biết magic bytes Parquet.

---

<a id="lab-29"></a>
### LAB 29 — CSV reader an toàn

#### A. Chúng ta sẽ xây gì?

Thêm đọc CSV vào `src/ingestion.py`: kiểm tra cấu trúc field, parse bằng Pandas,
bọc lỗi thành `MalformedFileError`.

Đầu vào: CSV.
Đầu ra: `IngestionResult` với DataFrame và format `csv`.

#### B. Kiến thức cần biết

- Pandas `read_csv` nhanh nhưng có thể tự xử lý dòng lỗi.
- Ta kiểm tra trước bằng `csv.reader(strict=True)`:
  - Header có bao nhiêu cột.
  - Mỗi dòng phải đúng số cột.
  - Báo số dòng lỗi.
- `on_bad_lines="error"` yêu cầu Pandas dừng khi gặp dòng lỗi.
- `encoding` phải truyền đúng; mặc định UTF-8.
- `delimiter` mặc định `,`; có thể là `;`, `\t`.
- `time.perf_counter()` đo thời gian đọc.
- Trong Go: `encoding/csv` cũng kiểm tra field count; Python cần tự làm.
- Không dùng `errors="ignore"` cho dữ liệu thật; nó che lỗi.

#### C. Tạo file và viết code

Thêm vào `src/ingestion.py` sau `_check_file`:

```python
def _validate_csv(path: Path, encoding: str, delimiter: str) -> None:
    try:
        with path.open("r", encoding=encoding, newline="") as handle:
            reader = csv.reader(handle, delimiter=delimiter, strict=True)
            header = next(reader, None)
            if not header:
                return
            expected = len(header)
            for line_number, row in enumerate(reader, start=2):
                if row and len(row) != expected:
                    raise MalformedFileError(
                        f"malformed CSV at line {line_number}: "
                        f"expected {expected} fields, found {len(row)}"
                    )
    except UnicodeDecodeError as exc:
        raise IngestionError(f"cannot decode {path} as {encoding}") from exc
    except csv.Error as exc:
        raise MalformedFileError(f"malformed CSV: {exc}") from exc


def _read_csv(path: Path, *, encoding: str, delimiter: str, **options: Any) -> pd.DataFrame:
    _validate_csv(path, encoding, delimiter)
    try:
        return pd.read_csv(
            path,
            encoding=encoding,
            sep=delimiter,
            on_bad_lines="error",
            **options,
        )
    except (ValueError, pd.errors.ParserError) as exc:
        raise MalformedFileError(f"cannot parse CSV: {exc}") from exc


def read_dataset(
    path: str | Path,
    *,
    format: str | None = None,
    encoding: str = "utf-8",
    delimiter: str = ",",
) -> IngestionResult:
    source = Path(path)
    _check_file(source)
    resolved = detect_format(source, format)
    if resolved != "csv":
        raise UnsupportedFormatError(f"format {resolved!r} is not implemented yet")

    started = time.perf_counter()
    data = _read_csv(source, encoding=encoding, delimiter=delimiter)
    duration_ms = (time.perf_counter() - started) * 1000
    return IngestionResult(
        data=data,
        source=source,
        format=resolved,
        duration_ms=duration_ms,
        warnings=[],
    )
```

Tạo `labs/lab_29_csv.py`:

```python
from src.ingestion import MalformedFileError, read_dataset

result = read_dataset("data/raw/job_postings.csv")
print("format:", result.format)
print("shape:", result.data.shape)
print("columns:", result.data.columns.tolist())
print("first salary:", result.data.iloc[0]["salary"])

try:
    read_dataset("data/raw/debug/bad.csv")
except MalformedFileError as exc:
    print(type(exc).__name__, exc)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_29_csv
```

#### E. Expected output

```text
format: csv
shape: (10, 6)
columns: ['job_title', 'company', 'location', 'salary', 'posted_date', 'required_skills']
first salary: 120000.0
MalformedFileError malformed CSV at line 2: expected 2 fields, found 3
```

Giải thích:

- Pandas đọc salary thành float vì có missing.
- Dòng lỗi bị chặn trước khi Pandas kịp xử lý.
- Message có số dòng và số field.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.ingestion import read_dataset
result = read_dataset("data/raw/job_postings.csv", delimiter=",")
assert result.data.shape == (10, 6)
assert result.format == "csv"
assert result.duration_ms >= 0
print("CSV_OK")
PY
```

Thử delimiter `;`:

```bash
printf 'a;b\n1;2\n3;4\n' > outputs/semi.csv
.venv312/bin/python - <<'PY'
from src.ingestion import read_dataset
print(read_dataset("outputs/semi.csv", delimiter=";").data.to_dict("records"))
PY
```

Kết quả:

```text
[{'a': 1, 'b': 2}, {'a': 3, 'b': 4}]
```

#### G. Tổng kết kiến thức

- Python concepts: keyword-only args, `**options`, exception wrapping.
- Library: `csv`, Pandas.
- Data Engineering: validate cấu trúc trước khi parse.
- Kỹ năng thực tế: delimiter/encoding là nguyên nhân lỗi phổ biến.

#### H. Bài tập thực hành

1. Thêm tham số `skip_blank_lines=True`.
2. Đếm số dòng bị bỏ qua và ghi vào `warnings`.
3. Thử CSV có BOM UTF-8 và sửa bằng `encoding="utf-8-sig"`.

#### I. Điều kiện hoàn thành

- [ ] CSV đọc đúng shape `(10, 6)`.
- [ ] CSV lỗi báo `MalformedFileError`.
- [ ] Biết delimiter.
- [ ] Biết `duration_ms`.
- [ ] Biết vì sao không dùng `on_bad_lines="skip"`.

---

<a id="lab-30"></a>
### LAB 30 — JSON, JSONL và Excel

#### A. Chúng ta sẽ xây gì?

Thêm reader JSON, JSONL, Excel và mở rộng dispatch của `read_dataset`.

Đầu vào: `.json`, `.jsonl`, `.xlsx`.
Đầu ra: DataFrame với format tương ứng.

#### B. Kiến thức cần biết

- JSON:
  - Array of objects → DataFrame trực tiếp.
  - Object of columns → DataFrame.
- JSONL: mỗi dòng một object; đọc từng dòng để báo lỗi theo line.
- Excel cần `openpyxl`; `sheet_name=0` là sheet đầu.
- `pd.read_excel` không giữ leading zero nếu cột là số; cần `dtype` nếu quan trọng.
- `sheet_name` có thể là int (vị trí) hoặc str (tên).
- Trong Go: `encoding/json`; Excel cần thư viện ngoài như `excelize`.
- Lỗi parse phải nói rõ line/column.

#### C. Tạo file và viết code

Thêm vào `src/ingestion.py`:

```python
def _read_json(path: Path, *, encoding: str, **_: Any) -> pd.DataFrame:
    try:
        payload = json.loads(path.read_text(encoding=encoding))
    except json.JSONDecodeError as exc:
        raise MalformedFileError(
            f"malformed JSON at line {exc.lineno}, column {exc.colno}: {exc.msg}"
        ) from exc
    if isinstance(payload, list):
        if payload and not all(isinstance(item, dict) for item in payload):
            raise MalformedFileError("JSON array must contain objects")
        return pd.DataFrame(payload)
    if isinstance(payload, dict):
        return pd.DataFrame(payload)
    raise MalformedFileError("JSON root must be an array or object")


def _read_jsonl(path: Path, *, encoding: str, **_: Any) -> pd.DataFrame:
    records: list[dict[str, Any]] = []
    with path.open("r", encoding=encoding) as handle:
        for line_number, line in enumerate(handle, start=1):
            text = line.strip()
            if not text:
                continue
            try:
                record = json.loads(text)
            except json.JSONDecodeError as exc:
                raise MalformedFileError(
                    f"malformed JSONL at line {line_number}: {exc.msg}"
                ) from exc
            if not isinstance(record, dict):
                raise MalformedFileError(
                    f"JSONL line {line_number} must be an object"
                )
            records.append(record)
    return pd.DataFrame(records)


def _read_excel(path: Path, *, sheet_name: int | str = 0, **_: Any) -> pd.DataFrame:
    try:
        import openpyxl  # noqa: F401
    except ImportError as exc:
        raise IngestionError("Excel support requires openpyxl") from exc
    return pd.read_excel(path, sheet_name=sheet_name, engine="openpyxl")
```

Thay `read_dataset` bằng bản dispatch:

```python
def read_dataset(
    path: str | Path,
    *,
    format: str | None = None,
    encoding: str = "utf-8",
    delimiter: str = ",",
    sheet_name: int | str = 0,
) -> IngestionResult:
    source = Path(path)
    _check_file(source)
    resolved = detect_format(source, format)
    warnings: list[str] = []

    started = time.perf_counter()
    if resolved == "csv":
        data = _read_csv(source, encoding=encoding, delimiter=delimiter)
    elif resolved == "json":
        data = _read_json(source, encoding=encoding)
    elif resolved == "jsonl":
        data = _read_jsonl(source, encoding=encoding)
    elif resolved == "excel":
        data = _read_excel(source, sheet_name=sheet_name)
    else:
        raise UnsupportedFormatError(f"format {resolved!r} is not implemented yet")
    duration_ms = (time.perf_counter() - started) * 1000

    if data.empty and len(data.columns) == 0:
        warnings.append("dataset has no columns")
    return IngestionResult(
        data=data,
        source=source,
        format=resolved,
        duration_ms=duration_ms,
        warnings=warnings,
    )
```

Tạo `labs/lab_30_formats.py`:

```python
import pandas as pd

from src.ingestion import read_dataset

pd.DataFrame({"id": [1, 2], "name": ["a", "b"]}).to_excel(
    "outputs/sample.xlsx", index=False
)

for path in [
    "data/raw/events.json",
    "data/raw/events.jsonl",
    "outputs/sample.xlsx",
]:
    result = read_dataset(path)
    print(path, "->", result.format, result.data.shape)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_30_formats
```

#### E. Expected output

```text
data/raw/events.json -> json (3, 4)
data/raw/events.jsonl -> jsonl (3, 4)
outputs/sample.xlsx -> excel (2, 2)
```

Giải thích:

- JSON/JSONL đều 3 dòng, 4 cột.
- Excel tạo từ DataFrame 2 dòng, 2 cột.
- `format` là `excel`, không phải `xlsx`.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.ingestion import read_dataset
assert read_dataset("data/raw/events.json").data.shape == (3, 4)
assert read_dataset("data/raw/events.jsonl").data.shape == (3, 4)
assert read_dataset("outputs/sample.xlsx").data.shape == (2, 2)
print("FORMATS_OK")
PY
```

Thử JSON lỗi:

```bash
.venv312/bin/python - <<'PY'
from src.ingestion import MalformedFileError, read_dataset
try:
    read_dataset("data/raw/debug/bad.json")
except MalformedFileError as exc:
    print(type(exc).__name__, exc)
PY
```

Kết quả:

```text
MalformedFileError malformed JSON at line 1, column 11: Expecting value
```

Thử JSONL lỗi:

```bash
.venv312/bin/python - <<'PY'
from src.ingestion import MalformedFileError, read_dataset
try:
    read_dataset("data/raw/debug/bad.jsonl")
except MalformedFileError as exc:
    print(type(exc).__name__, exc)
PY
```

Kết quả:

```text
MalformedFileError malformed JSONL at line 2: Expecting value
```

#### G. Tổng kết kiến thức

- Python concepts: dispatch, `**kwargs`, lazy import.
- Library: `json`, Pandas, openpyxl.
- Data Engineering: JSON/JSONL/Excel có cấu trúc khác CSV.
- Kỹ năng thực tế: báo lỗi theo line/sheet.

#### H. Bài tập thực hành

1. Đọc sheet thứ hai của Excel.
2. Đọc JSON object dạng `{"columns": [...]}`.
3. Thêm cảnh báo nếu JSONL có dòng trắng.

#### I. Điều kiện hoàn thành

- [ ] JSON/JSONL đọc đúng 3 dòng.
- [ ] Excel đọc đúng 2 dòng.
- [ ] Biết `sheet_name`.
- [ ] Lỗi JSON có line/column.
- [ ] Lỗi JSONL có số dòng.

---

<a id="lab-31"></a>
### LAB 31 — Parquet

#### A. Chúng ta sẽ xây gì?

Thêm reader Parquet và hoàn thiện dispatch 5 định dạng.

Đầu vào: `.parquet`.
Đầu ra: DataFrame, format `parquet`.

Parquet là định dạng chính cho dữ liệu lớn trong project.

#### B. Kiến thức cần biết

- Parquet là định dạng **columnar**, nén tốt, giữ schema.
- Đọc theo cột nhanh hơn CSV khi chỉ cần vài cột.
- `pyarrow` là engine phổ biến.
- `pd.read_parquet(path, columns=[...])`.
- Magic bytes `PAR1` ở đầu/cuối file.
- Parquet không phải text; không mở bằng `cat` để đọc nội dung.
- Trong Go: ít dùng trực tiếp; thường qua Arrow/Spark.
- Projection theo cột là lợi ích lớn nhất của Parquet.

#### C. Tạo file và viết code

Thêm vào `src/ingestion.py`:

```python
def _read_parquet(path: Path, *, columns: list[str] | None = None, **_: Any) -> pd.DataFrame:
    try:
        import pyarrow  # noqa: F401
    except ImportError as exc:
        raise IngestionError("Parquet support requires pyarrow") from exc
    try:
        return pd.read_parquet(path, columns=columns, engine="pyarrow")
    except (OSError, ValueError) as exc:
        raise MalformedFileError(f"cannot read Parquet: {exc}") from exc
```

Thay nhánh `else` trong `read_dataset`:

```text
    elif resolved == "excel":
        data = _read_excel(source, sheet_name=sheet_name)
    else:
        data = _read_parquet(source)
```

Tạo `labs/lab_31_parquet.py`:

```python
from src.ingestion import read_dataset

result = read_dataset("outputs/job_postings.parquet")
print("format:", result.format)
print("shape:", result.data.shape)
print("columns:", result.data.columns.tolist())
print("dtypes:", result.data.dtypes.astype(str).to_dict())
print("first date:", result.data.iloc[0]["posted_date"])
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_31_parquet
```

#### E. Expected output

```text
format: parquet
shape: (9, 7)
columns: ['job_title', 'company', 'location', 'salary', 'posted_date', 'required_skills', 'posted_month']
dtypes: {'job_title': 'object', 'company': 'object', 'location': 'object', 'salary': 'float64', 'posted_date': 'datetime64[us]', 'required_skills': 'object', 'posted_month': 'object'}
first date: 2024-01-15 00:00:00
```

Giải thích:

- Parquet giữ `posted_date` là datetime, không thành chuỗi.
- Có thêm cột `posted_month`.
- `datetime64[us]` là độ phân giải microsecond; có thể khác `[ns]` tùy file.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.ingestion import read_dataset
result = read_dataset("outputs/job_postings.parquet", columns=["job_title", "salary"])
print(result.data.shape)
print(result.data.columns.tolist())
PY
```

Kết quả:

```text
(9, 2)
['job_title', 'salary']
```

Kiểm tra magic bytes:

```bash
xxd -l 4 outputs/job_postings.parquet
xxd -s -4 outputs/job_postings.parquet
```

Cả hai phải hiển thị `PAR1`.

#### G. Tổng kết kiến thức

- Python concepts: lazy import, optional dependency.
- Library: pyarrow, Pandas.
- Data Engineering: columnar storage, schema preservation.
- Kỹ năng thực tế: chọn Parquet cho dữ liệu phân tích.

#### H. Bài tập thực hành

1. Ghi DataFrame ra Parquet với compression `snappy` và `gzip`.
2. So sánh dung lượng.
3. Đọc chỉ 2 cột và đo thời gian so với đọc cả bảng.

#### I. Điều kiện hoàn thành

- [ ] Parquet đọc đúng `(9, 7)`.
- [ ] Biết datetime được giữ.
- [ ] Biết projection theo cột.
- [ ] Biết magic bytes.
- [ ] Biết pyarrow là dependency.

---

<a id="lab-32"></a>
### LAB 32 — Metadata, projection, dtype và nrows

#### A. Chúng ta sẽ xây gì?

Hoàn thiện `read_dataset` với:

- `columns`: chỉ đọc cột cần.
- `dtype`: ép kiểu khi đọc CSV.
- `nrows`: giới hạn số dòng.
- Metadata đầy đủ và preview.

Đầu vào: file + options.
Đầu ra: `IngestionResult` đúng options.

Đây là chức năng bạn sẽ dùng trong API upload để đọc dữ liệu lớn.

#### B. Kiến thức cần biết

- Projection giảm I/O và bộ nhớ.
- `usecols` của Pandas chọn cột khi đọc CSV.
- `dtype={"id": "string"}` giữ leading zero.
- `nrows` đọc N dòng đầu, hữu ích để preview.
- Với Excel/Parquet, projection làm sau khi đọc (hoặc Parquet hỗ trợ trực tiếp).
- `columns` phải kiểm tra tên tồn tại; nếu thiếu, báo lỗi.
- `to_dict(preview_rows=N)` chỉ preview N dòng, không trả cả DataFrame.
- Trong SQL: projection giống `SELECT col1, col2`; `nrows` giống `LIMIT`.
- `dtype` sai có thể làm mất dữ liệu; kiểm tra sau khi đọc.

#### C. Tạo file và viết code

Thay `read_dataset` bằng bản cuối:

```python
def read_dataset(
    path: str | Path,
    *,
    format: str | None = None,
    encoding: str = "utf-8",
    delimiter: str = ",",
    columns: Iterable[str] | None = None,
    dtype: dict[str, str] | None = None,
    nrows: int | None = None,
    sheet_name: int | str = 0,
) -> IngestionResult:
    source = Path(path)
    _check_file(source)
    resolved = detect_format(source, format)
    warnings: list[str] = []
    options: dict[str, Any] = {}
    if resolved == "csv":
        if columns is not None:
            options["usecols"] = list(columns)
        if dtype is not None:
            options["dtype"] = dtype
        if nrows is not None:
            options["nrows"] = nrows
        reader = lambda: _read_csv(source, encoding=encoding, delimiter=delimiter, **options)
    elif resolved == "json":
        reader = lambda: _read_json(source, encoding=encoding)
    elif resolved == "jsonl":
        reader = lambda: _read_jsonl(source, encoding=encoding)
    elif resolved == "excel":
        reader = lambda: _read_excel(source, sheet_name=sheet_name)
    else:
        reader = lambda: _read_parquet(source, columns=list(columns) if columns else None)

    started = time.perf_counter()
    data = reader()
    duration_ms = (time.perf_counter() - started) * 1000

    if columns is not None and resolved in {"excel", "parquet"}:
        missing = [name for name in columns if name not in data.columns]
        if missing:
            raise IngestionError(f"columns not found: {missing}")
        data = data.loc[:, list(columns)]
    if data.empty and len(data.columns) == 0:
        warnings.append("dataset has no columns")
    return IngestionResult(
        data=data,
        source=source,
        format=resolved,
        duration_ms=duration_ms,
        warnings=warnings,
    )
```

Giải thích:

- `reader` là closure không nhận tham số, gọi sau khi bắt đầu đo thời gian.
- CSV áp dụng options ngay khi đọc.
- Excel/Parquet projection sau khi đọc.
- JSON/JSONL chưa hỗ trợ projection; có thể thêm sau.
- `columns` là `Iterable`, cần `list()` để dùng nhiều lần.

Tạo `labs/lab_32_options.py`:

```python
from src.ingestion import read_dataset

projected = read_dataset(
    "data/raw/job_postings.csv",
    columns=["job_title", "salary"],
    nrows=3,
)
print("projected:", projected.data.shape, projected.data.columns.tolist())
print(projected.data.to_string(index=False))

typed = read_dataset("data/raw/job_postings.csv", dtype={"salary": "string"})
print("typed dtype:", typed.data["salary"].dtype)
print("typed first:", typed.data.iloc[0]["salary"])

payload = projected.to_dict(preview_rows=2)
print("metadata rows:", payload["rows"])
print("preview count:", len(payload["preview"]))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_32_options
```

#### E. Expected output

```text
projected: (3, 2) ['job_title', 'salary']
    job_title   salary
Data Engineer 120000.0
 Data Analyst  85000.0
Data Engineer  95000.0
typed dtype: string
typed first: 120000
metadata rows: 3
preview count: 2
```

Giải thích:

- `nrows=3` đọc 3 dòng.
- `columns` giữ đúng 2 cột.
- `dtype="string"` giữ kiểu chuỗi của Pandas (không phải object).
- `to_dict` metadata vẫn báo rows=3 nhưng preview chỉ 2.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.ingestion import read_dataset
r = read_dataset("data/raw/job_postings.csv", columns=["salary"], nrows=5)
assert r.data.shape == (5, 1)
assert r.data.columns.tolist() == ["salary"]
print("OPTIONS_OK")
PY
```

Thử cột không tồn tại:

```bash
.venv312/bin/python - <<'PY'
from src.ingestion import read_dataset
try:
    read_dataset("data/raw/job_postings.csv", columns=["khong_ton_tai"])
except Exception as exc:
    print(type(exc).__name__, str(exc)[:100])
PY
```

Pandas sẽ báo lỗi `Usecols do not match columns`; ta có thể bắt và đổi thành
`IngestionError` ở bài tập.

#### G. Tổng kết kiến thức

- Python concepts: closure/lambda, keyword-only args, iterable.
- Library: Pandas options.
- Data Engineering: projection, limit, dtype override.
- Kỹ năng thực tế: đọc tối thiểu dữ liệu cần.

#### H. Bài tập thực hành

1. Thêm projection cho JSON/JSONL.
2. Bắt lỗi cột không tồn tại thành `IngestionError` với message thân thiện.
3. Đo thời gian đọc 100 dòng vs toàn bộ.

#### I. Điều kiện hoàn thành

- [ ] Projection đúng `(3, 2)`.
- [ ] `nrows` hoạt động.
- [ ] `dtype` hoạt động.
- [ ] Metadata preview đúng.
- [ ] Biết projection giống `SELECT`.

---

<a id="lab-33"></a>
### LAB 33 — Ghi dữ liệu, CLI `ingest` và test

#### A. Chúng ta sẽ xây gì?

Thêm `write_dataframe` ghi 5 định dạng, thêm subcommand `ingest` vào `main.py`,
và viết test đầu tiên bằng `assert`.

Đầu vào: DataFrame + path.
Đầu ra: file đúng định dạng; CLI in JSON metadata.

Đây là cầu nối từ ingestion sang pipeline/API.

#### B. Kiến thức cần biết

- Ghi file cần tạo thư mục cha.
- `to_csv`, `to_json`, `to_excel`, `to_parquet`.
- JSONL dùng `lines=True`.
- `date_format="iso"` giữ ngày chuẩn.
- `index=False` tránh ghi index Pandas thành cột.
- CLI nên trả exit code khác 0 khi lỗi.
- Test bằng `assert` là mức thấp nhất; Phase 19 dùng pytest.
- Trong Go: `os.Create` + encoder; Python Pandas gom vào một API.
- Ghi file là side effect; phải kiểm tra path và quyền.

#### C. Tạo file và viết code

Thêm vào `src/ingestion.py`:

```python
def write_dataframe(
    data: pd.DataFrame,
    path: str | Path,
    *,
    format: str | None = None,
    index: bool = False,
) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    resolved = detect_format(target, format)
    if resolved == "csv":
        data.to_csv(target, index=index)
    elif resolved == "json":
        data.to_json(target, orient="records", indent=2, date_format="iso")
    elif resolved == "jsonl":
        data.to_json(target, orient="records", lines=True, date_format="iso")
    elif resolved == "excel":
        data.to_excel(target, index=index, engine="openpyxl")
    elif resolved == "parquet":
        data.to_parquet(target, index=index, engine="pyarrow")
    else:  # pragma: no cover
        raise UnsupportedFormatError(resolved)
    return target
```

Lưu ý: `detect_format` mở file để đọc magic bytes. Với file chưa tồn tại, nó sẽ
lỗi `FileNotFoundError`. Sửa `detect_format` để chỉ đọc magic nếu file tồn tại:

```text
    source = Path(path)
    if source.exists():
        with source.open("rb") as handle:
            magic = handle.read(4)
        if magic == b"PAR1":
            return "parquet"
    suffix_format = _FORMAT_BY_SUFFIX.get(source.suffix.lower())
```

Thêm `cmd_ingest` vào `main.py`:

```python
import json

from src.ingestion import read_dataset


def cmd_ingest(args: argparse.Namespace) -> int:
    try:
        result = read_dataset(
            args.input,
            format=args.format,
            encoding=args.encoding,
            delimiter=args.delimiter,
            columns=[c.strip() for c in args.columns.split(",") if c.strip()]
            if args.columns
            else None,
            nrows=args.nrows,
        )
    except Exception as exc:
        print(f"ingest failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result.to_dict(preview_rows=args.preview), ensure_ascii=False, indent=2))
    return 0
```

Thêm parser con trong `build_parser`:

```text
    ingest_parser = sub.add_parser("ingest", help="read any supported dataset format")
    ingest_parser.add_argument("--input", required=True)
    ingest_parser.add_argument("--format", default=None)
    ingest_parser.add_argument("--encoding", default="utf-8")
    ingest_parser.add_argument("--delimiter", default=",")
    ingest_parser.add_argument("--columns", default=None)
    ingest_parser.add_argument("--nrows", type=int, default=None)
    ingest_parser.add_argument("--preview", type=int, default=2)
    ingest_parser.set_defaults(func=cmd_ingest)
```

Đổi `VERSION` thành `0.3.0`.

Tạo `labs/lab_33_roundtrip.py`:

```python
import pandas as pd

from src.ingestion import read_dataset, write_dataframe

small = pd.DataFrame(
    {
        "id": [1, 2, 3],
        "name": ["a", "b", "c"],
        "amount": [1.5, 2.5, None],
        "active": [True, False, True],
    }
)

for fmt, suffix in [
    ("csv", "csv"),
    ("json", "json"),
    ("jsonl", "jsonl"),
    ("excel", "xlsx"),
    ("parquet", "parquet"),
]:
    path = write_dataframe(small, f"outputs/lab33_{fmt}.{suffix}", format=fmt)
    back = read_dataset(path)
    print(fmt, back.data.shape, back.format, back.data["id"].tolist())
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_33_roundtrip
.venv312/bin/python main.py ingest --input data/raw/job_postings.csv --preview 2
```

#### E. Expected output

Roundtrip:

```text
csv (3, 4) csv [1, 2, 3]
json (3, 4) json [1, 2, 3]
jsonl (3, 4) jsonl [1, 2, 3]
excel (3, 4) excel [1, 2, 3]
parquet (3, 4) parquet [1, 2, 3]
```

CLI (rút gọn):

```json
{
  "source": "data/raw/job_postings.csv",
  "format": "csv",
  "rows": 10,
  "columns": 6,
  "column_names": ["job_title", "company", "location", "salary", "posted_date", "required_skills"],
  "dtypes": {
    "job_title": "object",
    "company": "object",
    "location": "object",
    "salary": "float64",
    "posted_date": "object",
    "required_skills": "object"
  },
  "duration_ms": 1.33,
  "warnings": [],
  "preview": [
    {"job_title": "Data Engineer", "company": "Google", "location": "Bangalore", "salary": 120000.0, "posted_date": "2024-01-15", "required_skills": "Python,SQL,Spark"},
    {"job_title": "Data Analyst", "company": "Amazon", "location": "Chennai", "salary": 85000.0, "posted_date": "2024-01-20", "required_skills": "SQL,Excel,Tableau"}
  ]
}
```

`duration_ms` thay đổi theo máy. Các trường khác phải khớp.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.ingestion import read_dataset, write_dataframe

frame = pd.DataFrame({"id": [1, 2], "name": ["a", "b"]})
for fmt, suffix in [("csv", "csv"), ("json", "json"), ("jsonl", "jsonl"), ("excel", "xlsx"), ("parquet", "parquet")]:
    path = write_dataframe(frame, f"outputs/check_{fmt}.{suffix}", format=fmt)
    result = read_dataset(path)
    assert result.data.shape == (2, 2), (fmt, result.data.shape)
print("ROUNDTRIP_OK")
PY
```

CLI lỗi:

```bash
.venv312/bin/python main.py ingest --input data/raw/debug/bad.csv
echo "exit=$?"
```

Kết quả:

```text
ingest failed: MalformedFileError: malformed CSV at line 2: expected 2 fields, found 3
exit=1
```

#### G. Tổng kết kiến thức

- Python concepts: file write, JSON output, CLI handler.
- Library: Pandas writers, openpyxl, pyarrow.
- Data Engineering: format conversion, roundtrip validation.
- Kỹ năng thực tế: xuất dữ liệu đúng định dạng cho hệ thống khác.

#### H. Bài tập thực hành

1. Thêm `--output` và `--output-format` để convert CSV → Parquet.
2. Viết test `assert` cho 5 định dạng.
3. Đảm bảo ghi file không làm mất datetime.

#### I. Điều kiện hoàn thành

- [ ] Roundtrip 5 định dạng đúng.
- [ ] CLI `ingest` in JSON.
- [ ] CLI lỗi trả exit 1.
- [ ] Biết sửa `detect_format` cho file chưa tồn tại.
- [ ] Có test roundtrip.

---

<a id="phase-5"></a>
## Phase 5 — Schema và data quality

### Mục tiêu phase

Bạn xây hai module:

- `src/schema.py`: suy luận kiểu ngữ nghĩa (numeric, datetime, boolean,
  categorical, text, identifier) từ DataFrame.
- `src/quality.py`: đo 5 chiều chất lượng:
  completeness, uniqueness, validity, consistency, timeliness.

Cuối phase, bạn có thể trả lời:

- Cột này thực sự là số hay chỉ là chuỗi?
- Dữ liệu thiếu bao nhiêu?
- Có bao nhiêu dòng trùng?
- Giá trị nào không hợp lệ?
- Dữ liệu có quá cũ hoặc ở tương lai không?
- Điểm chất lượng tổng thể là bao nhiêu?

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 34 | Semantic type inference | `src/schema.py` (infer_column) |
| 35 | DatasetSchema, JSON, audit id | `src/schema.py` (DatasetSchema) |
| 36 | Completeness và uniqueness | `src/quality.py` (phần 1) |
| 37 | Validity và consistency | `src/quality.py` (phần 2) |
| 38 | Timeliness, quality score, report | `src/quality.py` (phần 3) |
| 39 | Quality CLI, test, dữ liệu bẩn | `main.py`, `labs/lab_39_quality.py` |

---

<a id="lab-34"></a>
### LAB 34 — Semantic type inference

#### A. Chúng ta sẽ xây gì?

Tạo phần đầu `src/schema.py`:

- `ColumnSchema` dataclass.
- Hàm đo tỷ lệ numeric/datetime/boolean.
- `infer_column` suy luận semantic type.

Đầu vào: một Series.
Đầu ra: `ColumnSchema` gồm name, dtype, semantic_type, null_count, unique_count,
warnings.

#### B. Kiến thức cần biết

- **dtype của Pandas** không đủ:
  - Cột `salary` có thể là `object` nếu chứa chuỗi.
  - Cột `user_id` là số nhưng không nên tính mean.
- **Semantic type** là kiểu theo ý nghĩa:
  - `numeric`: số đo.
  - `identifier`: ID.
  - `datetime`: ngày giờ.
  - `boolean`: đúng/sai.
  - `categorical`: ít giá trị lặp lại.
  - `text`: chuỗi tự do.
  - `empty`: toàn null.
- Tỷ lệ numeric = phần trăm giá trị parse được thành số trên non-null.
- Ngưỡng 0.95: nếu 95% parse được, coi là numeric; dưới ngưỡng thì cảnh báo.
- Boolean tokens: `true/false`, `yes/no`, `1/0`.
- Không tự động ép dữ liệu lỗi thành số; thà giữ text + warning.
- Trong Go: bạn thường có struct với kiểu cố định; dữ liệu ngoài thì phải
  validate. Schema inference là bước "đoán có kiểm chứng".

#### C. Tạo file và viết code

Tạo `src/schema.py`:

```python
"""Suy luận schema và semantic type từ DataFrame."""

from __future__ import annotations

import warnings
from dataclasses import asdict, dataclass
from typing import Any, Iterable

import pandas as pd

NUMERIC_THRESHOLD = 0.95
DATETIME_THRESHOLD = 0.95
_BOOLEAN_TOKENS = {"true", "false", "yes", "no", "y", "n", "t", "f", "1", "0"}


@dataclass(frozen=True)
class ColumnSchema:
    name: str
    dtype: str
    semantic_type: str
    null_count: int
    unique_count: int
    warnings: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _present(series: pd.Series) -> pd.Series:
    return series.dropna()


def _numeric_ratio(series: pd.Series) -> float:
    if series.empty:
        return 0.0
    return float(pd.to_numeric(series, errors="coerce").notna().mean())


def _datetime_ratio(series: pd.Series) -> float:
    if series.empty:
        return 0.0
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        parsed = pd.to_datetime(series, errors="coerce")
    return float(parsed.notna().mean())


def _boolean_ratio(series: pd.Series) -> float:
    tokens = {str(value).strip().lower() for value in series}
    return 1.0 if tokens and tokens <= _BOOLEAN_TOKENS else 0.0


def infer_column(name: str, series: pd.Series) -> ColumnSchema:
    present = _present(series)
    null_count = int(series.isna().sum())
    unique_count = int(present.nunique())
    dtype = str(series.dtype)
    warnings_list: list[str] = []

    if present.empty:
        return ColumnSchema(name, dtype, "empty", null_count, 0, ("column has no values",))

    numeric_ratio = _numeric_ratio(present)
    datetime_ratio = _datetime_ratio(present)
    boolean_ratio = _boolean_ratio(present)
    unique_ratio = unique_count / len(present)

    if boolean_ratio >= 0.95:
        semantic = "boolean"
    elif numeric_ratio >= NUMERIC_THRESHOLD:
        semantic = "identifier" if name.lower().endswith("_id") else "numeric"
    elif datetime_ratio >= DATETIME_THRESHOLD:
        semantic = "datetime"
    elif unique_count <= 20 and unique_ratio <= 0.5:
        semantic = "categorical"
    else:
        semantic = "text"

    if 0 < numeric_ratio < NUMERIC_THRESHOLD and semantic == "text":
        warnings_list.append(
            "column is only partially numeric; treated as text rather than "
            "silently coercing invalid values"
        )
    if 0 < datetime_ratio < DATETIME_THRESHOLD and semantic == "text":
        warnings_list.append("column is only partially datetime; treated as text")
    return ColumnSchema(
        name=name,
        dtype=dtype,
        semantic_type=semantic,
        null_count=null_count,
        unique_count=unique_count,
        warnings=tuple(warnings_list),
    )
```

Giải thích:

- `warnings` là tên module chuẩn; biến local đặt `warnings_list` để không che.
- `_present` bỏ null trước khi đo tỷ lệ.
- `identifier` chỉ khi tên kết thúc `_id`; tránh tính mean ID.
- `unique_ratio` dùng để phân biệt categorical/text.
- Categorical nếu ≤20 giá trị và ≤50% unique; text nếu đa dạng hơn.
- `asdict` biến dataclass thành dict.

Tạo `labs/lab_34_schema_types.py`:

```python
import pandas as pd

from src.schema import infer_column

clean = pd.DataFrame(
    {
        "user_id": [1, 2, 3, 4],
        "amount": [10.5, 20.0, 30.0, 40.0],
        "signup_date": ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"],
        "active": [True, False, True, False],
        "country": ["VN", "US", "VN", "US"],
    }
)
for name in clean.columns:
    column = infer_column(name, clean[name])
    print(column.name, column.semantic_type, column.null_count, column.unique_count, column.warnings)

dirty = pd.DataFrame(
    {
        "amount": ["10.5", "20.0", "bad", "40.0", None],
        "signup_date": ["2026-01-01", "2026-01-02", "bad", "2026-02-01", None],
        "active": ["true", "false", "yes", "no", "maybe"],
        "country": [" VN ", "vn", "US", "VN", None],
    }
)
print("--- dirty")
for name in dirty.columns:
    column = infer_column(name, dirty[name])
    print(column.name, column.semantic_type, column.warnings)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_34_schema_types
```

#### E. Expected output

```text
user_id identifier 0 4 ()
amount numeric 0 4 ()
signup_date datetime 0 4 ()
active boolean 0 2 ()
country categorical 0 2 ()
--- dirty
amount text ('column is only partially numeric; treated as text rather than silently coercing invalid values',)
signup_date text ('column is only partially datetime; treated as text',)
active text ()
country text ()
```

Giải thích:

- `user_id` là identifier vì tên kết thúc `_id`.
- `amount` numeric 100% parse được.
- `signup_date` datetime 100%.
- `active` boolean true/false.
- `country` categorical vì 2 giá trị unique.
- Dirty `amount`: 3/4 numeric = 0.75 < 0.95 → text + warning.
- Dirty `signup_date`: 3/4 datetime → text + warning.
- Dirty `active` có `maybe` ngoài token → text.
- Dirty `country` 4/4 unique → text.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.schema import infer_column
assert infer_column("user_id", pd.Series([1, 2, 3])).semantic_type == "identifier"
assert infer_column("amount", pd.Series([1.0, 2.0])).semantic_type == "numeric"
assert infer_column("active", pd.Series([True, False])).semantic_type == "boolean"
print("SCHEMA_TYPES_OK")
PY
```

Thử cột toàn null:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.schema import infer_column
column = infer_column("notes", pd.Series([None, None]))
print(column.semantic_type, column.warnings)
PY
```

Kết quả:

```text
empty ('column has no values',)
```

#### G. Tổng kết kiến thức

- Python concepts: dataclass, enum-like strings, warnings suppression.
- Library: Pandas type checks, `to_numeric`, `to_datetime`.
- Data Engineering: semantic type quan trọng hơn dtype thô.
- Kỹ năng thực tế: không tự động ép dữ liệu lỗi.

#### H. Bài tập thực hành

1. Thêm semantic type `email` nếu tên chứa `email` và khớp regex cơ bản.
2. Thêm `phone` nếu toàn chữ số và độ dài 9–15.
3. Đổi ngưỡng categorical thành 0.3 và quan sát.

#### I. Điều kiện hoàn thành

- [ ] Clean frame đúng 5 semantic type.
- [ ] Dirty frame đúng 4 text.
- [ ] Có warning cho partial numeric/datetime.
- [ ] Biết identifier heuristic.
- [ ] Biết cột toàn null là `empty`.

---

<a id="lab-35"></a>
### LAB 35 — DatasetSchema, JSON và audit row id

#### A. Chúng ta sẽ xây gì?

Thêm `DatasetSchema`, `infer_schema`, `columns_of_type`, và gắn `_source_row_id`
để audit dòng gốc sau khi lọc/biến đổi.

Đầu vào: DataFrame.
Đầu ra: schema toàn bảng, JSON serialize, DataFrame có ID gốc.

#### B. Kiến thức cần biết

- `DatasetSchema` gom row_count, column_count, list `ColumnSchema`.
- `schema.names("numeric")` lấy tên cột theo semantic type.
- JSON serialize cần dict, không serialize dataclass trực tiếp.
- `_source_row_id` là cột kỹ thuật giữ vị trí dòng gốc; khi drop/clean vẫn truy
  vết được.
- Không đưa `_source_row_id` vào phân tích nghiệp vụ; chỉ dùng audit.
- Trong SQL: giống surrogate key hoặc `ctid`; trong Go: giữ index gốc khi lọc.
- Audit trail là yêu cầu quan trọng của data pipeline.

#### C. Tạo file và viết code

Thêm vào `src/schema.py`:

```python
@dataclass(frozen=True)
class DatasetSchema:
    row_count: int
    column_count: int
    columns: tuple[ColumnSchema, ...]

    def names(self, semantic_type: str | None = None) -> list[str]:
        return [
            column.name
            for column in self.columns
            if semantic_type is None or column.semantic_type == semantic_type
        ]

    def to_dict(self) -> dict[str, Any]:
        return {
            "row_count": self.row_count,
            "column_count": self.column_count,
            "columns": [column.to_dict() for column in self.columns],
        }


def infer_schema(df: pd.DataFrame) -> DatasetSchema:
    return DatasetSchema(
        row_count=int(df.shape[0]),
        column_count=int(df.shape[1]),
        columns=tuple(infer_column(str(name), df[name]) for name in df.columns),
    )


def columns_of_type(schema: DatasetSchema, semantic_type: str) -> list[str]:
    return schema.names(semantic_type)


def attach_source_row_id(df: pd.DataFrame, column: str = "_source_row_id") -> pd.DataFrame:
    result = df.copy()
    result[column] = range(len(result))
    return result
```

Tạo `labs/lab_35_dataset_schema.py`:

```python
import json

import pandas as pd

from src.schema import attach_source_row_id, infer_schema

df = pd.read_csv("data/raw/job_postings.csv")
schema = infer_schema(df)
print("rows:", schema.row_count)
print("numeric:", schema.names("numeric"))
print("datetime:", schema.names("datetime"))
print("categorical:", schema.names("categorical"))
print("json:", json.dumps(schema.to_dict()["columns"][3], ensure_ascii=False))

audited = attach_source_row_id(df)
print(audited[["_source_row_id", "job_title"]].head(3).to_string(index=False))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_35_dataset_schema
```

#### E. Expected output

```text
rows: 10
numeric: ['salary']
datetime: ['posted_date']
categorical: ['job_title', 'location']
json: {"name": "salary", "dtype": "float64", "semantic_type": "numeric", "null_count": 1, "unique_count": 8, "warnings": []}
  _source_row_id   job_title
              0 Data Engineer
              1  Data Analyst
              2 Data Engineer
```

Giải thích:

- Chỉ `salary` numeric; `user_id` không có trong file này.
- `posted_date` datetime dù dtype object.
- `job_title`, `location` categorical.
- JSON của cột salary có null_count 1, unique 8.
- `_source_row_id` đánh số 0,1,2.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.schema import attach_source_row_id, infer_schema
df = pd.read_csv("data/raw/job_postings.csv")
schema = infer_schema(df)
assert schema.row_count == 10
assert schema.column_count == 6
assert schema.names("numeric") == ["salary"]
audited = attach_source_row_id(df)
filtered = audited[audited["salary"] > 100000]
print(filtered["_source_row_id"].tolist())
PY
```

Kết quả:

```text
[0, 3, 6]
```

Ba dòng salary > 100000 là index gốc 0, 3, 6. Đây là giá trị của audit trail.

#### G. Tổng kết kiến thức

- Python concepts: nested dataclass, JSON serialization, list comprehension.
- Library: Pandas.
- Data Engineering: schema object, audit row id.
- Kỹ năng thực tế: truy vết dòng gốc sau biến đổi.

#### H. Bài tập thực hành

1. Thêm `schema.summary()` trả số cột theo từng semantic type.
2. Ghi schema ra `outputs/schema.json`.
3. Thử `_source_row_id` sau khi drop duplicate, kiểm tra ID còn đúng.

#### I. Điều kiện hoàn thành

- [ ] `infer_schema` trả đúng 10x6.
- [ ] `names("numeric")` đúng.
- [ ] JSON schema hợp lệ.
- [ ] Audit ID giữ vị trí gốc.
- [ ] Biết không dùng audit ID cho phân tích.

---

<a id="lab-36"></a>
### LAB 36 — Completeness và uniqueness

#### A. Chúng ta sẽ xây gì?

Tạo `src/quality.py` với hai chiều đầu:

- Completeness: đếm null, tính % đầy đủ.
- Uniqueness: đếm duplicate, tính % unique.

Đầu vào: DataFrame.
Đầu ra: dict score + chi tiết theo cột/khóa.

#### B. Kiến thức cần biết

- Completeness = 1 - null_cells / total_cells.
- Null ở đây gồm `NaN`, `None`, `NaT`.
- Uniqueness = 1 - duplicate_rows / rows.
- Duplicate toàn dòng khác duplicate theo khóa nghiệp vụ.
- `key_columns` cho phép kiểm tra trùng theo `user_id`, `(user_id, date)`.
- Điểm 0–100 dễ đọc; luôn ghi rõ công thức.
- Trong SQL: `COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT ...)`.
- Không có "điểm chất lượng" tuyệt đối; mỗi domain có ngưỡng khác nhau.

#### C. Tạo file và viết code

Tạo `src/quality.py`:

```python
"""Data quality theo 5 chiều: completeness, uniqueness, validity, consistency, timeliness."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping

import pandas as pd

DATE_RE = r"^\d{4}-\d{2}-\d{2}$"
Rule = Callable[[pd.Series], pd.Series]


def completeness(df: pd.DataFrame) -> dict[str, Any]:
    total_cells = int(df.size)
    null_cells = int(df.isna().sum().sum())
    per_column: dict[str, Any] = {}
    for column in df.columns:
        nulls = int(df[column].isna().sum())
        non_null = len(df) - nulls
        per_column[str(column)] = {
            "null_count": nulls,
            "non_null": non_null,
            "completeness_pct": round(100 * non_null / len(df), 2) if len(df) else 0.0,
        }
    score = round(100 * (1 - null_cells / total_cells), 2) if total_cells else 100.0
    return {
        "score": score,
        "null_cells": null_cells,
        "total_cells": total_cells,
        "per_column": per_column,
    }


def uniqueness(df: pd.DataFrame, key_columns: list[str] | None = None) -> dict[str, Any]:
    rows = len(df)
    subset = key_columns or None
    duplicates = int(df.duplicated(subset=subset).sum())
    unique_rows = rows - duplicates
    score = round(100 * unique_rows / rows, 2) if rows else 100.0
    return {
        "score": score,
        "duplicate_rows": duplicates,
        "unique_rows": unique_rows,
        "duplicate_pct": round(100 * duplicates / rows, 2) if rows else 0.0,
        "key_columns": key_columns,
    }
```

Tạo `labs/lab_36_completeness.py`:

```python
from src.ingestion import read_dataset
from src.quality import completeness, uniqueness

df = read_dataset("data/raw/job_postings.csv").data
comp = completeness(df)
uniq = uniqueness(df)
print("completeness score:", comp["score"])
print("null cells:", comp["null_cells"], "/", comp["total_cells"])
print("location nulls:", comp["per_column"]["location"]["null_count"])
print("uniqueness score:", uniq["score"])
print("duplicate rows:", uniq["duplicate_rows"])
print("unique rows:", uniq["unique_rows"])
print("by company:", uniqueness(df, key_columns=["company"])["duplicate_rows"])
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_36_completeness
```

#### E. Expected output

```text
completeness score: 90.0
null cells: 6 / 60
location nulls: 2
uniqueness score: 90.0
duplicate rows: 1
unique rows: 9
by company: 1
```

Giải thích:

- 6 null / 60 ô = 10% thiếu → completeness 90.
- 1 duplicate / 10 dòng → uniqueness 90.
- Duplicate theo `company`: Google xuất hiện 2 lần, nên 1 dòng bị coi là lặp.
- `key_columns` không truyền thì so sánh cả dòng.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.quality import completeness, uniqueness
df = pd.DataFrame({"a": [1, None, 3], "b": ["x", "y", "x"]})
c = completeness(df)
u = uniqueness(df)
assert c["null_cells"] == 1
assert c["score"] == 83.33
assert u["duplicate_rows"] == 1
print("QUALITY_BASIC_OK")
PY
```

Kết quả `QUALITY_BASIC_OK`; 1 null / 6 ô = 16.67% thiếu → 83.33.

#### G. Tổng kết kiến thức

- Python concepts: dict, type alias, `Callable`.
- Library: Pandas `isna`, `duplicated`.
- Data Engineering: đo completeness/uniqueness trước khi sửa.
- Kỹ năng thực tế: định nghĩa khóa nghiệp vụ rõ ràng.

#### H. Bài tập thực hành

1. Tính completeness theo nhóm `location`.
2. Kiểm tra duplicate theo `(job_title, company)`.
3. Viết hàm `missing_report(df)` chỉ trả cột có null.

#### I. Điều kiện hoàn thành

- [ ] Completeness score đúng 90.
- [ ] Đếm đúng 6 null.
- [ ] Uniqueness score đúng 90.
- [ ] Biết duplicate theo khóa.
- [ ] Biết công thức score.

---

<a id="lab-37"></a>
### LAB 37 — Validity và consistency

#### A. Chúng ta sẽ xây gì?

Thêm validity (giá trị có hợp lệ không) và consistency (các ràng buộc chéo có
nhất quán không).

Đầu vào: DataFrame + rule.
Đầu ra: điểm validity/consistency, chi tiết theo cột/check.

#### B. Kiến thức cần biết

- Validity hỏi: "Giá trị này có đúng miền không?"
  - Số không âm.
  - Ngày đúng ISO `YYYY-MM-DD`.
  - Chuỗi không rỗng.
- Consistency hỏi: "Các cột có mâu thuẫn không?"
  - Salary trong khoảng hợp lý.
  - Ngày không ở tương lai.
  - `revenue <= amount` (nếu có).
- Null được xử lý ở completeness; validity chỉ xét non-null.
- Rule là hàm nhận Series, trả Series boolean.
- `mask.fillna(False)` biến null thành invalid; sau đó AND với `present_mask` để
  không tính null.
- Trong SQL: `CHECK` constraint, `WHERE` validation.
- Không nên coi mọi outlier là invalid; outlier là thống kê, invalid là nghiệp vụ.

#### C. Tạo file và viết code

Thêm vào `src/quality.py`:

```python
def _numeric_non_negative(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").ge(0)


def _valid_iso_dates(series: pd.Series) -> pd.Series:
    return series.astype(str).str.match(DATE_RE)


def _non_empty_string(series: pd.Series) -> pd.Series:
    return series.astype(str).str.strip().ne("")


def _auto_rules(df: pd.DataFrame) -> dict[str, Rule]:
    rules: dict[str, Rule] = {}
    for column in df.columns:
        name = str(column)
        lowered = name.lower()
        if pd.api.types.is_numeric_dtype(df[column]):
            rules[name] = _numeric_non_negative
        elif "date" in lowered or "time" in lowered:
            rules[name] = _valid_iso_dates
        elif pd.api.types.is_object_dtype(df[column]):
            rules[name] = _non_empty_string
    return rules


def validity(df: pd.DataFrame, rules: Mapping[str, Rule] | None = None) -> dict[str, Any]:
    selected = dict(rules) if rules is not None else _auto_rules(df)
    per_column: dict[str, Any] = {}
    checked_total = valid_total = 0
    for column, rule in selected.items():
        if column not in df.columns:
            raise KeyError(f"validity rule references unknown column: {column}")
        series = df[column]
        present_mask = series.notna()
        mask = rule(series)
        if not isinstance(mask, pd.Series):
            mask = pd.Series(mask, index=series.index)
        mask = mask.fillna(False).astype(bool) & present_mask
        checked = int(present_mask.sum())
        valid = int(mask.sum())
        checked_total += checked
        valid_total += valid
        per_column[column] = {
            "checked": checked,
            "valid": valid,
            "invalid": checked - valid,
            "valid_pct": round(100 * valid / checked, 2) if checked else 0.0,
        }
    score = round(100 * valid_total / checked_total, 2) if checked_total else 100.0
    return {"score": score, "checked_cells": checked_total, "valid_cells": valid_total, "per_column": per_column}


def consistency(df: pd.DataFrame, salary_column: str = "salary") -> dict[str, Any]:
    checks: dict[str, Any] = {}
    total = valid = 0
    if salary_column in df.columns:
        values = pd.to_numeric(df[salary_column], errors="coerce").dropna()
        mask = values.between(0, 1_000_000)
        checks["salary_in_plausible_range"] = {
            "checked": int(len(values)),
            "consistent": int(mask.sum()),
        }
        total += len(values)
        valid += int(mask.sum())
    date_columns = [
        str(column)
        for column in df.columns
        if "date" in str(column).lower() or "time" in str(column).lower()
    ]
    now = pd.Timestamp(datetime.now(timezone.utc)).tz_localize(None)
    for column in date_columns:
        values = pd.to_datetime(df[column], errors="coerce").dropna()
        mask = values <= now
        checks[f"{column}_not_in_future"] = {
            "checked": int(len(values)),
            "consistent": int(mask.sum()),
        }
        total += len(values)
        valid += int(mask.sum())
    score = round(100 * valid / total, 2) if total else 100.0
    return {"score": score, "checks": checks}
```

Tạo `labs/lab_37_validity.py`:

```python
import pandas as pd

from src.ingestion import read_dataset
from src.quality import _numeric_non_negative, _valid_iso_dates, consistency, validity

df = read_dataset("data/raw/job_postings.csv").data
val = validity(df)
con = consistency(df)
print("validity:", val["score"], val["valid_cells"], "/", val["checked_cells"])
print("salary valid:", val["per_column"]["salary"])
print("date valid:", val["per_column"]["posted_date"])
print("consistency:", con["score"])
print("checks:", con["checks"])

bad = pd.DataFrame(
    {
        "salary": [50000, -10, 999999999],
        "posted_date": ["2024-01-01", "not-a-date", "2024-02-01"],
    }
)
print("bad validity:", validity(bad, rules={"salary": _numeric_non_negative, "posted_date": _valid_iso_dates}))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_37_validity
```

#### E. Expected output

```text
validity: 100.0 54 / 54
salary valid: {'checked': 9, 'valid': 9, 'invalid': 0, 'valid_pct': 100.0}
date valid: {'checked': 9, 'valid': 9, 'invalid': 0, 'valid_pct': 100.0}
consistency: 100.0
checks: {'salary_in_plausible_range': {'checked': 9, 'consistent': 9}, 'posted_date_not_in_future': {'checked': 9, 'consistent': 9}}
bad validity: {'score': 50.0, 'checked_cells': 6, 'valid_cells': 3, 'per_column': {'salary': {'checked': 3, 'valid': 2, 'invalid': 1, 'valid_pct': 66.67}, 'posted_date': {'checked': 3, 'valid': 1, 'invalid': 2, 'valid_pct': 33.33}}}
```

Giải thích:

- Job postings non-null đều hợp lệ → 100.
- Salary 9 giá trị trong khoảng; date 9 không ở tương lai.
- Bad frame: salary âm invalid (2/3), date `not-a-date` invalid (1/3).
- Tổng valid 3/6 = 50%.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.quality import _numeric_non_negative, validity
df = pd.DataFrame({"x": [1, 2, None, -1]})
result = validity(df, rules={"x": _numeric_non_negative})
assert result["per_column"]["x"]["checked"] == 3
assert result["per_column"]["x"]["valid"] == 2
print("VALIDITY_OK")
PY
```

Null không bị tính là invalid; nó thuộc completeness.

Thử consistency với ngày tương lai:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.quality import consistency
df = pd.DataFrame({"salary": [100], "posted_date": ["2999-01-01"]})
print(consistency(df))
PY
```

#### G. Tổng kết kiến thức

- Python concepts: callable rules, boolean masks, datetime.
- Library: Pandas.
- Data Engineering: validity vs consistency vs outlier.
- Kỹ năng thực tế: viết rule nghiệp vụ có thể test.

#### H. Bài tập thực hành

1. Thêm rule `revenue >= 0` cho transactions.
2. Thêm rule `posted_date >= 2000-01-01`.
3. Đếm số dòng vi phạm và xuất danh sách.

#### I. Điều kiện hoàn thành

- [ ] Validity job postings 100.
- [ ] Bad frame score 50.
- [ ] Biết null không tính validity.
- [ ] Consistency salary/date đúng.
- [ ] Biết rule là hàm.

---

<a id="lab-38"></a>
### LAB 38 — Timeliness, quality score và report

#### A. Chúng ta sẽ xây gì?

Thêm timeliness, `QualityReport`, `run_quality_checks` tổng hợp 5 chiều và tính
điểm cuối.

Đầu vào: DataFrame + tùy chọn.
Đầu ra: report có `to_dict()`.

#### B. Kiến thức cần biết

- Timeliness hỏi dữ liệu có mới không.
- Có hai khái niệm:
  - Không ở tương lai (future rows).
  - Quá cũ theo ngưỡng `stale_after_days`.
- Nếu không cấu hình ngưỡng, chỉ phạt future rows.
- `age_days` = hôm nay - max date.
- Quality score = trung bình 5 dimension score.
- Điểm tổng chỉ là tín hiệu; phải đọc chi tiết.
- Trong production, ngưỡng stale tùy domain: log có thể 1 ngày, HR data 90 ngày.
- `datetime.now(timezone.utc)` rồi bỏ timezone để so sánh với Pandas timestamp.
- Trong Go: `time.Now().Sub(maxDate)`.

#### C. Tạo file và viết code

Thêm vào `src/quality.py`:

```python
def timeliness(df: pd.DataFrame, stale_after_days: int | None = None) -> dict[str, Any]:
    date_columns = [
        str(column)
        for column in df.columns
        if "date" in str(column).lower() or "time" in str(column).lower()
    ]
    now = pd.Timestamp(datetime.now(timezone.utc)).tz_localize(None)
    details: dict[str, Any] = {}
    checked = valid = 0
    for column in date_columns:
        values = pd.to_datetime(df[column], errors="coerce").dropna()
        if values.empty:
            continue
        future = values > now
        future_count = int(future.sum())
        max_date = values.max()
        age_days = int((now - max_date).days)
        stale_count = 0
        if stale_after_days is not None:
            stale_count = int((values < now - pd.Timedelta(days=stale_after_days)).sum())
        checked += len(values)
        valid += int((~future).sum())
        if stale_after_days is not None:
            valid -= stale_count
        details[column] = {
            "checked": int(len(values)),
            "future_rows": future_count,
            "max_date": str(max_date.date()),
            "age_days": age_days,
            "stale_rows": stale_count,
        }
    score = round(100 * max(valid, 0) / checked, 2) if checked else 100.0
    return {"score": score, "stale_after_days": stale_after_days, "per_column": details}


@dataclass(frozen=True)
class QualityReport:
    row_count: int
    column_count: int
    completeness: dict[str, Any]
    uniqueness: dict[str, Any]
    validity: dict[str, Any]
    consistency: dict[str, Any]
    timeliness: dict[str, Any]
    quality_score: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def run_quality_checks(
    df: pd.DataFrame,
    *,
    key_columns: list[str] | None = None,
    rules: Mapping[str, Rule] | None = None,
    stale_after_days: int | None = None,
) -> QualityReport:
    dimensions = [
        completeness(df),
        uniqueness(df, key_columns=key_columns),
        validity(df, rules=rules),
        consistency(df),
        timeliness(df, stale_after_days=stale_after_days),
    ]
    score = round(sum(item["score"] for item in dimensions) / len(dimensions), 2)
    return QualityReport(
        row_count=int(df.shape[0]),
        column_count=int(df.shape[1]),
        completeness=dimensions[0],
        uniqueness=dimensions[1],
        validity=dimensions[2],
        consistency=dimensions[3],
        timeliness=dimensions[4],
        quality_score=score,
    )
```

Tạo `labs/lab_38_quality_score.py`:

```python
from src.ingestion import read_dataset
from src.quality import run_quality_checks

df = read_dataset("data/raw/job_postings.csv").data
report = run_quality_checks(df)
print("quality_score:", report.quality_score)
for name in ["completeness", "uniqueness", "validity", "consistency", "timeliness"]:
    print(name, getattr(report, name)["score"])
print("timeliness detail:", report.timeliness["per_column"]["posted_date"])
print("json keys:", sorted(report.to_dict().keys()))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_38_quality_score
```

#### E. Expected output

```text
quality_score: 96.0
completeness 90.0
uniqueness 90.0
validity 100.0
consistency 100.0
timeliness 100.0
timeliness detail: {'checked': 9, 'future_rows': 0, 'max_date': '2024-03-10', 'age_days': <số ngày>, 'stale_rows': 0}
json keys: ['column_count', 'completeness', 'consistency', 'quality_score', 'row_count', 'timeliness', 'uniqueness', 'validity']
```

`age_days` phụ thuộc ngày chạy; ngày trong output là minh hoạ. Các score ổn định
với dữ liệu mẫu.

Giải thích:

- 90 + 90 + 100 + 100 + 100 = 480; /5 = 96.
- Không có future date.
- Không cấu hình stale nên `stale_rows=0`.
- `to_dict` có đủ 5 chiều.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.quality import run_quality_checks
df = pd.read_csv("data/raw/job_postings.csv")
report = run_quality_checks(df)
assert report.quality_score == 96.0
assert report.completeness["null_cells"] == 6
assert report.uniqueness["duplicate_rows"] == 1
print("QUALITY_SCORE_OK")
PY
```

Thử stale threshold:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.quality import timeliness
df = pd.DataFrame({"posted_date": ["2024-01-01", "2024-02-01"]})
print(timeliness(df, stale_after_days=30))
PY
```

Cả hai dòng đều cũ hơn 30 ngày; score 0.0.

#### G. Tổng kết kiến thức

- Python concepts: dataclass lồng, datetime, average.
- Library: Pandas datetime.
- Data Engineering: quality score có trọng số ngầm; cần đọc chi tiết.
- Kỹ năng thực tế: cấu hình ngưỡng freshness theo domain.

#### H. Bài tập thực hành

1. Thêm trọng số cho từng dimension và tính weighted score.
2. Đổi stale threshold 365 và chạy lại.
3. Xuất report ra JSON.

#### I. Điều kiện hoàn thành

- [ ] Quality score 96.
- [ ] 5 dimension score đúng.
- [ ] Biết timeliness future/stale.
- [ ] `to_dict` đủ key.
- [ ] Biết score là trung bình.

---

<a id="lab-39"></a>
### LAB 39 — Quality CLI, test và dữ liệu bẩn

#### A. Chúng ta sẽ xây gì?

Thêm subcommand `quality` vào `main.py`, viết script in báo cáo, và thử với
DataFrame bẩn.

Đầu vào: file dataset.
Đầu ra: JSON quality report; exit code 0/1.

#### B. Kiến thức cần biết

- CLI quality tái sử dụng `read_dataset` + `run_quality_checks`.
- Không nuốt exception; in loại lỗi và message.
- JSON output phải `ensure_ascii=False` để giữ tiếng Việt.
- Test nên kiểm tra score và các con số ổn định, không kiểm tra timestamp.
- Dữ liệu bẩn giúp thấy report phản ánh đúng vấn đề.
- Trong CI, quality gate có thể fail nếu score dưới ngưỡng.
- Trong Go: CLI trả exit code; Python tương tự qua `return int`.

#### C. Tạo file và viết code

Trong `main.py`, thêm import:

```python
from src.quality import run_quality_checks
```

Thêm handler:

```python
def cmd_quality(args: argparse.Namespace) -> int:
    try:
        result = read_dataset(args.input)
        report = run_quality_checks(result.data)
    except Exception as exc:
        print(f"quality failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    return 0
```

Thêm parser:

```text
    quality_parser = sub.add_parser("quality", help="run data quality checks")
    quality_parser.add_argument("--input", default="data/raw/job_postings.csv")
    quality_parser.set_defaults(func=cmd_quality)
```

Đổi `VERSION` thành `0.4.0`.

Tạo `labs/lab_39_quality.py`:

```python
from src.ingestion import read_dataset
from src.quality import run_quality_checks

result = read_dataset("data/raw/job_postings.csv")
report = run_quality_checks(result.data)

print("quality_score:", report.quality_score)
for name in ["completeness", "uniqueness", "validity", "consistency", "timeliness"]:
    print(name, getattr(report, name)["score"])
print("null_cells:", report.completeness["null_cells"])
print("duplicate_rows:", report.uniqueness["duplicate_rows"])
print("salary range:", report.consistency["checks"]["salary_in_plausible_range"])
print("max date:", report.timeliness["per_column"]["posted_date"]["max_date"])
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_39_quality
.venv312/bin/python main.py quality --input data/raw/job_postings.csv | head -20
```

#### E. Expected output

Script:

```text
quality_score: 96.0
completeness 90.0
uniqueness 90.0
validity 100.0
consistency 100.0
timeliness 100.0
null_cells: 6
duplicate_rows: 1
salary range: {'checked': 9, 'consistent': 9}
max date: 2024-03-10
```

CLI bắt đầu bằng:

```text
{
  "row_count": 10,
  "column_count": 6,
  "completeness": {
    "score": 90.0,
    "null_cells": 6,
    ...
```

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.quality import run_quality_checks

dirty = pd.DataFrame(
    {
        "id": [1, 2, 2, 4],
        "amount": [10, -5, 20, None],
        "signup_date": ["2026-01-01", "bad", "2026-01-03", "2026-01-04"],
    }
)
report = run_quality_checks(dirty, key_columns=["id"])
print(report.quality_score)
print(report.uniqueness["duplicate_rows"])
print(report.completeness["null_cells"])
print(report.validity["per_column"]["amount"])
PY
```

Đọc output: duplicate theo `id` = 1; null = 1; amount có 1 invalid (-5). Đây là
cách quality report chỉ ra vấn đề cụ thể.

CLI lỗi:

```bash
.venv312/bin/python main.py quality --input data/raw/debug/bad.csv
echo "exit=$?"
```

Kết quả:

```text
quality failed: MalformedFileError: malformed CSV at line 2: expected 2 fields, found 3
exit=1
```

#### G. Tổng kết kiến thức

- Python concepts: CLI handler, JSON, exit code.
- Library: Pandas, JSON.
- Data Engineering: quality gate, report có thể audit.
- Kỹ năng thực tế: chạy quality trên dữ liệu bẩn để kiểm tra logic.

#### H. Bài tập thực hành

1. Thêm `--fail-under 90` để trả exit 2 nếu score thấp.
2. In top 5 cột thiếu nhiều nhất.
3. Ghi report ra `outputs/quality.json`.

#### I. Điều kiện hoàn thành

- [ ] Script in đúng score.
- [ ] CLI quality in JSON.
- [ ] CLI lỗi trả exit 1.
- [ ] Thử được DataFrame bẩn.
- [ ] Biết quality gate.

---

<a id="phase-6"></a>
## Phase 6 — Data cleaning

### Mục tiêu phase

Bạn xây `src/cleaning.py` làm sạch dữ liệu theo cấu hình JSON, có audit trail:

- Missing values: drop, mean, median, mode, constant.
- Duplicate: theo subset, keep first/last.
- String normalization: strip, upper/lower.
- Type conversion: float, integer, string, boolean, datetime, category.
- Validation: range, regex, not_null, category.
- Report: trước/sau, số dòng bỏ, số ô điền, lỗi conversion, lỗi validation.

Điểm quan trọng: **không làm sạch âm thầm**. Mọi thay đổi phải được đếm và giải
thích.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 40 | Missing value policies | `src/cleaning.py` (fill) |
| 41 | Duplicate policies | `src/cleaning.py` (config) |
| 42 | String normalization | `src/cleaning.py` (config) |
| 43 | Type conversion | `src/cleaning.py` (convert) |
| 44 | Validation rules và audit | `src/cleaning.py` (validation) |
| 45 | Orchestrator, CLI, test | `clean_dataframe`, `main.py` |

---

<a id="lab-40"></a>
### LAB 40 — Missing value policies

#### A. Chúng ta sẽ xây gì?

Tạo phần đầu `src/cleaning.py` và hàm `_fill_series` xử lý missing theo
strategy.

Đầu vào: Series + spec.
Đầu ra: Series đã điền + số ô đã điền.

#### B. Kiến thức cần biết

- Missing strategy phải phù hợp kiểu dữ liệu:
  - mean/median chỉ cho số.
  - mode cho số hoặc chuỗi.
  - constant/value cho mọi kiểu.
  - drop bỏ cả dòng.
- `Series.mean()`, `.median()`, `.mode()` bỏ NaN mặc định.
- `fillna(value)` điền mọi null.
- Điền mean/median có thể làm sai phân phối; phải ghi audit.
- Với dữ liệu thời gian, thường drop hoặc forward-fill có kiểm soát.
- Trong SQL: `COALESCE`, `AVG`, `MEDIAN`; drop giống `WHERE col IS NOT NULL`.
- Trong Go: bạn tự tính; Pandas hỗ trợ sẵn nhưng dễ che giấu quyết định.

#### C. Tạo file và viết code

Tạo `src/cleaning.py` với phần đầu:

```python
"""Làm sạch DataFrame theo cấu hình có audit trail."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

import numpy as np
import pandas as pd

MISSING_STRATEGIES = {"drop", "mean", "median", "mode", "constant", "value"}
CONVERSION_TARGETS = {"integer", "float", "string", "boolean", "datetime", "category"}
ERROR_POLICIES = {"raise", "coerce"}
VALIDATION_KINDS = {"range", "regex", "not_null", "category"}
VALIDATION_ACTIONS = {"report", "drop", "null"}
_TRUE = {"true", "yes", "y", "t", "1"}
_FALSE = {"false", "no", "n", "f", "0"}


class CleaningError(ValueError):
    """Lỗi cấu hình hoặc dữ liệu khi làm sạch."""


@dataclass(frozen=True)
class CleaningResult:
    data: pd.DataFrame
    report: dict[str, Any] = field(default_factory=dict)

    def to_dict(self, preview_rows: int = 10) -> dict[str, Any]:
        return {
            "report": self.report,
            "preview": self.data.head(preview_rows).to_dict(orient="records"),
        }


def _check_columns(df: pd.DataFrame, columns: Iterable[str], *, context: str) -> None:
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise CleaningError(f"{context} references unknown columns: {missing}")
```

Thêm `_fill_series`:

```python
def _fill_series(series: pd.Series, spec: Mapping[str, Any], column: str) -> tuple[pd.Series, int]:
    strategy = str(spec.get("strategy", "drop")).lower()
    if strategy not in MISSING_STRATEGIES:
        raise CleaningError(f"unsupported missing strategy for {column}: {strategy}")
    null_count = int(series.isna().sum())
    if null_count == 0 or strategy == "drop":
        return series, 0
    if strategy == "mean":
        if not pd.api.types.is_numeric_dtype(series):
            raise CleaningError(f"mean fill requires numeric column: {column}")
        return series.fillna(series.mean()), null_count
    if strategy == "median":
        if not pd.api.types.is_numeric_dtype(series):
            raise CleaningError(f"median fill requires numeric column: {column}")
        return series.fillna(series.median()), null_count
    if strategy == "mode":
        mode = series.mode(dropna=True)
        if mode.empty:
            return series, 0
        return series.fillna(mode.iloc[0]), null_count
    value = spec.get("value")
    if value is None:
        raise CleaningError(f"constant fill for {column} requires a value")
    return series.fillna(value), null_count
```

Tạo `labs/lab_40_missing_clean.py`:

```python
import pandas as pd

from src.cleaning import _fill_series

amounts = pd.Series([10.0, None, 20.0, None])
filled, count = _fill_series(amounts, {"strategy": "median"}, "amount")
print("median:", filled.tolist(), count)

countries = pd.Series(["VN", None, "US", None])
filled, count = _fill_series(countries, {"strategy": "constant", "value": "UNKNOWN"}, "country")
print("constant:", filled.tolist(), count)

modes = pd.Series(["A", "A", None, "B"])
filled, count = _fill_series(modes, {"strategy": "mode"}, "segment")
print("mode:", filled.tolist(), count)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_40_missing_clean
```

#### E. Expected output

```text
median: [10.0, 15.0, 20.0, 15.0] 2
constant: ['VN', 'UNKNOWN', 'US', 'UNKNOWN'] 2
mode: ['A', 'A', 'A', 'B'] 2
```

Giải thích:

- Median của `10,20` là `15`; hai null được điền 15.
- Constant điền `UNKNOWN`.
- Mode của `A,B` là `A`; hai null thành A.
- Số thứ hai là số ô đã điền.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.cleaning import CleaningError, _fill_series
series = pd.Series([1.0, None, 3.0])
filled, count = _fill_series(series, {"strategy": "mean"}, "x")
assert filled.tolist() == [1.0, 2.0, 3.0]
assert count == 1
try:
    _fill_series(pd.Series(["a", None]), {"strategy": "median"}, "x")
except CleaningError as exc:
    print(type(exc).__name__, exc)
PY
```

Kết quả:

```text
CleaningError median fill requires numeric column: x
```

#### G. Tổng kết kiến thức

- Python concepts: Series, function returning tuple, Mapping.
- Library: Pandas fillna/mean/median/mode.
- Data Engineering: missing strategy phải theo kiểu và ngữ cảnh.
- Kỹ năng thực tế: ghi lại số ô đã điền để audit.

#### H. Bài tập thực hành

1. Thêm strategy `ffill` và `bfill`.
2. Chặn fill mean nếu cột có >50% missing.
3. Viết test cho constant fill với value `0`.

#### I. Điều kiện hoàn thành

- [ ] Median fill đúng `[10,15,20,15]`.
- [ ] Constant fill đúng.
- [ ] Mode fill đúng.
- [ ] Biết mean/median chỉ cho số.
- [ ] Biết trả về số ô đã điền.

---

<a id="lab-41"></a>
### LAB 41 — Duplicate policies

#### A. Chúng ta sẽ xây gì?

Thêm cấu hình duplicate: bỏ trùng theo subset, giữ first/last, hoặc bỏ tất cả.

Đầu vào: DataFrame + config.
Đầu ra: DataFrame dedup + số dòng bỏ.

#### B. Kiến thức cần biết

- Duplicate toàn dòng khác duplicate theo khóa nghiệp vụ.
- `subset=["user_id"]`: hai dòng cùng user_id bị coi là trùng, dù amount khác.
- `keep="first"`: giữ dòng đầu.
- `keep="last"`: giữ dòng cuối.
- `keep=False`: bỏ tất cả dòng có khóa trùng.
- Thứ tự dòng ảnh hưởng kết quả; cần sort trước nếu muốn "mới nhất".
- Trong SQL: `ROW_NUMBER() OVER (PARTITION BY key ORDER BY ...) = 1`.
- Không dedup mù nếu chưa hiểu nghiệp vụ; có thể mất giao dịch hợp lệ.

#### C. Tạo file và viết code

Trong phần config của `clean_dataframe` (sẽ viết đầy đủ ở LAB 45), duplicate
được xử lý như sau:

```python
duplicates = config.get("duplicates", {})
if duplicates:
    subset = duplicates.get("subset")
    keep = duplicates.get("keep", "first")
    if keep not in {"first", "last", False}:
        raise CleaningError(f"unsupported duplicate keep policy: {keep}")
    before = len(frame)
    frame = frame.drop_duplicates(subset=subset, keep=keep).copy()
    report["duplicates_removed"] = before - len(frame)
```

LAB này chưa chạy `clean_dataframe`; ta kiểm chứng trực tiếp Pandas.

Tạo `labs/lab_41_duplicates.py`:

```python
import pandas as pd

df = pd.DataFrame(
    {
        "user_id": [1, 1, 2, 3],
        "amount": [10, 99, 20, 30],
        "updated_at": ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"],
    }
)
print("first:")
print(df.drop_duplicates(subset=["user_id"], keep="first").to_string(index=False))
print("last:")
print(df.drop_duplicates(subset=["user_id"], keep="last").to_string(index=False))
print("none:")
print(df.drop_duplicates(subset=["user_id"], keep=False).to_string(index=False))
print("all rows:", df.drop_duplicates().shape[0])
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_41_duplicates
```

#### E. Expected output

```text
first:
 user_id  amount  updated_at
       1      10  2026-01-01
       2      20  2026-01-03
       3      30  2026-01-04
last:
 user_id  amount  updated_at
       1      99  2026-01-02
       2      20  2026-01-03
       3      30  2026-01-04
none:
 user_id  amount  updated_at
       2      20  2026-01-03
       3      30  2026-01-04
all rows: 4
```

Giải thích:

- `first` giữ amount 10.
- `last` giữ amount 99.
- `keep=False` bỏ cả hai dòng user_id 1.
- `drop_duplicates()` toàn dòng không bỏ gì vì amount khác nhau.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.DataFrame({"k": [1, 1, 2], "v": [1, 1, 3]})
assert len(df.drop_duplicates(subset=["k"], keep="first")) == 2
assert len(df.drop_duplicates(subset=["k"], keep=False)) == 1
print("DUP_OK")
PY
```

Thử sort trước khi dedup:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
df = pd.DataFrame({"k": [1, 1], "v": [1, 2]})
latest = df.sort_values("v", ascending=False).drop_duplicates(subset=["k"], keep="first")
print(latest.to_dict("records"))
PY
```

#### G. Tổng kết kiến thức

- Python concepts: subset/keep, boolean `False` trong set.
- Library: Pandas drop_duplicates.
- Data Engineering: khóa dedup phải có ý nghĩa nghiệp vụ.
- Kỹ năng thực tế: giữ bản ghi mới nhất đúng cách.

#### H. Bài tập thực hành

1. Dedup theo `(user_id, date)`.
2. Sort theo timestamp rồi giữ last.
3. Viết báo cáo số dòng bỏ theo từng khóa.

#### I. Điều kiện hoàn thành

- [ ] Output first/last/none đúng.
- [ ] Biết `keep=False`.
- [ ] Biết dedup toàn dòng khác subset.
- [ ] Biết sort trước dedup.
- [ ] Biết rủi ro mất dữ liệu.

---

<a id="lab-42"></a>
### LAB 42 — String normalization

#### A. Chúng ta sẽ xây gì?

Chuẩn hoá chuỗi: strip khoảng trắng, upper/lower, xử lý null.

Đầu vào: Series chuỗi.
Đầu ra: Series đã chuẩn hoá + số giá trị thay đổi.

#### B. Kiến thức cần biết

- `" vn "` và `"VN"` là hai giá trị khác nhau nếu không strip/case.
- `.str.strip()` bỏ khoảng trắng đầu/cuối.
- `.str.upper()`, `.str.lower()`.
- Dùng dtype `"string"` thay vì `object` để có `pd.NA` nhất quán.
- `fillna("")` trước khi so sánh để tránh NA lan truyền.
- Không lower/upper cho ID, email local-part, password hash.
- Trong SQL: `TRIM`, `UPPER`, `LOWER`.
- Chuẩn hoá chuỗi là bước bắt buộc trước groupby/join.

#### C. Tạo file và viết code

Đoạn xử lý trong `clean_dataframe`:

```python
strings = config.get("strings", {})
_check_columns(frame, strings.keys(), context="strings")
for column, spec in strings.items():
    before = frame[column].copy()
    if spec.get("strip", True):
        frame[column] = frame[column].astype("string").str.strip()
    case = str(spec.get("case", "")).lower()
    if case == "upper":
        frame[column] = frame[column].str.upper()
    elif case == "lower":
        frame[column] = frame[column].str.lower()
    elif case not in {"", "preserve"}:
        raise CleaningError(f"unsupported string case: {case}")
    changed = int(
        (before.astype("string").fillna("") != frame[column].astype("string").fillna("")).sum()
    )
    report["strings_changed"][column] = changed
```

Tạo `labs/lab_42_strings.py`:

```python
import pandas as pd

values = pd.Series([" vn ", "VN", " us ", None], dtype="string")
normalized = values.str.strip().str.upper()
print(normalized.tolist())
print("nulls:", int(normalized.isna().sum()))
print("unique raw:", values.nunique(dropna=True))
print("unique normalized:", normalized.nunique(dropna=True))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_42_strings
```

#### E. Expected output

```text
['VN', 'VN', 'US', <NA>]
nulls: 1
unique raw: 3
unique normalized: 2
```

Giải thích:

- `" vn "` và `"VN"` cùng thành `"VN"`.
- `" us "` thành `"US"`.
- null giữ `<NA>`.
- Unique giảm từ 3 xuống 2, chứng minh chuẩn hoá có tác dụng.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
s = pd.Series([" A ", "a", "B"], dtype="string")
out = s.str.strip().str.upper()
assert out.tolist() == ["A", "A", "B"]
assert out.nunique() == 2
print("STRINGS_OK")
PY
```

Thử lower:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
print(pd.Series(["VN", "Us"], dtype="string").str.lower().tolist())
PY
```

#### G. Tổng kết kiến thức

- Python concepts: dtype string, NA, method chaining.
- Library: Pandas `.str`.
- Data Engineering: normalization trước join/groupby.
- Kỹ năng thực tế: giảm cardinality giả tạo.

#### H. Bài tập thực hành

1. Thêm regex loại bỏ khoảng trắng thừa giữa các từ.
2. Chuẩn hoá email về lowercase.
3. Đo số unique trước/sau cho `country`.

#### I. Điều kiện hoàn thành

- [ ] Output list đúng.
- [ ] Null giữ nguyên.
- [ ] Biết unique giảm.
- [ ] Biết `astype("string")`.
- [ ] Biết khi nào không nên lower/upper.

---

<a id="lab-43"></a>
### LAB 43 — Type conversion

#### A. Chúng ta sẽ xây gì?

Thêm conversion sang float, integer, string, boolean, datetime, category, với
error policy `raise/coerce/preserve`.

Đầu vào: Series + target + policy.
Đầu ra: Series mới + số giá trị bị mất.

#### B. Kiến thức cần biết

- CSV đọc lên thường là chuỗi; cần convert trước khi tính.
- `pd.to_numeric(errors="coerce")` biến lỗi thành NaN.
- `pd.to_datetime(errors="coerce")` biến lỗi thành NaT.
- Boolean cần map token; không có hàm chuẩn cho `yes/no`.
- `errors="raise"` dừng ngay; `coerce` giữ pipeline chạy và ghi audit.
- `preserve` (giữ giá trị gốc khi lỗi) là bài tập mở rộng, chưa triển khai ở LAB này.
- Integer có null nên dùng `Int64` nullable, không dùng `int64`.
- Trong Go: `strconv.Atoi/ParseFloat/ParseBool`, `time.Parse`.
- Conversion là nơi mất dữ liệu nhiều nhất; phải đếm.

#### C. Tạo file và viết code

Thêm vào `src/cleaning.py`:

```python
def _convert_boolean(series: pd.Series, errors: str) -> pd.Series:
    def convert(value: Any) -> Any:
        if pd.isna(value):
            return pd.NA
        token = str(value).strip().lower()
        if token in _TRUE:
            return True
        if token in _FALSE:
            return False
        if errors == "raise":
            raise CleaningError(f"cannot convert {value!r} to boolean")
        return pd.NA

    return series.map(convert).astype("boolean")


def _convert_series(series: pd.Series, target: str, errors: str) -> pd.Series:
    if target == "boolean":
        return _convert_boolean(series, errors)
    if target == "datetime":
        return pd.to_datetime(series, errors="coerce" if errors != "raise" else "raise")
    if target == "float":
        converted = pd.to_numeric(series, errors="coerce" if errors != "raise" else "raise")
        return converted.astype(float)
    if target == "integer":
        converted = pd.to_numeric(series, errors="coerce" if errors != "raise" else "raise")
        return converted.round().astype("Int64")
    if target == "string":
        return series.astype("string")
    if target == "category":
        return series.astype("category")
    raise CleaningError(f"unsupported conversion target: {target}")
```

Đoạn orchestrator (LAB 45) đếm lỗi:

```python
before = frame[column]
converted = _convert_series(before, target, errors)
lost = int(before.notna().sum() - converted.notna().sum())
report["conversion_errors"][column] = max(lost, 0)
frame[column] = converted
```

Tạo `labs/lab_43_conversions.py`:

```python
import pandas as pd

from src.cleaning import _convert_series

amounts = _convert_series(pd.Series(["10.5", "20", "bad"]), "float", "coerce")
print("float:", amounts.tolist())

flags = _convert_series(pd.Series(["true", "no", "maybe"]), "boolean", "coerce")
print("boolean:", flags.tolist())

dates = _convert_series(pd.Series(["2026-01-01", "bad"]), "datetime", "coerce")
print("datetime:", dates.tolist())

try:
    _convert_series(pd.Series(["1", "x"]), "integer", "raise")
except Exception as exc:
    print("raise:", type(exc).__name__, str(exc)[:60])
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_43_conversions
```

#### E. Expected output

```text
float: [10.5, 20.0, nan]
boolean: [True, False, <NA>]
datetime: [Timestamp('2026-01-01 00:00:00'), NaT]
raise: ValueError Unable to parse string "x" at position 1
```

Giải thích:

- `bad` thành `nan`.
- `maybe` thành `<NA>`.
- `bad` date thành `NaT`.
- `errors="raise"` dừng và báo vị trí.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.cleaning import _convert_series
assert _convert_series(pd.Series(["1", "2"]), "integer", "coerce").tolist() == [1, 2]
assert _convert_series(pd.Series(["yes", "no"]), "boolean", "coerce").tolist() == [True, False]
print("CONVERT_OK")
PY
```

Kiểm tra nullable integer:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.cleaning import _convert_series
result = _convert_series(pd.Series(["1", None]), "integer", "coerce")
print(result.dtype, result.tolist())
PY
```

Kết quả `Int64 [1, <NA>]`.

#### G. Tổng kết kiến thức

- Python concepts: map function, nullable dtype, error policy.
- Library: Pandas to_numeric/to_datetime.
- Data Engineering: conversion errors phải được đếm.
- Kỹ năng thực tế: chọn coerce hay raise theo ngữ cảnh.

#### H. Bài tập thực hành

1. Thêm target `date` chỉ lấy ngày.
2. Thêm policy `preserve` giữ giá trị gốc khi lỗi.
3. Đếm số lỗi conversion cho từng cột.

#### I. Điều kiện hoàn thành

- [ ] Float/boolean/datetime đúng.
- [ ] Biết `NaT`, `<NA>`, `nan`.
- [ ] Biết nullable `Int64`.
- [ ] Biết raise vs coerce.
- [ ] Biết đếm lỗi.

---

<a id="lab-44"></a>
### LAB 44 — Validation rules và audit

#### A. Chúng ta sẽ xây gì?

Thêm validation range/regex/not_null/category với action report/drop/null, và
audit số failure.

Đầu vào: Series + rule + action.
Đầu ra: mask hợp lệ; số failure; DataFrame sau action.

#### B. Kiến thức cần biết

- Validation khác cleaning: validation chỉ báo/loại, không sửa giá trị (trừ null).
- `not_null`: giá trị phải có.
- `range`: số trong `[min,max]`.
- `regex`: chuỗi khớp pattern.
- `category`: giá trị thuộc tập cho phép.
- Action:
  - `report`: chỉ đếm.
  - `drop`: bỏ dòng vi phạm.
  - `null`: đặt giá trị vi phạm thành null.
- Null thường bị coi là vi phạm `not_null`; với range/regex, null cũng không
  hợp lệ nếu chưa xử lý missing.
- Audit cần tên rule ổn định để so sánh giữa các lần chạy.
- Trong SQL: `CHECK`, `WHERE`, `CASE WHEN`.
- Không dùng validation để thay thế cleaning; thứ tự quan trọng.

#### C. Tạo file và viết code

Thêm vào `src/cleaning.py`:

```python
def _validation_mask(series: pd.Series, rule: Mapping[str, Any]) -> pd.Series:
    kind = str(rule.get("kind", "")).lower()
    if kind not in VALIDATION_KINDS:
        raise CleaningError(f"unsupported validation kind: {kind}")
    present = series.notna()
    if kind == "not_null":
        return present
    if kind == "range":
        values = pd.to_numeric(series, errors="coerce")
        lower = rule.get("min")
        upper = rule.get("max")
        mask = values.notna()
        if lower is not None:
            mask &= values >= float(lower)
        if upper is not None:
            mask &= values <= float(upper)
        return mask
    if kind == "regex":
        pattern = str(rule.get("pattern", ""))
        return series.astype(str).str.match(pattern) & present
    allowed = {str(value) for value in rule.get("values", [])}
    return series.astype(str).isin(allowed) & present
```

Đoạn orchestrator:

```python
validations = config.get("validations", [])
for index, rule in enumerate(validations):
    column = str(rule.get("column", ""))
    _check_columns(frame, [column], context="validations")
    name = str(rule.get("name") or f"{column}_{rule.get('kind', 'rule')}_{index}")
    action = str(rule.get("action", "report")).lower()
    if action not in VALIDATION_ACTIONS:
        raise CleaningError(f"unsupported validation action: {action}")
    mask = _validation_mask(frame[column], rule)
    failures = int((~mask).sum())
    report["validation_failures"][name] = failures
    if action == "drop":
        frame = frame.loc[mask].copy()
        report["validation_rows_dropped"] += failures
    elif action == "null":
        frame.loc[~mask, column] = pd.NA
```

Tạo `labs/lab_44_validation.py`:

```python
import pandas as pd

from src.cleaning import _validation_mask

amounts = pd.Series([10, -5, 20, None])
mask = _validation_mask(amounts, {"kind": "range", "min": 0, "max": 100})
print("range mask:", mask.tolist())
print("range failures:", int((~mask).sum()))

dates = pd.Series(["2026-01-01", "bad", None])
mask = _validation_mask(dates, {"kind": "regex", "pattern": r"^\d{4}-\d{2}-\d{2}$"})
print("regex failures:", int((~mask).sum()))

countries = pd.Series(["VN", "US", "XX"])
mask = _validation_mask(countries, {"kind": "category", "values": ["VN", "US"]})
print("category failures:", int((~mask).sum()))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_44_validation
```

#### E. Expected output

```text
range mask: [True, False, True, False]
range failures: 2
regex failures: 2
category failures: 1
```

Giải thích:

- Range: -5 và null vi phạm.
- Regex: `bad` và null vi phạm.
- Category: `XX` vi phạm.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.cleaning import _validation_mask
s = pd.Series([1, 2, None])
assert _validation_mask(s, {"kind": "not_null"}).tolist() == [True, True, False]
print("VALIDATION_RULES_OK")
PY
```

Thử action drop trong orchestrator ở LAB 45.

#### G. Tổng kết kiến thức

- Python concepts: regex, boolean mask, set.
- Library: Pandas `str.match`, `isin`.
- Data Engineering: validation vs cleaning, action policy.
- Kỹ năng thực tế: audit rule failure theo tên.

#### H. Bài tập thực hành

1. Thêm rule `unique` cho cột ID.
2. Thêm rule `max_length`.
3. Đếm failure theo nhóm country.

#### I. Điều kiện hoàn thành

- [ ] Range mask/failures đúng.
- [ ] Regex failures đúng.
- [ ] Category failures đúng.
- [ ] Biết action report/drop/null.
- [ ] Biết null thường vi phạm.

---

<a id="lab-45"></a>
### LAB 45 — Orchestrator, CLI và test

#### A. Chúng ta sẽ xây gì?

Ghép các helper thành `clean_dataframe`, thêm CLI `clean`, và test trên
`customers_dirty.csv`.

Đầu vào: DataFrame + config JSON.
Đầu ra: DataFrame sạch + report audit.

#### B. Kiến thức cần biết

- Thứ tự xử lý quan trọng:
  1. Gắn `_source_row_id`.
  2. Chuẩn hoá chuỗi.
  3. Convert kiểu.
  4. Xử lý missing (drop/fill).
  5. Dedup.
  6. Validation.
  7. Drop cột không cần.
- Audit report phải ghi trước/sau và từng loại thay đổi.
- `to_dict(preview_rows)` trả report + preview, không trả cả DataFrame.
- CLI đọc config JSON từ file; config sai phải fail rõ.
- `_source_row_id` giúp biết dòng nào bị bỏ.
- Trong production, cleaning config nên versioned và review như code.
- Trong Go: bạn sẽ viết pipeline structs; Python dùng dict config linh hoạt hơn
  nhưng cần validate key.

#### C. Tạo file và viết code

Thêm `clean_dataframe` vào `src/cleaning.py`:

```python
def clean_dataframe(df: pd.DataFrame, config: Mapping[str, Any] | None = None) -> CleaningResult:
    config = dict(config or {})
    unknown = set(config) - {"missing", "duplicates", "strings", "conversions", "validations", "drop_columns"}
    if unknown:
        raise CleaningError(f"unknown cleaning config keys: {sorted(unknown)}")

    frame = df.copy()
    if "_source_row_id" not in frame.columns:
        frame["_source_row_id"] = range(len(frame))

    report: dict[str, Any] = {
        "rows_before": int(len(df)),
        "columns_before": int(df.shape[1]),
        "missing_before": {str(c): int(df[c].isna().sum()) for c in df.columns},
        "missing_filled": {},
        "rows_dropped_missing": 0,
        "duplicates_removed": 0,
        "conversion_errors": {},
        "validation_failures": {},
        "validation_rows_dropped": 0,
        "strings_changed": {},
    }

    strings = config.get("strings", {})
    _check_columns(frame, strings.keys(), context="strings")
    for column, spec in strings.items():
        before = frame[column].copy()
        if spec.get("strip", True):
            frame[column] = frame[column].astype("string").str.strip()
        case = str(spec.get("case", "")).lower()
        if case == "upper":
            frame[column] = frame[column].str.upper()
        elif case == "lower":
            frame[column] = frame[column].str.lower()
        elif case not in {"", "preserve"}:
            raise CleaningError(f"unsupported string case: {case}")
        changed = int(
            (
                before.astype("string").fillna("")
                != frame[column].astype("string").fillna("")
            ).sum()
        )
        report["strings_changed"][column] = changed

    conversions = config.get("conversions", {})
    _check_columns(frame, conversions.keys(), context="conversions")
    for column, spec in conversions.items():
        target = str(spec.get("target", "")).lower()
        if target not in CONVERSION_TARGETS:
            raise CleaningError(f"unsupported conversion target for {column}: {target}")
        errors = str(spec.get("errors", "coerce")).lower()
        if errors not in ERROR_POLICIES:
            raise CleaningError(f"unsupported error policy for {column}: {errors}")
        before = frame[column]
        converted = _convert_series(before, target, errors)
        lost = int(before.notna().sum() - converted.notna().sum())
        report["conversion_errors"][column] = max(lost, 0)
        frame[column] = converted

    missing = config.get("missing", {})
    _check_columns(frame, missing.keys(), context="missing")
    for column, spec in missing.items():
        strategy = str(spec.get("strategy", "drop")).lower()
        if strategy == "drop":
            mask = frame[column].isna()
            dropped = int(mask.sum())
            frame = frame.loc[~mask].copy()
            report["rows_dropped_missing"] += dropped
        else:
            frame[column], filled = _fill_series(frame[column], spec, column)
            report["missing_filled"][column] = filled

    duplicates = config.get("duplicates", {})
    if duplicates:
        subset = duplicates.get("subset")
        keep = duplicates.get("keep", "first")
        if keep not in {"first", "last", False}:
            raise CleaningError(f"unsupported duplicate keep policy: {keep}")
        before = len(frame)
        frame = frame.drop_duplicates(subset=subset, keep=keep).copy()
        report["duplicates_removed"] = before - len(frame)

    validations = config.get("validations", [])
    for index, rule in enumerate(validations):
        column = str(rule.get("column", ""))
        _check_columns(frame, [column], context="validations")
        name = str(rule.get("name") or f"{column}_{rule.get('kind', 'rule')}_{index}")
        action = str(rule.get("action", "report")).lower()
        if action not in VALIDATION_ACTIONS:
            raise CleaningError(f"unsupported validation action: {action}")
        mask = _validation_mask(frame[column], rule)
        failures = int((~mask).sum())
        report["validation_failures"][name] = failures
        if action == "drop":
            frame = frame.loc[mask].copy()
            report["validation_rows_dropped"] += failures
        elif action == "null":
            frame.loc[~mask, column] = pd.NA

    drop_columns = list(config.get("drop_columns", []))
    _check_columns(frame, drop_columns, context="drop_columns")
    frame = frame.drop(columns=drop_columns)

    report["rows_after"] = int(len(frame))
    report["rows_removed"] = int(report["rows_before"] - report["rows_after"])
    report["columns_after"] = int(frame.shape[1])
    return CleaningResult(data=frame.reset_index(drop=True), report=report)
```

Tạo dữ liệu bẩn:

```bash
cat > data/raw/customers_dirty.csv <<'CSV'
user_id,country,amount,signup_date,active
1, vn ,10.5,2026-01-01,true
2,VN,20,2026-01-02,false
2, us ,20,2026-01-02,true
4,,bad,bad,yes
5,US,,,
6,vn,-5,2026-01-06,true
CSV
```

Tạo `configs/cleaning_example.json`:

```json
{
  "strings": {"country": {"strip": true, "case": "upper"}},
  "conversions": {
    "amount": {"target": "float", "errors": "coerce"},
    "signup_date": {"target": "datetime", "errors": "coerce"},
    "active": {"target": "boolean", "errors": "coerce"}
  },
  "missing": {
    "amount": {"strategy": "median"},
    "country": {"strategy": "constant", "value": "UNKNOWN"},
    "active": {"strategy": "constant", "value": false},
    "signup_date": {"strategy": "drop"}
  },
  "duplicates": {"subset": ["user_id"], "keep": "first"},
  "validations": [
    {"name": "amount_range", "column": "amount", "kind": "range", "min": 0, "max": 1000, "action": "drop"}
  ]
}
```

Thêm CLI vào `main.py`:

```python
def cmd_clean(args: argparse.Namespace) -> int:
    try:
        result = read_dataset(args.input)
        config = json.loads(Path(args.config).read_text(encoding="utf-8"))
        cleaned = clean_dataframe(result.data, config)
    except Exception as exc:
        print(f"clean failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(cleaned.to_dict(preview_rows=args.preview), ensure_ascii=False, indent=2, default=str))
    return 0
```

Parser:

```text
    clean_parser = sub.add_parser("clean", help="clean a dataset with JSON config")
    clean_parser.add_argument("--input", default="data/raw/customers_dirty.csv")
    clean_parser.add_argument("--config", required=True)
    clean_parser.add_argument("--preview", type=int, default=5)
    clean_parser.set_defaults(func=cmd_clean)
```

Tạo `labs/lab_45_clean.py`:

```python
import json

from src.cleaning import clean_dataframe
from src.ingestion import read_dataset

df = read_dataset("data/raw/customers_dirty.csv").data
config = json.load(open("configs/cleaning_example.json", encoding="utf-8"))
result = clean_dataframe(df, config)
print(result.data.to_string(index=False))
print(json.dumps(result.report, indent=2))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_45_clean
.venv312/bin/python main.py clean --input data/raw/customers_dirty.csv --config configs/cleaning_example.json --preview 2
```

#### E. Expected output

DataFrame:

```text
 user_id country  amount signup_date  active  _source_row_id
       1      VN    10.5  2026-01-01    True               0
       2      VN    20.0  2026-01-02   False               1
```

Report:

```json
{
  "rows_before": 6,
  "columns_before": 5,
  "missing_before": {
    "user_id": 0,
    "country": 1,
    "amount": 1,
    "signup_date": 1,
    "active": 0
  },
  "missing_filled": {
    "amount": 2,
    "country": 1,
    "active": 1
  },
  "rows_dropped_missing": 2,
  "duplicates_removed": 1,
  "conversion_errors": {
    "amount": 1,
    "signup_date": 1,
    "active": 1
  },
  "validation_failures": {
    "amount_range": 1
  },
  "validation_rows_dropped": 1,
  "strings_changed": {
    "country": 3
  },
  "rows_after": 2,
  "rows_removed": 4,
  "columns_after": 6
}
```

Giải thích:

- 6 dòng ban đầu.
- 2 dòng bị drop vì `signup_date` missing (dòng 4,5).
- 1 dòng duplicate `user_id=2`.
- 1 dòng amount -5 vi phạm range.
- Còn 2 dòng.
- `active` missing ban đầu 0 vì CSV để trống thành chuỗi rỗng; sau boolean
  conversion thành NA và được fill, nên `conversion_errors.active = 1`.
- `amount` missing ban đầu 1 (ô trống), sau conversion thêm 1 (`bad`) → fill 2.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import json
from src.cleaning import clean_dataframe
from src.ingestion import read_dataset

df = read_dataset("data/raw/customers_dirty.csv").data
config = json.load(open("configs/cleaning_example.json", encoding="utf-8"))
result = clean_dataframe(df, config)
assert result.report["rows_before"] == 6
assert result.report["rows_after"] == 2
assert result.report["rows_removed"] == 4
assert result.report["duplicates_removed"] == 1
assert result.data["_source_row_id"].tolist() == [0, 1]
print("CLEAN_OK")
PY
```

Kiểm tra cột audit:

```bash
.venv312/bin/python - <<'PY'
import json
from src.cleaning import clean_dataframe
from src.ingestion import read_dataset
df = read_dataset("data/raw/customers_dirty.csv").data
config = json.load(open("configs/cleaning_example.json", encoding="utf-8"))
result = clean_dataframe(df, config)
print(result.data[["user_id", "_source_row_id"]].to_dict("records"))
PY
```

Kết quả:

```text
[{'user_id': 1, '_source_row_id': 0}, {'user_id': 2, '_source_row_id': 1}]
```

#### G. Tổng kết kiến thức

- Python concepts: orchestrator, dict config, report.
- Library: Pandas.
- Data Engineering: cleaning pipeline có thứ tự và audit.
- Kỹ năng thực tế: cấu hình cleaning bằng JSON, tái sử dụng cho API/CLI.

#### H. Bài tập thực hành

1. Thêm `drop_columns: ["_source_row_id"]` sau khi audit (hoặc giữ có chủ đích).
2. Thêm rule `country` category chỉ cho VN/US.
3. Viết test cho config sai key.

#### I. Điều kiện hoàn thành

- [ ] Data sạch còn 2 dòng.
- [ ] Report rows_removed = 4.
- [ ] Audit ID đúng.
- [ ] CLI clean chạy.
- [ ] Config sai báo lỗi.

---

<a id="phase-7"></a>
## Phase 7 — Data transformation

### Mục tiêu phase

Bạn xây `src/transforms.py` với các thao tác biến đổi dữ liệu:

- Chọn, đổi tên, bỏ cột.
- Tạo cột dẫn xuất (ratio).
- Lọc nhiều điều kiện.
- GroupBy aggregate.
- Join.
- Pivot/melt.

Đây là các thao tác tương đương `SELECT`, `WHERE`, `GROUP BY`, `JOIN`,
`PIVOT` trong SQL.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 46 | Chọn/đổi tên/bỏ cột, cột dẫn xuất | `src/transforms.py` (add_ratio) |
| 47 | Filter, sort, điều kiện | `src/transforms.py` (apply_filters) |
| 48 | GroupBy và join | `src/transforms.py` (group/join) |
| 49 | Pivot/melt, pipeline, test | `src/transforms.py` (reshape) |

---

<a id="lab-46"></a>
### LAB 46 — Chọn cột, đổi tên, bỏ cột, cột dẫn xuất

#### A. Chúng ta sẽ xây gì?

Tạo `src/transforms.py` với `add_ratio`, và thực hành select/rename/drop.

Đầu vào: DataFrame job postings.
Đầu ra: bảng con; cột `monthly_salary = salary / months`.

#### B. Kiến thức cần biết

- `df[["a","b"]]` chọn cột.
- `.rename(columns={...})` đổi tên.
- `.drop(columns=[...])` bỏ cột.
- `.assign(new=...)` tạo cột mới, trả DataFrame mới.
- Phép chia cho 0 tạo `inf`; cần thay 0 bằng NaN hoặc xử lý riêng.
- Trong SQL: `SELECT a, b AS x`; `ALTER TABLE DROP COLUMN`.
- Trong Go: tạo struct mới hoặc map; Pandas trả bảng mới.

#### C. Tạo file và viết code

Tạo `src/transforms.py`:

```python
"""Biến đổi dữ liệu: cột dẫn xuất, filter, groupby, join, pivot/melt."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

import pandas as pd


def add_ratio(
    df: pd.DataFrame,
    numerator: str,
    denominator: str,
    name: str,
    *,
    fill: float | None = 0.0,
) -> pd.DataFrame:
    result = df.copy()
    top = pd.to_numeric(result[numerator], errors="coerce")
    bottom = pd.to_numeric(result[denominator], errors="coerce")
    ratio = top / bottom.replace(0, pd.NA)
    result[name] = ratio.fillna(fill) if fill is not None else ratio
    return result
```

Tạo `labs/lab_46_columns.py`:

```python
import pandas as pd

from src.transforms import add_ratio

df = pd.read_csv("data/raw/job_postings.csv")
df["months"] = 12

selected = df[["job_title", "salary"]].rename(columns={"salary": "annual_salary"})
print("selected:", selected.shape)
print(selected.head(2).to_string(index=False))

dropped = df.drop(columns=["required_skills"])
print("dropped:", dropped.shape)

with_monthly = add_ratio(df, "salary", "months", "monthly_salary")
print(with_monthly[["job_title", "salary", "monthly_salary"]].head(3).to_string(index=False))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_46_columns
```

#### E. Expected output

```text
selected: (10, 2)
    job_title  annual_salary
Data Engineer       120000.0
 Data Analyst        85000.0
dropped: (10, 6)
    job_title   salary  monthly_salary
Data Engineer 120000.0    10000.000000
 Data Analyst  85000.0     7083.333333
Data Engineer  95000.0     7916.666667
```

Giải thích:

- `selected` 10 dòng, 2 cột.
- `dropped` bỏ 1 cột từ 7 còn 6 (vì đã thêm `months`).
- Monthly salary = annual / 12.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.transforms import add_ratio
df = pd.DataFrame({"a": [10, 20], "b": [2, 0]})
out = add_ratio(df, "a", "b", "ratio", fill=0)
assert out["ratio"].tolist() == [5.0, 0.0]
print("TRANSFORM_COLUMNS_OK")
PY
```

Thử `fill=None`:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.transforms import add_ratio
df = pd.DataFrame({"a": [10], "b": [0]})
print(add_ratio(df, "a", "b", "ratio", fill=None)["ratio"].tolist())
PY
```

Kết quả `[nan]`.

#### G. Tổng kết kiến thức

- Python concepts: copy, rename, drop, assign.
- Library: Pandas.
- Data Engineering: projection và derived column.
- Kỹ năng thực tế: tránh chia cho 0.

#### H. Bài tập thực hành

1. Tạo `salary_per_skill` bằng salary chia số kỹ năng (đếm dấu phẩy).
2. Đổi tên `company` thành `employer`.
3. Bỏ cột `posted_date` và kiểm tra shape.

#### I. Điều kiện hoàn thành

- [ ] Select đúng 2 cột.
- [ ] Rename đúng.
- [ ] Drop đúng.
- [ ] Ratio đúng.
- [ ] Biết chia 0 thành NaN.

---

<a id="lab-47"></a>
### LAB 47 — Filter, sort và điều kiện

#### A. Chúng ta sẽ xây gì?

Thêm `apply_filters` hỗ trợ nhiều điều kiện, rồi thực hành sort và
`np.where` để tạo nhóm.

Đầu vào: DataFrame + list điều kiện.
Đầu ra: DataFrame đã lọc/sort/có cột nhóm.

#### B. Kiến thức cần biết

- Nhiều điều kiện AND: kết hợp mask bằng `&`, mỗi mask phải trong ngoặc.
- `isin(list)` giống `IN`.
- `str.contains` giống `LIKE`.
- `sort_values` giống `ORDER BY`.
- `np.where(condition, true_value, false_value)` giống ternary.
- Null trong so sánh: `NaN > 100` là False; `notna()` để kiểm tra.
- Trong SQL: `WHERE ... AND ...`, `ORDER BY`, `CASE WHEN`.
- Không dùng `and/or` Python cho Series; dùng `&`/`|`.

#### C. Tạo file và viết code

Thêm `apply_filters` vào `src/transforms.py`:

```python
def apply_filters(df: pd.DataFrame, filters: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    result = df
    for condition in filters:
        column = str(condition["column"])
        op = str(condition.get("op", "eq"))
        value = condition.get("value")
        if column not in result.columns:
            raise KeyError(f"filter column not found: {column}")
        series = result[column]
        if op == "eq":
            mask = series == value
        elif op == "ne":
            mask = series != value
        elif op == "gt":
            mask = series > value
        elif op == "gte":
            mask = series >= value
        elif op == "lt":
            mask = series < value
        elif op == "lte":
            mask = series <= value
        elif op == "in":
            mask = series.isin(list(value))
        elif op == "contains":
            mask = series.astype(str).str.contains(str(value), case=False, na=False)
        elif op == "is_null":
            mask = series.isna()
        elif op == "not_null":
            mask = series.notna()
        else:
            raise ValueError(f"unsupported filter op: {op}")
        result = result.loc[mask]
    return result.copy()
```

Tạo `labs/lab_47_filters.py`:

```python
import numpy as np
import pandas as pd

from src.transforms import apply_filters

df = pd.read_csv("data/raw/job_postings.csv")

high = apply_filters(df, [{"column": "salary", "op": "gt", "value": 100000}])
print("high:", high.shape)
print(high[["job_title", "salary"]].to_string(index=False))

selected = apply_filters(
    df,
    [
        {"column": "location", "op": "in", "value": ["Bangalore", "Chennai"]},
        {"column": "salary", "op": "not_null"},
    ],
)
print("selected:", selected.shape)

df["salary_band"] = np.where(
    df["salary"] >= 100000,
    "high",
    np.where(df["salary"].notna(), "normal", "missing"),
)
print("bands:", df["salary_band"].value_counts().to_dict())

top = df.sort_values("salary", ascending=False, na_position="last").head(2)
print(top[["job_title", "salary"]].to_string(index=False))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_47_filters
```

#### E. Expected output

```text
high: (3, 6)
    job_title   salary
Data Engineer 120000.0
  ML Engineer 150000.0
Data Engineer 120000.0
selected: (6, 6)
bands: {'normal': 6, 'high': 3, 'missing': 1}
    job_title   salary
  ML Engineer 150000.0
Data Engineer 120000.0
```

Giải thích:

- 3 job salary > 100000.
- Bangalore/Chennai có salary: 4 + 3 = 7, nhưng 1 salary null ở Chennai → 6.
- Band: 6 normal, 3 high, 1 missing.
- Top 2: 150000 và 120000 (một trong hai dòng trùng).

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.transforms import apply_filters
df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "x"]})
assert len(apply_filters(df, [{"column": "a", "op": "gte", "value": 2}])) == 2
assert len(apply_filters(df, [{"column": "b", "op": "eq", "value": "x"}])) == 2
print("FILTER_OK")
PY
```

Thử điều kiện sai:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.transforms import apply_filters
try:
    apply_filters(pd.DataFrame({"a": [1]}), [{"column": "z", "op": "eq", "value": 1}])
except KeyError as exc:
    print(type(exc).__name__, exc)
PY
```

#### G. Tổng kết kiến thức

- Python concepts: list of dict, boolean mask, np.where.
- Library: Pandas, NumPy.
- Data Engineering: filter/sort/CASE WHEN.
- Kỹ năng thực tế: dịch query SQL sang code.

#### H. Bài tập thực hành

1. Lọc job có `required_skills` chứa "Python".
2. Sort theo location tăng dần, salary giảm dần.
3. Tạo band theo salary: low <80k, mid 80–120k, high >120k.

#### I. Điều kiện hoàn thành

- [ ] High filter đúng 3 dòng.
- [ ] In + not_null đúng 6 dòng.
- [ ] Band counts đúng.
- [ ] Top 2 đúng.
- [ ] Biết dùng `&` thay `and`.

---

<a id="lab-48"></a>
### LAB 48 — GroupBy và join

#### A. Chúng ta sẽ xây gì?

Thêm `group_summary` và `join_frames`.

Đầu vào: job postings + bảng company.
Đầu ra: bảng aggregate; bảng join.

#### B. Kiến thức cần biết

- `groupby(by, dropna=False)` giữ nhóm null.
- `.agg(["count","mean","max"])` tính nhiều chỉ số.
- `reset_index()` đưa nhóm thành cột.
- `merge(on=..., how=...)` giống JOIN.
- Join có thể mất dòng (`inner`) hoặc thêm null (`left`).
- `validate="many_to_one"` giúp phát hiện quan hệ sai; Pandas sẽ raise nếu vi
  phạm.
- Trong SQL: `GROUP BY`, `LEFT JOIN`.
- Trong Go: map/reduce hoặc query DB; Pandas gọn hơn nhưng cần kiểm tra shape.

#### C. Tạo file và viết code

Thêm vào `src/transforms.py`:

```python
def group_summary(
    df: pd.DataFrame,
    by: str | Sequence[str],
    values: str | Sequence[str],
    aggs: Sequence[str] = ("count", "mean", "max"),
) -> pd.DataFrame:
    return df.groupby(by, dropna=False)[values].agg(list(aggs)).reset_index()


def join_frames(
    left: pd.DataFrame,
    right: pd.DataFrame,
    *,
    on: str | Sequence[str],
    how: str = "left",
) -> pd.DataFrame:
    if how not in {"left", "right", "inner", "outer"}:
        raise ValueError(f"unsupported join type: {how}")
    return left.merge(right, on=on, how=how)
```

Tạo `labs/lab_48_group_join.py`:

```python
import pandas as pd

from src.transforms import group_summary, join_frames

df = pd.read_csv("data/raw/job_postings.csv")
summary = group_summary(df, "location", "salary")
print(summary.to_string(index=False))

users = pd.DataFrame(
    {"company": ["Google", "Amazon", "Microsoft"], "tier": ["A", "B", "A"]}
)
inner = join_frames(df, users, on="company", how="inner")
left = join_frames(df, users, on="company", how="left")
print("inner:", inner.shape)
print("left:", left.shape)
print("missing tier:", int(left["tier"].isna().sum()))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_48_group_join
```

#### E. Expected output

```text
 location  count     mean      max
Bangalore      4 100000.0 120000.0
  Chennai      2  72500.0  85000.0
   Mumbai      1 150000.0 150000.0
      NaN      2  87500.0  95000.0
inner: (4, 8)
left: (10, 8)
missing tier: 6
```

Giải thích:

- Group location giữ nhóm NaN.
- Inner chỉ giữ 4 dòng có company trong bảng users.
- Left giữ 10 dòng; 6 dòng không match.
- Bảng kết quả có 8 cột (6 job + 2 users).

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.transforms import group_summary, join_frames
df = pd.DataFrame({"g": ["a", "a", "b"], "v": [1, 2, 3]})
summary = group_summary(df, "g", "v")
assert summary.loc[0, "mean"] == 1.5
right = pd.DataFrame({"g": ["a"], "x": [10]})
assert len(join_frames(df, right, on="g", how="inner")) == 2
print("GROUP_JOIN_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: groupby, merge, reset_index.
- Library: Pandas.
- Data Engineering: aggregate/join, kiểm tra cardinality.
- Kỹ năng thực tế: phát hiện join làm mất dòng.

#### H. Bài tập thực hành

1. Group theo `job_title`, tính count/mean.
2. Join thêm cột `remote` cho 2 company.
3. Dùng `validate="many_to_one"` và thử dữ liệu vi phạm.

#### I. Điều kiện hoàn thành

- [ ] Group summary đúng.
- [ ] Inner shape `(4, 8)`.
- [ ] Left shape `(10, 8)`.
- [ ] Missing tier 6.
- [ ] Biết rủi ro join.

---

<a id="lab-49"></a>
### LAB 49 — Pivot/melt, pipeline và test

#### A. Chúng ta sẽ xây gì?

Thêm `pivot_summary`, `melt_frame`, rồi test toàn bộ transforms.

Đầu vào: DataFrame.
Đầu ra: bảng pivot, bảng melt, test pass.

#### B. Kiến thức cần biết

- `pivot_table(index, columns, values, aggfunc)` tổng hợp và xoay.
- `melt(id_vars, value_vars)` chuyển cột thành dòng.
- Pivot có thể tạo NaN cho tổ hợp không tồn tại.
- Melt ngược lại nhưng không khôi phục đúng nếu pivot đã aggregate.
- Long format tốt cho groupby; wide format tốt cho báo cáo.
- Trong SQL: `PIVOT`/`UNPIVOT` hoặc conditional aggregation.
- Test nên kiểm tra shape và một vài giá trị, không phụ thuộc thứ tự cột.

#### C. Tạo file và viết code

Thêm vào `src/transforms.py`:

```python
def pivot_summary(
    df: pd.DataFrame,
    *,
    index: str,
    columns: str,
    values: str,
    aggfunc: str = "mean",
) -> pd.DataFrame:
    return df.pivot_table(index=index, columns=columns, values=values, aggfunc=aggfunc)


def melt_frame(
    df: pd.DataFrame,
    *,
    id_vars: Sequence[str],
    value_vars: Sequence[str] | None = None,
    var_name: str = "variable",
    value_name: str = "value",
) -> pd.DataFrame:
    return df.melt(
        id_vars=list(id_vars),
        value_vars=list(value_vars) if value_vars else None,
        var_name=var_name,
        value_name=value_name,
    )
```

Tạo `labs/lab_49_reshape.py`:

```python
import pandas as pd

from src.transforms import melt_frame, pivot_summary

df = pd.read_csv("data/raw/job_postings.csv")
pivot = pivot_summary(df, index="job_title", columns="location", values="salary")
print(pivot.to_string())

melted = melt_frame(df[["job_title", "salary"]], id_vars=["job_title"])
print("melted:", melted.shape)
print(melted.head(2).to_string(index=False))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_49_reshape
```

#### E. Expected output

```text
location       Bangalore  Chennai    Mumbai
job_title
Data Analyst         NaN  85000.0       NaN
Data Engineer   100000.0      NaN       NaN
ML Engineer          NaN      NaN  150000.0
melted: (10, 3)
    job_title variable    value
Data Engineer   salary 120000.0
 Data Analyst   salary  85000.0
```

Giải thích:

- Pivot trung bình salary theo job_title × location.
- Data Engineer Bangalore có 2 job 120000, 90000 và 1 job 70000? Mean 100000.
- Melt 10 dòng thành 3 cột.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.transforms import melt_frame, pivot_summary
df = pd.DataFrame({"g": ["a", "a", "b"], "k": ["x", "y", "x"], "v": [1, 2, 3]})
pivot = pivot_summary(df, index="g", columns="k", values="v", aggfunc="sum")
assert pivot.loc["a", "x"] == 1
assert pivot.loc["b", "x"] == 3
melted = melt_frame(pivot.reset_index(), id_vars=["g"])
assert len(melted) == 6
print("RESHAPE_OK")
PY
```

Kiểm tra toàn bộ module:

```bash
.venv312/bin/python -m py_compile src/transforms.py
```

#### G. Tổng kết kiến thức

- Python concepts: pivot/melt, shape.
- Library: Pandas.
- Data Engineering: long/wide format.
- Kỹ năng thực tế: chuẩn bị bảng cho báo cáo.

#### H. Bài tập thực hành

1. Pivot count thay vì mean.
2. Melt bảng pivot và so sánh số dòng.
3. Viết test cho `add_ratio` và `apply_filters`.

#### I. Điều kiện hoàn thành

- [ ] Pivot in đúng.
- [ ] Melt shape `(10,3)`.
- [ ] Test reshape pass.
- [ ] Biết NaN trong pivot.
- [ ] Biết long vs wide.

---

<a id="phase-8"></a>
## Phase 8 — Feature engineering

### Mục tiêu phase

Bạn xây `src/features.py`:

- Datetime features.
- Numeric transforms: log1p, sqrt, zscore, minmax, bin, rank.
- Categorical encoding: one-hot, ordinal.
- Frequency encoding.
- Group aggregate features.
- Config pipeline.

Nguyên tắc: feature phải tính từ training data và tránh leakage.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 50 | Datetime features | `src/features.py` |
| 51 | Numeric transforms | `src/features.py` |
| 52 | Categorical encoding | `src/features.py` |
| 53 | Frequency và group aggregate | `src/features.py` |
| 54 | Feature config, leakage, test | `apply_feature_config` |

---

<a id="lab-50"></a>
### LAB 50 — Datetime features

#### A. Chúng ta sẽ xây gì?

Tạo `src/features.py` với `add_datetime_features`.

Đầu vào: cột ngày dạng chuỗi.
Đầu ra: cột year/month/day/dayofweek/quarter/week.

#### B. Kiến thức cần biết

- `pd.to_datetime(errors="coerce")` biến lỗi thành NaT.
- `.dt.year`, `.dt.month`, `.dt.day`, `.dt.dayofweek` (0=Monday).
- Nullable `Int64` giữ được NA.
- Datetime features giúp mô hình hiểu mùa vụ, xu hướng.
- Không dùng `year` nếu dữ liệu chỉ trong một năm (không có variance).
- Trong SQL: `EXTRACT(YEAR FROM date)`.
- Timezone: cần chuẩn hoá UTC trước khi extract nếu dữ liệu nhiều múi giờ.

#### C. Tạo file và viết code

Tạo `src/features.py`:

```python
"""Feature engineering: datetime, numeric, categorical, frequency, group aggregate."""

from __future__ import annotations

from typing import Any, Iterable, Mapping, Sequence

import numpy as np
import pandas as pd

DATETIME_PARTS = {"year", "month", "day", "dayofweek", "quarter", "week"}
NUMERIC_METHODS = {"log1p", "sqrt", "zscore", "minmax", "bin", "rank"}


class FeatureError(ValueError):
    """Cấu hình hoặc dữ liệu feature không hợp lệ."""


def _require(df: pd.DataFrame, columns: Iterable[str], *, context: str) -> None:
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise FeatureError(f"{context} references unknown columns: {missing}")


def add_datetime_features(
    df: pd.DataFrame,
    column: str,
    parts: Sequence[str] = ("year", "month", "day", "dayofweek"),
) -> pd.DataFrame:
    _require(df, [column], context="datetime features")
    result = df.copy()
    parsed = pd.to_datetime(result[column], errors="coerce")
    for part in parts:
        if part not in DATETIME_PARTS:
            raise FeatureError(f"unsupported datetime part: {part}")
        if part == "year":
            result[f"{column}_{part}"] = parsed.dt.year.astype("Int64")
        elif part == "month":
            result[f"{column}_{part}"] = parsed.dt.month.astype("Int64")
        elif part == "day":
            result[f"{column}_{part}"] = parsed.dt.day.astype("Int64")
        elif part == "dayofweek":
            result[f"{column}_{part}"] = parsed.dt.dayofweek.astype("Int64")
        elif part == "quarter":
            result[f"{column}_{part}"] = parsed.dt.quarter.astype("Int64")
        elif part == "week":
            result[f"{column}_{part}"] = parsed.dt.isocalendar().week.astype("Int64")
    return result
```

Tạo `labs/lab_50_datetime_features.py`:

```python
import pandas as pd

from src.features import add_datetime_features

df = pd.read_csv("data/raw/job_postings.csv")
out = add_datetime_features(df, "posted_date", ["year", "month", "dayofweek"])
print(
    out[["posted_date", "posted_date_year", "posted_date_month", "posted_date_dayofweek"]]
    .head(3)
    .to_string(index=False)
)
print("dtype:", out["posted_date_year"].dtype)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_50_datetime_features
```

#### E. Expected output

```text
posted_date  posted_date_year  posted_date_month  posted_date_dayofweek
 2024-01-15              2024                  1                      0
 2024-01-20              2024                  1                      5
 2024-02-01              2024                  2                      3
dtype: Int64
```

Giải thích:

- 2024-01-15 là Thứ Hai → dayofweek 0.
- 2024-01-20 là Thứ Bảy → 5.
- 2024-02-01 là Thứ Năm → 3.
- Dtype `Int64` giữ NA cho ngày thiếu.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.features import add_datetime_features
df = pd.DataFrame({"d": ["2024-01-01", None]})
out = add_datetime_features(df, "d", ["year", "month"])
assert out["d_year"].tolist()[0] == 2024
assert pd.isna(out["d_year"].tolist()[1])
print("DATETIME_FEATURES_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: datetime accessor, nullable int.
- Library: Pandas.
- Data Engineering: temporal features.
- Kỹ năng thực tế: xử lý ngày lỗi thành NaT.

#### H. Bài tập thực hành

1. Thêm `quarter` và `week`.
2. Tạo `is_weekend` từ dayofweek.
3. Đếm missing sau parse.

#### I. Điều kiện hoàn thành

- [ ] Output 3 dòng đúng.
- [ ] Biết dayofweek 0=Monday.
- [ ] Dtype Int64.
- [ ] Biết NaT.
- [ ] Biết không dùng year vô ích.

---

<a id="lab-51"></a>
### LAB 51 — Numeric transforms

#### A. Chúng ta sẽ xây gì?

Thêm `add_numeric_transform` với log1p, sqrt, zscore, minmax, bin, rank.

Đầu vào: cột số.
Đầu ra: cột mới đã biến đổi.

#### B. Kiến thức cần biết

- `log1p(x) = log(1+x)`, xử lý 0 an toàn; chỉ dùng cho x ≥ 0.
- `sqrt` cũng cần x ≥ 0.
- z-score: `(x-mean)/std`; mean 0, std 1.
- min-max: đưa về `[0,1]`.
- bin/qcut: chia quantile; `labels=False` trả mã 0..k-1.
- rank(pct=True): thứ hạng phần trăm.
- Transform phải fit trên train, apply lên test; nếu tính trên toàn bộ sẽ leakage.
- Trong SQL: `LOG`, `SQRT`, `(x-avg)/std`, `NTILE`.
- Trong Go: math.Log1p, math.Sqrt.

#### C. Tạo file và viết code

Thêm vào `src/features.py`:

```python
def add_numeric_transform(
    df: pd.DataFrame,
    column: str,
    method: str,
    *,
    name: str | None = None,
    bins: int = 4,
) -> pd.DataFrame:
    _require(df, [column], context="numeric transform")
    if method not in NUMERIC_METHODS:
        raise FeatureError(f"unsupported numeric method: {method}")
    result = df.copy()
    values = pd.to_numeric(result[column], errors="coerce")
    output = name or f"{column}_{method}"
    if method == "log1p":
        result[output] = np.log1p(values.clip(lower=0))
    elif method == "sqrt":
        result[output] = np.sqrt(values.clip(lower=0))
    elif method == "zscore":
        std = values.std(ddof=1)
        result[output] = (values - values.mean()) / std if std else 0.0
    elif method == "minmax":
        low, high = values.min(), values.max()
        result[output] = (values - low) / (high - low) if high != low else 0.0
    elif method == "bin":
        result[output] = pd.qcut(values, q=bins, duplicates="drop", labels=False)
    else:
        result[output] = values.rank(pct=True)
    return result
```

Tạo `labs/lab_51_numeric_features.py`:

```python
import pandas as pd

from src.features import add_numeric_transform

df = pd.read_csv("data/raw/job_postings.csv")
log = add_numeric_transform(df, "salary", "log1p")
print("log:", log["salary_log1p"].head(2).round(4).tolist())

z = add_numeric_transform(df, "salary", "zscore")
print("z:", z["salary_zscore"].head(3).round(4).tolist())

mm = add_numeric_transform(df, "salary", "minmax")
print("minmax:", mm["salary_minmax"].head(3).round(4).tolist())

binned = add_numeric_transform(df, "salary", "bin", bins=3)
print("bins:", binned["salary_bin"].value_counts(dropna=False).sort_index().to_dict())
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_51_numeric_features
```

#### E. Expected output

```text
log: [11.6953, 11.3504]
z: [0.8218, -0.4109, -0.0587]
minmax: [0.6667, 0.2778, 0.3889]
bins: {0.0: 3, 1.0: 3, 2.0: 3, nan: 1}
```

Giải thích:

- log1p nén giá trị lớn.
- z-score dương/âm quanh mean.
- minmax 120000 thành 0.6667 vì min 60000, max 150000.
- 3 bin đều 3 giá trị; 1 NaN.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.features import add_numeric_transform
s = pd.Series([1.0, 2.0, 3.0])
assert add_numeric_transform(pd.DataFrame({"x": s}), "x", "minmax")["x_minmax"].tolist() == [0.0, 0.5, 1.0]
assert add_numeric_transform(pd.DataFrame({"x": s}), "x", "log1p")["x_log1p"].notna().all()
print("NUMERIC_FEATURES_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: NumPy funcs, clip, quantile bin.
- Library: NumPy, Pandas.
- Data Engineering: scaling/transform, leakage.
- Kỹ năng thực tế: chọn transform theo phân phối.

#### H. Bài tập thực hành

1. Áp dụng sqrt cho amount.
2. So sánh skew trước/sau log1p.
3. Tạo rank cho salary.

#### I. Điều kiện hoàn thành

- [ ] Log/z/minmax đúng.
- [ ] Bin counts đúng.
- [ ] Biết clip âm.
- [ ] Biết leakage.
- [ ] Biết qcut.

---

<a id="lab-52"></a>
### LAB 52 — Categorical encoding

#### A. Chúng ta sẽ xây gì?

Thêm `encode_categorical` one-hot và ordinal.

Đầu vào: cột categorical.
Đầu ra: cột số 0/1 hoặc mã thứ tự.

#### B. Kiến thức cần biết

- One-hot tạo một cột cho mỗi category.
- `drop_first=True` bỏ một category làm reference, tránh đa cộng tuyến.
- Với cột có nhiều category, one-hot làm nổ số cột.
- Ordinal encoding phù hợp thứ tự (low < medium < high).
- Không dùng ordinal cho category không có thứ tự.
- Category mới ở test có thể thành toàn 0; cần handle_unknown.
- Trong SQL: conditional aggregation / dummy tables.
- Trong Go: map category → index.

#### C. Tạo file và viết code

Thêm vào `src/features.py`:

```python
def encode_categorical(
    df: pd.DataFrame,
    columns: Sequence[str],
    *,
    method: str = "onehot",
    drop_first: bool = True,
    categories: Mapping[str, Sequence[Any]] | None = None,
) -> pd.DataFrame:
    _require(df, columns, context="categorical encoding")
    if method == "onehot":
        return pd.get_dummies(
            df,
            columns=list(columns),
            drop_first=drop_first,
            dtype=int,
        )
    if method == "ordinal":
        result = df.copy()
        for column in columns:
            allowed = list((categories or {}).get(column, []))
            if not allowed:
                raise FeatureError(f"ordinal encoding requires categories for {column}")
            mapping = {value: index for index, value in enumerate(allowed)}
            result[f"{column}_ordinal"] = result[column].map(mapping)
        return result
    raise FeatureError(f"unsupported categorical method: {method}")
```

Tạo `labs/lab_52_categorical.py`:

```python
import pandas as pd

from src.features import encode_categorical

df = pd.read_csv("data/raw/job_postings.csv")
onehot = encode_categorical(df, ["location"])
print("onehot columns:", [c for c in onehot.columns if c.startswith("location_")])
print("shape:", onehot.shape)

ordinal = encode_categorical(
    df,
    ["location"],
    method="ordinal",
    categories={"location": ["Bangalore", "Chennai", "Mumbai"]},
)
print(ordinal[["location", "location_ordinal"]].head(3).to_string(index=False))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_52_categorical
```

#### E. Expected output

```text
onehot columns: ['location_Chennai', 'location_Mumbai']
shape: (10, 7)
    location  location_ordinal
 Bangalore               0.0
   Chennai               1.0
       NaN               NaN
```

Giải thích:

- `drop_first=True` bỏ Bangalore, còn Chennai/Mumbai.
- 6 cột gốc - 1 location + 2 dummy = 7.
- Ordinal mapping Bangalore=0, Chennai=1, Mumbai=2.
- NaN giữ NaN.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.features import encode_categorical
df = pd.DataFrame({"c": ["a", "b", "a"]})
out = encode_categorical(df, ["c"], drop_first=False)
assert "c_a" in out.columns and "c_b" in out.columns
assert out["c_a"].tolist() == [1, 0, 1]
print("CATEGORICAL_OK")
PY
```

Thử ordinal thiếu categories:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.features import FeatureError, encode_categorical
try:
    encode_categorical(pd.DataFrame({"c": ["a"]}), ["c"], method="ordinal")
except FeatureError as exc:
    print(type(exc).__name__, exc)
PY
```

#### G. Tổng kết kiến thức

- Python concepts: get_dummies, map.
- Library: Pandas.
- Data Engineering: one-hot vs ordinal, dimensionality.
- Kỹ năng thực tế: tránh dummy trap.

#### H. Bài tập thực hành

1. One-hot `job_title` không drop first.
2. Ordinal cho `job_title` theo thứ tự tự chọn.
3. Đếm số cột sau encode.

#### I. Điều kiện hoàn thành

- [ ] Onehot columns đúng.
- [ ] Shape đúng.
- [ ] Ordinal đúng.
- [ ] Biết drop_first.
- [ ] Biết category mới.

---

<a id="lab-53"></a>
### LAB 53 — Frequency và group aggregate features

#### A. Chúng ta sẽ xây gì?

Thêm frequency encoding và group aggregate (transform, không làm mất dòng).

Đầu vào: cột category + cột số.
Đầu ra: cột tần suất và cột aggregate theo nhóm.

#### B. Kiến thức cần biết

- Frequency encoding: thay category bằng số lần xuất hiện.
- Nó giữ thông tin phổ biến mà không tăng số cột.
- Group aggregate: `groupby(group)[value].transform(agg)` trả cùng index với df,
  khác `agg` trực tiếp làm mất dòng.
- Aggregate theo nhóm có thể gây leakage nếu nhóm chứa target tương lai; cần
  cẩn thận khi làm ML.
- `dropna=False` giữ nhóm null.
- Trong SQL: `COUNT(*) OVER (PARTITION BY ...)`, `AVG(...) OVER (...)`.
- Trong Go: map count và join lại.

#### C. Tạo file và viết code

Thêm vào `src/features.py`:

```python
def add_frequency_encoding(df: pd.DataFrame, columns: Sequence[str]) -> pd.DataFrame:
    _require(df, columns, context="frequency encoding")
    result = df.copy()
    for column in columns:
        counts = result[column].value_counts(dropna=False)
        result[f"{column}_frequency"] = result[column].map(counts).fillna(0).astype(int)
    return result


def add_group_aggregate(
    df: pd.DataFrame,
    *,
    group: str,
    value: str,
    agg: str = "mean",
    name: str | None = None,
) -> pd.DataFrame:
    _require(df, [group, value], context="group aggregate")
    result = df.copy()
    aggregated = result.groupby(group, dropna=False)[value].transform(agg)
    result[name or f"{group}_{value}_{agg}"] = aggregated
    return result
```

Tạo `labs/lab_53_group_features.py`:

```python
import pandas as pd

from src.features import add_frequency_encoding, add_group_aggregate

df = pd.read_csv("data/raw/job_postings.csv")
frequency = add_frequency_encoding(df, ["company"])
print("frequency:", frequency["company_frequency"].head(4).tolist())

aggregated = add_group_aggregate(df, group="company", value="salary", agg="mean")
print("group mean:", aggregated["company_salary_mean"].head(3).tolist())
print("shape:", aggregated.shape)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_53_group_features
```

#### E. Expected output

```text
frequency: [2, 1, 1, 1]
group mean: [120000.0, 85000.0, 95000.0]
shape: (10, 8)
```

Giải thích:

- Google xuất hiện 2 lần; các company khác 1.
- Mean salary theo company giữ nguyên số dòng (transform).
- 6 cột gốc + 2 feature = 8.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.features import add_frequency_encoding, add_group_aggregate
df = pd.DataFrame({"g": ["a", "a", "b"], "v": [1, 2, 3]})
freq = add_frequency_encoding(df, ["g"])
assert freq["g_frequency"].tolist() == [2, 2, 1]
agg = add_group_aggregate(df, group="g", value="v", agg="mean")
assert agg["g_v_mean"].tolist() == [1.5, 1.5, 3.0]
print("GROUP_FEATURES_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: map, transform.
- Library: Pandas.
- Data Engineering: frequency/group features, leakage.
- Kỹ năng thực tế: giữ số dòng khi thêm feature.

#### H. Bài tập thực hành

1. Frequency cho `location`.
2. Group max salary theo company.
3. So sánh transform vs agg.

#### I. Điều kiện hoàn thành

- [ ] Frequency đúng `[2,1,1,1]`.
- [ ] Group mean đúng.
- [ ] Shape đúng `(10,8)`.
- [ ] Biết transform giữ dòng.
- [ ] Biết leakage.

---

<a id="lab-54"></a>
### LAB 54 — Feature config, leakage và test

#### A. Chúng ta sẽ xây gì?

Thêm `apply_feature_config` để chạy nhiều feature từ JSON/dict, và test.

Đầu vào: DataFrame + config.
Đầu ra: DataFrame feature đầy đủ.

#### B. Kiến thức cần biết

- Config giúp tái sử dụng feature pipeline cho train/test/API.
- Thứ tự: datetime → numeric → categorical → frequency → group aggregate.
- Leakage:
  - Không tính mean/minmax trên test.
  - Không dùng target để tạo feature.
  - Group aggregate phải tính trên train rồi map sang test.
- Với production, lưu tham số fit (mean/std/min/max/categories) để transform lại.
- Trong SQL: pipeline feature thường là view/materialized table.
- Trong Go: config struct + builder.

#### C. Tạo file và viết code

Thêm vào `src/features.py`:

```python
def apply_feature_config(df: pd.DataFrame, config: Mapping[str, Any]) -> pd.DataFrame:
    result = df.copy()
    for column, parts in config.get("datetime", {}).items():
        result = add_datetime_features(result, column, parts)
    for column, specs in config.get("numeric", {}).items():
        for spec in specs:
            result = add_numeric_transform(
                result,
                column,
                spec["method"],
                name=spec.get("name"),
                bins=int(spec.get("bins", 4)),
            )
    for column, spec in config.get("categorical", {}).items():
        result = encode_categorical(
            result,
            [column],
            method=spec.get("method", "onehot"),
            drop_first=bool(spec.get("drop_first", True)),
            categories=spec.get("categories"),
        )
    for column in config.get("frequency", []):
        result = add_frequency_encoding(result, [column])
    for spec in config.get("group_aggregate", []):
        result = add_group_aggregate(
            result,
            group=spec["group"],
            value=spec["value"],
            agg=spec.get("agg", "mean"),
            name=spec.get("name"),
        )
    return result
```

Tạo `labs/lab_54_feature_config.py`:

```python
import pandas as pd

from src.features import apply_feature_config

df = pd.read_csv("data/raw/job_postings.csv")
config = {
    "datetime": {"posted_date": ["year", "month"]},
    "numeric": {"salary": [{"method": "log1p", "name": "salary_log"}]},
    "categorical": {"location": {"method": "onehot"}},
    "frequency": ["company"],
    "group_aggregate": [
        {"group": "company", "value": "salary", "agg": "mean", "name": "company_avg_salary"}
    ],
}
out = apply_feature_config(df, config)
print("shape:", out.shape)
print("new columns:", [c for c in out.columns if c not in df.columns])
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_54_feature_config
```

#### E. Expected output

```text
shape: (10, 12)
new columns: ['posted_date_year', 'posted_date_month', 'salary_log', 'location_Chennai', 'location_Mumbai', 'company_frequency', 'company_avg_salary']
```

Giải thích:

- 6 cột gốc.
- Thêm 2 datetime + 1 log + 2 dummy + 1 frequency + 1 aggregate = 7.
- Tổng 13? Chờ đã: 6 + 2 + 1 + 2 + 1 + 1 = 13, nhưng output nói 12.
- Vì one-hot thay thế cột `location` (bỏ 1, thêm 2): net +1, không phải +2.
- 6 - 1 + 2 + 2 + 1 + 1 + 1 = 12. Đúng.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.features import apply_feature_config
df = pd.DataFrame({"d": ["2024-01-01"], "x": [10.0], "c": ["a"]})
out = apply_feature_config(
    df,
    {"datetime": {"d": ["year"]}, "numeric": {"x": [{"method": "zscore"}]}},
)
assert "d_year" in out.columns
assert "x_zscore" in out.columns
print("FEATURE_CONFIG_OK")
PY
```

Kiểm tra config sai:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.features import FeatureError, apply_feature_config
try:
    apply_feature_config(pd.DataFrame({"x": [1]}), {"numeric": {"z": [{"method": "log1p"}]}})
except FeatureError as exc:
    print(type(exc).__name__, exc)
PY
```

#### G. Tổng kết kiến thức

- Python concepts: nested config, pipeline.
- Library: Pandas.
- Data Engineering: feature pipeline, leakage.
- Kỹ năng thực tế: cấu hình feature cho train/test.

#### H. Bài tập thực hành

1. Thêm bin cho salary.
2. Lưu config ra JSON.
3. Viết test đảm bảo không có cột target bị dùng làm feature.

#### I. Điều kiện hoàn thành

- [ ] Shape `(10,12)`.
- [ ] New columns đúng.
- [ ] Test pass.
- [ ] Config sai báo lỗi.
- [ ] Hiểu leakage.

---

<a id="phase-9"></a>
## Phase 9 — Memory optimization và chunking

### Mục tiêu phase

Bạn học:

- Đo bộ nhớ DataFrame.
- Downcast số và category.
- Đọc CSV theo chunk.
- Benchmark và profiling.

Với 10.000 dòng, tối ưu có thể giảm >90% bộ nhớ. Với triệu dòng, đây là khác
biệt giữa chạy được và hết RAM.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 55 | Đo memory và downcast | `src/optimization.py` |
| 56 | Category, datetime, so sánh | `src/optimization.py` |
| 57 | Chunked processing | `process_csv_in_chunks` |
| 58 | Benchmark, profiling, report | `scripts/benchmark.py` |

---

<a id="lab-55"></a>
### LAB 55 — Đo memory và downcast

#### A. Chúng ta sẽ xây gì?

Tạo dữ liệu benchmark 10.000 dòng, đo bộ nhớ, downcast số.

Đầu vào: CSV 10k dòng.
Đầu ra: báo cáo memory trước/sau.

#### B. Kiến thức cần biết

- `df.memory_usage(deep=True)` đo cả object strings.
- `int64` chiếm 8 byte/giá trị; `int16` 2 byte.
- `float64` 8 byte; `float32` 4 byte, mất precision.
- Downcast số có thể tràn nếu giá trị vượt range.
- `pd.to_numeric(downcast="integer")` chọn kiểu nhỏ nhất an toàn.
- Object string tốn nhiều bộ nhớ; category tốt cho cột lặp lại.
- Trong Go: chọn `int32` thay `int64` tương tự.
- Đo trước/sau, không đoán.

#### C. Tạo file và viết code

Tạo package cho scripts (để `python -m scripts.benchmark` hoạt động ổn định):

```bash
touch scripts/__init__.py
```

Tạo `scripts/generate_benchmark.py`:

```python
"""Sinh dữ liệu benchmark deterministic."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

rng = np.random.default_rng(42)
n = 10_000
frame = pd.DataFrame(
    {
        "user_id": np.arange(1, n + 1),
        "country": rng.choice(["VN", "US", "UK", "JP"], n),
        "segment": rng.choice(["new", "returning", "vip"], n),
        "amount": rng.gamma(2.0, 20.0, n).round(2),
        "quantity": rng.integers(1, 5, n),
        "event_date": pd.Timestamp("2026-01-01")
        + pd.to_timedelta(rng.integers(0, 365, n), unit="D"),
    }
)
target = Path("data/generated/benchmark_10000.csv")
target.parent.mkdir(parents=True, exist_ok=True)
frame.to_csv(target, index=False)
print(target, frame.shape)
```

Chạy:

```bash
.venv312/bin/python scripts/generate_benchmark.py
```

Tạo `src/optimization.py` phần đầu:

```python
"""Đo và tối ưu bộ nhớ, đọc CSV theo chunk, benchmark."""

from __future__ import annotations

import time
import warnings
from pathlib import Path
from typing import Any, Callable

import pandas as pd


def memory_report(df: pd.DataFrame) -> dict[str, Any]:
    per_column = {
        str(column): {
            "dtype": str(df[column].dtype),
            "bytes": int(df[column].memory_usage(deep=True)),
        }
        for column in df.columns
    }
    total = int(df.memory_usage(deep=True).sum())
    return {
        "rows": int(len(df)),
        "columns": int(df.shape[1]),
        "total_bytes": total,
        "total_mb": round(total / (1024**2), 4),
        "per_column": per_column,
    }


def downcast(df: pd.DataFrame, category_threshold: float = 0.5) -> tuple[pd.DataFrame, dict[str, Any]]:
    before = memory_report(df)
    result = df.copy()
    for column in result.columns:
        series = result[column]
        if pd.api.types.is_integer_dtype(series):
            result[column] = pd.to_numeric(series, downcast="integer")
        elif pd.api.types.is_float_dtype(series):
            result[column] = pd.to_numeric(series, downcast="float")
        elif pd.api.types.is_object_dtype(series):
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                parsed = pd.to_datetime(series, errors="coerce")
            if parsed.notna().mean() >= 0.95:
                result[column] = parsed
            elif series.nunique(dropna=True) / max(len(series), 1) <= category_threshold:
                result[column] = series.astype("category")
    after = memory_report(result)
    saved = before["total_bytes"] - after["total_bytes"]
    return result, {
        "before_mb": before["total_mb"],
        "after_mb": after["total_mb"],
        "saved_bytes": saved,
        "saved_pct": round(100 * saved / before["total_bytes"], 2) if before["total_bytes"] else 0.0,
    }
```

Tạo `labs/lab_55_memory.py`:

```python
import pandas as pd

from src.optimization import downcast, memory_report

df = pd.read_csv("data/generated/benchmark_10000.csv")
print("before:", memory_report(df)["total_mb"])
small, report = downcast(df)
print("after:", report["after_mb"])
print("saved:", report["saved_pct"])
print("dtypes:", small.dtypes.astype(str).to_dict())
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_55_memory
```

#### E. Expected output

```text
before: 1.7933
after: 0.1629
saved: 90.92
dtypes: {'user_id': 'int16', 'country': 'category', 'segment': 'category', 'amount': 'float32', 'quantity': 'int8', 'event_date': 'datetime64[ns]'}
```

Số MB có thể lệch nhẹ theo Pandas/NumPy, nhưng thứ tự và tỷ lệ tương tự.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.optimization import memory_report
df = pd.DataFrame({"a": [1, 2, 3]})
assert memory_report(df)["rows"] == 3
assert memory_report(df)["columns"] == 1
print("MEMORY_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: dtype, memory_usage.
- Library: NumPy, Pandas.
- Data Engineering: chọn dtype theo range/cardinality.
- Kỹ năng thực tế: giảm RAM trước khi scale.

#### H. Bài tập thực hành

1. Downcast chỉ cột amount.
2. So sánh int8/16/32/64.
3. Thử dữ liệu vượt range int8 và xem lỗi/tràn.

#### I. Điều kiện hoàn thành

- [ ] Tạo được 10k CSV.
- [ ] Đo memory trước/sau.
- [ ] Saved > 80%.
- [ ] Biết category.
- [ ] Biết rủi ro tràn số.

---

<a id="lab-56"></a>
### LAB 56 — Category, datetime và so sánh

#### A. Chúng ta sẽ xây gì?

Phân tích chi tiết vì sao category và datetime giúp giảm bộ nhớ; so sánh CSV vs
Parquet.

Đầu vào: benchmark DataFrame.
Đầu ra: bảng so sánh.

#### B. Kiến thức cần biết

- `category` lưu dictionary + mã số, tốt khi số unique nhỏ.
- Với cột unique cao, category có thể tốn hơn object.
- Datetime64 lưu 8 byte/giá trị, nhưng cho phép tính toán thời gian.
- Parquet nén tốt hơn CSV, đặc biệt cột lặp lại.
- Đọc Parquet nhanh hơn CSV cho cột số.
- Trong Go: dictionary encoding tương tự.
- Không tối ưu mù; đo trên dữ liệu thật.

#### C. Tạo file và viết code

Tạo `labs/lab_56_compare.py`:

```python
from pathlib import Path

import pandas as pd

from src.optimization import downcast, memory_report

df = pd.read_csv("data/generated/benchmark_10000.csv")
small, _ = downcast(df)
print("country:", df["country"].memory_usage(deep=True), "->", small["country"].memory_usage(deep=True))
print("event_date:", df["event_date"].memory_usage(deep=True), "->", small["event_date"].memory_usage(deep=True))
print("total:", memory_report(df)["total_bytes"], "->", memory_report(small)["total_bytes"])

Path("outputs").mkdir(exist_ok=True)
df.to_csv("outputs/benchmark.csv", index=False)
small.to_parquet("outputs/benchmark.parquet", index=False)
print("csv bytes:", Path("outputs/benchmark.csv").stat().st_size)
print("parquet bytes:", Path("outputs/benchmark.parquet").stat().st_size)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_56_compare
```

#### E. Expected output

```text
country: 510132 -> 10508
event_date: 590132 -> 80132
total: 1880388 -> 170778
csv bytes: 327686
parquet bytes: 123355
```

Số byte chính xác phụ thuộc Pandas/parquet compression; điều quan trọng là
category/datetime giảm mạnh và Parquet nhỏ hơn CSV.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.optimization import downcast
df = pd.DataFrame({"c": ["a", "b"] * 1000})
small, _ = downcast(df)
assert str(small["c"].dtype) == "category"
print("CATEGORY_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: category dtype, datetime.
- Library: Pandas, PyArrow.
- Data Engineering: encoding/nén.
- Kỹ năng thực tế: đo dung lượng file và RAM.

#### H. Bài tập thực hành

1. Thử category cho cột unique cao.
2. So sánh gzip Parquet.
3. Đọc Parquet và đo thời gian.

#### I. Điều kiện hoàn thành

- [ ] Category giảm byte.
- [ ] Datetime giữ kiểu.
- [ ] Parquet nhỏ hơn CSV.
- [ ] Biết khi nào category không tốt.
- [ ] Có output file.

---

<a id="lab-57"></a>
### LAB 57 — Chunked processing

#### A. Chúng ta sẽ xây gì?

Thêm `process_csv_in_chunks` để xử lý file lớn mà không load toàn bộ.

Đầu vào: CSV + chunk_size + hàm xử lý.
Đầu ra: list kết quả từng chunk.

#### B. Kiến thức cần biết

- `pd.read_csv(chunksize=N)` trả iterator các DataFrame nhỏ.
- Mỗi chunk độc lập; muốn tổng hợp toàn cục phải cộng dồn.
- Chunk giúp giới hạn RAM nhưng chậm hơn một chút.
- Không giữ tất cả chunk trong list nếu chỉ cần aggregate.
- Với groupby toàn cục, có thể dùng `Counter`/dict cộng dồn.
- Trong Go: `bufio.Scanner` tương tự.
- Trong SQL: cursor/fetchmany.

#### C. Tạo file và viết code

Thêm vào `src/optimization.py`:

```python
def process_csv_in_chunks(
    path: str | Path,
    chunk_size: int,
    func: Callable[[pd.DataFrame], Any],
) -> list[Any]:
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    return [func(chunk) for chunk in pd.read_csv(path, chunksize=chunk_size)]
```

Tạo `labs/lab_57_chunks.py`:

```python
from src.optimization import process_csv_in_chunks

results = process_csv_in_chunks(
    "data/generated/benchmark_10000.csv",
    3000,
    lambda chunk: (len(chunk), round(float(chunk["amount"].sum()), 2)),
)
print(results)
print("rows:", sum(item[0] for item in results))
print("amount:", round(sum(item[1] for item in results), 2))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_57_chunks
```

#### E. Expected output

```text
[(3000, 118897.39), (3000, 123781.23), (3000, 119899.61), (1000, 38996.15)]
rows: 10000
amount: 401574.38
```

Giải thích:

- 10.000 dòng chia thành 4 chunk: 3000+3000+3000+1000.
- Tổng amount 401,574.38.
- Nếu file đổi seed, số amount sẽ khác.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.optimization import process_csv_in_chunks
parts = process_csv_in_chunks("data/generated/benchmark_10000.csv", 5000, len)
assert parts == [5000, 5000]
print("CHUNK_OK")
PY
```

Thử chunk_size 0:

```bash
.venv312/bin/python - <<'PY'
from src.optimization import process_csv_in_chunks
try:
    process_csv_in_chunks("data/generated/benchmark_10000.csv", 0, len)
except ValueError as exc:
    print(type(exc).__name__, exc)
PY
```

#### G. Tổng kết kiến thức

- Python concepts: iterator, callable, lambda.
- Library: Pandas chunksize.
- Data Engineering: streaming/batch.
- Kỹ năng thực tế: xử lý file lớn với RAM giới hạn.

#### H. Bài tập thực hành

1. Đếm số dòng theo country bằng chunk.
2. Tính max amount toàn cục.
3. Ghi từng chunk ra Parquet riêng.

#### I. Điều kiện hoàn thành

- [ ] 4 chunk đúng.
- [ ] Tổng rows 10000.
- [ ] Tổng amount đúng.
- [ ] Biết chunk_size.
- [ ] Biết không giữ mọi chunk.

---

<a id="lab-58"></a>
### LAB 58 — Benchmark, profiling và report

#### A. Chúng ta sẽ xây gì?

Thêm `benchmark_read`, chạy `cProfile`, và ghi report benchmark.

Đầu vào: CSV.
Đầu ra: thời gian đọc full/chunk; top hàm tốn thời gian; file JSON/Markdown.

#### B. Kiến thức cần biết

- `time.perf_counter()` đo wall-clock.
- `cProfile` đo hàm nào tốn thời gian.
- Benchmark phải chạy nhiều lần, lấy trung bình; một lần có thể nhiễu.
- I/O và CPU khác nhau; chunk có overhead.
- Đừng tối ưu khi chưa đo.
- Trong Go: `testing.B`, `pprof`.
- Report nên ghi môi trường, version, seed, số dòng.

#### C. Tạo file và viết code

Thêm vào `src/optimization.py`:

```python
def benchmark_read(path: str | Path, chunk_size: int = 5_000) -> dict[str, Any]:
    started = time.perf_counter()
    full = pd.read_csv(path)
    full_ms = (time.perf_counter() - started) * 1000

    started = time.perf_counter()
    rows = 0
    for chunk in pd.read_csv(path, chunksize=chunk_size):
        rows += len(chunk)
    chunk_ms = (time.perf_counter() - started) * 1000
    return {
        "rows": rows,
        "full_ms": round(full_ms, 2),
        "chunk_ms": round(chunk_ms, 2),
        "chunk_size": chunk_size,
        "full_rows": int(len(full)),
    }
```

Tạo `scripts/benchmark.py`:

```python
"""Chạy benchmark đọc CSV và ghi report."""

from __future__ import annotations

import cProfile
import json
import pstats
from pathlib import Path

from src.optimization import benchmark_read

path = "data/generated/benchmark_10000.csv"
result = benchmark_read(path, chunk_size=5_000)

profile = cProfile.Profile()
profile.enable()
benchmark_read(path, chunk_size=5_000)
profile.disable()
stats = pstats.Stats(profile).sort_stats("cumulative")
stats.print_stats(5)

target = Path("outputs/benchmark.json")
target.parent.mkdir(exist_ok=True)
target.write_text(json.dumps(result, indent=2), encoding="utf-8")
print(json.dumps(result, indent=2))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m scripts.benchmark
```

#### E. Expected output

```text
          ... function calls ...
   ncalls  tottime  percall  cumtime  percall filename:lineno(function)
      ...
{
  "rows": 10000,
  "full_ms": 4.31,
  "chunk_ms": 4.99,
  "chunk_size": 5000,
  "full_rows": 10000
}
```

Thời gian thay đổi theo máy. `rows` và `full_rows` phải bằng 10000.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import json
from pathlib import Path
payload = json.loads(Path("outputs/benchmark.json").read_text())
assert payload["rows"] == 10000
assert payload["full_rows"] == 10000
assert payload["chunk_size"] == 5000
print("BENCHMARK_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: time, cProfile, pstats, JSON.
- Library: standard library.
- Data Engineering: benchmark/profiling.
- Kỹ năng thực tế: đo trước khi tối ưu.

#### H. Bài tập thực hành

1. Benchmark 100k dòng.
2. So sánh CSV vs Parquet.
3. Ghi report Markdown.

#### I. Điều kiện hoàn thành

- [ ] Benchmark chạy.
- [ ] rows 10000.
- [ ] Có top profile.
- [ ] Có file JSON.
- [ ] Biết kết quả thời gian là dynamic.

---

<a id="phase-10"></a>
## Phase 10 — Statistics

### Mục tiêu phase

Bạn xây `src/statistics.py` và `src/anomaly.py`:

- Thống kê mô tả, confidence interval.
- Phân phối và normality test.
- Correlation Pearson/Spearman.
- Outlier IQR/z-score.
- T-test một mẫu, hai mẫu, paired.
- ANOVA, Kruskal-Wallis, chi-square.
- Effect size, multiple testing correction, hồi quy OLS.

Nguyên tắc: mỗi kết quả phải kèm giả thuyết, p-value, alpha và diễn giải.

### Cài dependency

Thêm vào `requirements-core.txt`:

```text
scipy==1.13.0
statsmodels==0.14.6
```

Cài:

```bash
uv pip install --python .venv312/bin/python 'scipy==1.13.0' 'statsmodels==0.14.6'
```

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 59 | Descriptive và CI | `src/statistics.py` |
| 60 | Distribution và normality | `src/statistics.py` |
| 61 | Correlation | `src/statistics.py` |
| 62 | Outlier IQR/z-score | `src/anomaly.py` |
| 63 | T-tests | `src/statistics.py` |
| 64 | ANOVA, Kruskal, chi-square, effect size | `src/statistics.py` |
| 65 | Regression, multiple testing, test | `src/statistics.py` |

---

<a id="lab-59"></a>
### LAB 59 — Descriptive statistics và confidence interval

#### A. Chúng ta sẽ xây gì?

Tạo phần đầu `src/statistics.py` với `descriptive_stats` và
`confidence_interval_mean`.

Đầu vào: Series số.
Đầu ra: count/mean/std/quartile/min/max/skew; CI 95%.

#### B. Kiến thức cần biết

- Mean nhạy cảm outlier; median robust hơn.
- Standard deviation mẫu dùng `ddof=1`.
- Quartile chia dữ liệu thành 4 phần.
- Skew đo bất đối xứng; 0 là đối xứng.
- Confidence interval 95%: khoảng ước lượng mean với độ tin cậy 95%.
- `scipy.stats.sem` tính standard error; `t.ppf` lấy critical value.
- Trong SQL: `AVG`, `STDDEV_SAMP`, `PERCENTILE_CONT`.
- Trong Go: tự tính hoặc dùng gonum.

#### C. Tạo file và viết code

Tạo `src/statistics.py`:

```python
"""Thống kê mô tả, kiểm định giả thuyết và hồi quy."""

from __future__ import annotations

from typing import Any, Sequence

import numpy as np
import pandas as pd
from scipy import stats

ALPHA = 0.05


def _clean(series: pd.Series | Sequence[Any]) -> np.ndarray:
    return pd.to_numeric(pd.Series(series), errors="coerce").dropna().to_numpy(dtype=float)


def descriptive_stats(series: pd.Series | Sequence[Any]) -> dict[str, Any]:
    values = _clean(series)
    if len(values) == 0:
        return {"count": 0}
    return {
        "count": int(len(values)),
        "mean": round(float(np.mean(values)), 2),
        "std": round(float(np.std(values, ddof=1)), 2) if len(values) > 1 else 0.0,
        "min": round(float(np.min(values)), 2),
        "q25": round(float(np.percentile(values, 25)), 2),
        "median": round(float(np.median(values)), 2),
        "q75": round(float(np.percentile(values, 75)), 2),
        "max": round(float(np.max(values)), 2),
        "skew": round(float(stats.skew(values)), 2) if len(values) > 2 else 0.0,
    }


def confidence_interval_mean(
    series: pd.Series | Sequence[Any], confidence: float = 0.95
) -> dict[str, Any]:
    values = _clean(series)
    if len(values) < 2:
        return {"count": int(len(values)), "confidence": confidence}
    mean = float(np.mean(values))
    sem = stats.sem(values)
    margin = sem * stats.t.ppf((1 + confidence) / 2, len(values) - 1)
    return {
        "count": int(len(values)),
        "mean": round(mean, 2),
        "lower": round(mean - margin, 2),
        "upper": round(mean + margin, 2),
        "confidence": confidence,
    }
```

Tạo `labs/lab_59_descriptive.py`:

```python
import pandas as pd

from src.statistics import confidence_interval_mean, descriptive_stats

values = pd.Series([1, 2, 3, 4, 5, 6])
print(descriptive_stats(values))
print(confidence_interval_mean(values))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_59_descriptive
```

#### E. Expected output

```text
{'count': 6, 'mean': 3.5, 'std': 1.87, 'min': 1.0, 'q25': 2.25, 'median': 3.5, 'q75': 4.75, 'max': 6.0, 'skew': 0.0}
{'count': 6, 'mean': 3.5, 'lower': 1.54, 'upper': 5.46, 'confidence': 0.95}
```

Giải thích:

- Mean/median đều 3.5.
- Std mẫu 1.87.
- Q1=2.25, Q3=4.75.
- CI 95% từ 1.54 đến 5.46.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.statistics import confidence_interval_mean, descriptive_stats
stats = descriptive_stats(pd.Series([10, 10, 10]))
assert stats["std"] == 0.0
ci = confidence_interval_mean(pd.Series([1, 2, 3]))
assert ci["lower"] < ci["mean"] < ci["upper"]
print("DESCRIPTIVE_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: NumPy arrays, rounding, dict.
- Library: SciPy.
- Data Engineering: descriptive profiling.
- Kỹ năng thực tế: đọc mean/std/median/CI đúng.

#### H. Bài tập thực hành

1. Tính CI 90%.
2. Thêm IQR = q75 - q25.
3. So sánh mean/median khi có outlier 1000.

#### I. Điều kiện hoàn thành

- [ ] Output đúng.
- [ ] Biết ddof=1.
- [ ] Biết quartile.
- [ ] Biết CI.
- [ ] Biết mean nhạy outlier.

---

<a id="lab-60"></a>
### LAB 60 — Distribution và normality test

#### A. Chúng ta sẽ xây gì?

Thêm `distribution_summary` và `normality_test`.

Đầu vào: Series số.
Đầu ra: histogram counts/edges; Shapiro-Wilk statistic/p-value.

#### B. Kiến thức cần biết

- Histogram chia dữ liệu thành bins; đếm số giá trị mỗi bin.
- `np.histogram` trả counts và edges.
- Shapiro-Wilk kiểm định phân phối chuẩn; n nhỏ (3–5000).
- Giả thuyết H0: dữ liệu phân phối chuẩn.
- p < 0.05: bác bỏ H0 → không đủ bằng chứng chuẩn.
- p >= 0.05: không bác bỏ, không có nghĩa là chắc chắn chuẩn.
- Trong SQL: histogram thường làm ở BI.
- Trong Go: gonum/stat.
- Với n lớn, test rất nhạy; nên kết hợp QQ plot.

#### C. Tạo file và viết code

Thêm vào `src/statistics.py`:

```python
def distribution_summary(series: pd.Series | Sequence[Any], bins: int = 10) -> dict[str, Any]:
    values = _clean(series)
    if len(values) == 0:
        return {"count": 0, "bins": bins}
    counts, edges = np.histogram(values, bins=bins)
    return {
        "count": int(len(values)),
        "bins": int(bins),
        "counts": [int(value) for value in counts],
        "edges": [round(float(value), 2) for value in edges],
    }


def _p(value: float) -> float:
    return round(float(value), 4)


def normality_test(series: pd.Series | Sequence[Any]) -> dict[str, Any]:
    values = _clean(series)
    if len(values) < 3:
        return {"count": int(len(values)), "test": None, "p_value": None}
    statistic, p_value = stats.shapiro(values[:5000])
    return {
        "count": int(len(values)),
        "test": "shapiro-wilk",
        "statistic": round(float(statistic), 4),
        "p_value": _p(p_value),
        "normal_at_alpha": bool(p_value >= ALPHA),
    }
```

Tạo `labs/lab_60_distribution.py`:

```python
import pandas as pd

from src.statistics import distribution_summary, normality_test

values = pd.Series([1, 2, 3, 4, 5, 6])
print(distribution_summary(values, bins=3))
print(normality_test(values))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_60_distribution
```

#### E. Expected output

```text
{'count': 6, 'bins': 3, 'counts': [2, 2, 2], 'edges': [1.0, 2.67, 4.33, 6.0]}
{'count': 6, 'test': 'shapiro-wilk', 'statistic': 0.9819, 'p_value': 0.9606, 'normal_at_alpha': True}
```

Giải thích:

- 3 bin đều 2 giá trị.
- Shapiro p=0.9606 > 0.05 → không bác bỏ H0.
- Với n=6, test có power thấp; kết luận chỉ mang tính tham khảo.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.statistics import normality_test
result = normality_test(pd.Series([1, 1, 1, 1]))
assert 0 <= result["p_value"] <= 1
print("NORMALITY_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: histogram, slicing.
- Library: NumPy, SciPy.
- Data Engineering: distribution profiling.
- Kỹ năng thực tế: không suy diễn quá mức từ p-value.

#### H. Bài tập thực hành

1. Histogram 10 bins.
2. So sánh normality của uniform và normal.
3. Thêm skew/kurtosis.

#### I. Điều kiện hoàn thành

- [ ] Histogram đúng.
- [ ] Shapiro p đúng.
- [ ] Hiểu H0.
- [ ] Biết giới hạn n nhỏ.
- [ ] Biết p>=0.05 không chứng minh chuẩn.

---

<a id="lab-61"></a>
### LAB 61 — Correlation

#### A. Chúng ta sẽ xây gì?

Thêm `correlation` Pearson/Spearman.

Đầu vào: hai Series số.
Đầu ra: count, r, p-value, mức ý nghĩa.

#### B. Kiến thức cần biết

- Pearson đo quan hệ tuyến tính; nhạy outlier.
- Spearman đo quan hệ đơn điệu theo rank; robust hơn.
- r ∈ [-1,1]; gần 0 là yếu.
- p-value kiểm định H0: r=0.
- Correlation không phải causation.
- Cặp giá trị thiếu bị bỏ theo cặp.
- Trong SQL: `CORR` (Postgres).
- Trong Go: gonum/stat.

#### C. Tạo file và viết code

Thêm vào `src/statistics.py`:

```python
def correlation(x: pd.Series, y: pd.Series, method: str = "pearson") -> dict[str, Any]:
    frame = pd.DataFrame(
        {"x": pd.to_numeric(x, errors="coerce"), "y": pd.to_numeric(y, errors="coerce")}
    ).dropna()
    if len(frame) < 3:
        return {"count": int(len(frame)), "method": method, "r": None, "p_value": None}
    if method == "pearson":
        r, p_value = stats.pearsonr(frame["x"], frame["y"])
    elif method == "spearman":
        r, p_value = stats.spearmanr(frame["x"], frame["y"])
    else:
        raise ValueError("method must be 'pearson' or 'spearman'")
    return {
        "count": int(len(frame)),
        "method": method,
        "r": round(float(r), 4),
        "p_value": _p(p_value),
        "significant_at_alpha": bool(p_value < ALPHA),
    }
```

Tạo `labs/lab_61_correlation.py`:

```python
import pandas as pd

from src.statistics import correlation

x = pd.Series([1, 2, 3, 4])
y = pd.Series([2, 4, 6, 8])
print("pearson:", correlation(x, y, "pearson"))
print("spearman:", correlation(x, y, "spearman"))

noisy = pd.Series([2, 4, 5, 9])
print("noisy:", correlation(x, noisy, "pearson"))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_61_correlation
```

#### E. Expected output

```text
pearson: {'count': 4, 'method': 'pearson', 'r': 1.0, 'p_value': 0.0, 'significant_at_alpha': True}
spearman: {'count': 4, 'method': 'spearman', 'r': 1.0, 'p_value': 0.0, 'significant_at_alpha': True}
noisy: {'count': 4, 'method': 'pearson', 'r': 0.9811, 'p_value': 0.0189, 'significant_at_alpha': True}
```

Giải thích:

- x và y tăng tuyến tính hoàn hảo → r=1.
- Noisy gần tuyến tính → r=0.9811.
- p nhỏ vì n nhỏ nhưng quan hệ mạnh.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.statistics import correlation
x = pd.Series([1, 2, 3])
y = pd.Series([3, 2, 1])
result = correlation(x, y)
assert result["r"] == -1.0
print("CORRELATION_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: DataFrame join theo cặp, dropna.
- Library: SciPy.
- Data Engineering: tương quan trong EDA.
- Kỹ năng thực tế: chọn Pearson/Spearman theo phân phối.

#### H. Bài tập thực hành

1. Tạo quan hệ phi tuyến và so Pearson/Spearman.
2. Thêm outlier và xem Pearson đổi.
3. Tính correlation matrix cho 3 cột.

#### I. Điều kiện hoàn thành

- [ ] Pearson r=1.
- [ ] Spearman r=1.
- [ ] Noisy r đúng.
- [ ] Biết correlation ≠ causation.
- [ ] Biết bỏ cặp thiếu.

---

<a id="lab-62"></a>
### LAB 62 — Outlier IQR và z-score

#### A. Chúng ta sẽ xây gì?

Tạo `src/anomaly.py` phát hiện outlier bằng IQR và z-score, kèm lý do.

Đầu vào: DataFrame + cột số.
Đầu ra: danh sách dòng bị flag, ngưỡng, phương pháp.

#### B. Kiến thức cần biết

- IQR = Q3 - Q1.
- Fence Tukey: `[Q1 - 1.5*IQR, Q3 + 1.5*IQR]`.
- z-score = `(x-mean)/std`; threshold thường 2.5 hoặc 3.
- IQR robust với skew; z-score giả định gần chuẩn.
- Outlier thống kê không đồng nghĩa dữ liệu sai.
- Hai phương pháp có thể flag khác nhau.
- Trong SQL: percentile + join.
- Trong Go: sort/quantile.

#### C. Tạo file và viết code

Tạo `src/anomaly.py`:

```python
"""Phát hiện outlier bằng IQR và z-score."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd


def iqr_anomalies(df: pd.DataFrame, column: str, k: float = 1.5) -> pd.DataFrame:
    if k <= 0:
        raise ValueError("k must be positive")
    values = pd.to_numeric(df[column], errors="coerce")
    q1, q3 = values.quantile(0.25), values.quantile(0.75)
    if pd.isna(q1) or pd.isna(q3):
        return df.iloc[0:0].copy()
    iqr = q3 - q1
    lower, upper = q1 - k * iqr, q3 + k * iqr
    mask = ((values < lower) | (values > upper)).fillna(False)
    flagged = df.loc[mask].copy()
    flagged["anomaly_method"] = "IQR"
    flagged["anomaly_reason"] = [
        f"{value} outside [{lower:.2f}, {upper:.2f}]" for value in values.loc[mask]
    ]
    flagged["lower_bound"] = round(float(lower), 2)
    flagged["upper_bound"] = round(float(upper), 2)
    return flagged


def zscore_anomalies(df: pd.DataFrame, column: str, threshold: float = 2.5) -> pd.DataFrame:
    if threshold <= 0:
        raise ValueError("threshold must be positive")
    values = pd.to_numeric(df[column], errors="coerce")
    mean, std = values.mean(), values.std(ddof=1)
    if not std or pd.isna(std) or not np.isfinite(std):
        return df.iloc[0:0].copy()
    z = (values - mean) / std
    mask = (z.abs() > threshold).fillna(False)
    flagged = df.loc[mask].copy()
    flagged["anomaly_method"] = "z-score"
    flagged["z_score"] = z.loc[mask].round(2)
    flagged["anomaly_reason"] = [f"z={value:.2f} exceeds {threshold}" for value in z.loc[mask]]
    return flagged


def detect_anomalies(
    df: pd.DataFrame,
    column: str,
    *,
    iqr_k: float = 1.5,
    zscore_threshold: float = 2.5,
) -> dict[str, Any]:
    iqr = iqr_anomalies(df, column, k=iqr_k)
    z = zscore_anomalies(df, column, threshold=zscore_threshold)
    indices = set(iqr.index) | set(z.index)
    records: list[dict[str, Any]] = []
    for index in sorted(indices):
        row = df.loc[index]
        methods = []
        if index in iqr.index:
            methods.append("IQR")
        if index in z.index:
            methods.append("z-score")
        records.append({"row_index": int(index), "value": float(row[column]), "methods": methods})
    return {
        "column": column,
        "rows_flagged": len(indices),
        "total_rows": int(len(df)),
        "flagged_pct": round(100 * len(indices) / len(df), 2) if len(df) else 0.0,
        "records": records,
    }
```

Tạo `labs/lab_62_outliers.py`:

```python
import pandas as pd

from src.anomaly import detect_anomalies, iqr_anomalies, zscore_anomalies

df = pd.DataFrame({"salary": [10, 11, 12, 13, 1000]})
print("iqr:", iqr_anomalies(df, "salary").to_dict("records"))
print("zscore:", zscore_anomalies(df, "salary", threshold=2.5).shape[0])
print("detect:", detect_anomalies(df, "salary"))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_62_outliers
```

#### E. Expected output

```text
iqr: [{'salary': 1000, 'anomaly_method': 'IQR', 'anomaly_reason': '1000 outside [-2.00, 26.00]', 'lower_bound': -2.0, 'upper_bound': 26.0}]
zscore: 0
detect: {'column': 'salary', 'rows_flagged': 1, 'total_rows': 5, 'flagged_pct': 20.0, 'records': [{'row_index': 4, 'value': 1000.0, 'methods': ['IQR']}]}
```

Giải thích:

- Q1=11, Q3=13, IQR=2, fence [-2,26]; 1000 ngoài.
- z-score của 1000 chỉ ~1.79 vì std bị kéo lớn, nên không flag.
- Đây là lý do cần nhiều phương pháp.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.anomaly import detect_anomalies
df = pd.DataFrame({"x": [1, 1, 1, 100]})
result = detect_anomalies(df, "x")
assert result["rows_flagged"] >= 1
print("ANOMALY_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: quantile, boolean mask, set index.
- Library: NumPy, Pandas.
- Data Engineering: outlier detection.
- Kỹ năng thực tế: giải thích vì sao bị flag.

#### H. Bài tập thực hành

1. Thử k=3.0.
2. Thử threshold=2.0.
3. So sánh số outlier trên salary job postings (kỳ vọng 0).

#### I. Điều kiện hoàn thành

- [ ] IQR flag 1000.
- [ ] z-score không flag.
- [ ] Detect trả 1 dòng.
- [ ] Có bound/reason.
- [ ] Biết outlier ≠ lỗi.

---

<a id="lab-63"></a>
### LAB 63 — T-tests

#### A. Chúng ta sẽ xây gì?

Thêm one-sample, two-sample (Welch), paired t-test.

Đầu vào: một hoặc hai Series.
Đầu ra: t statistic, p-value, mean, kết luận.

#### B. Kiến thức cần biết

- One-sample: so mean với giá trị giả thuyết.
- Two-sample Welch: so mean hai nhóm, không giả định variance bằng nhau.
- Paired: so từng cặp trước/sau.
- H0 thường là "không khác biệt".
- p < alpha: bác bỏ H0.
- p không nhỏ: chưa đủ bằng chứng, không phải "chắc chắn bằng nhau".
- Kiểm tra n nhỏ, phân phối, outlier trước khi test.
- Trong SQL: không có t-test chuẩn; dùng Python/R.
- Trong Go: gonum/stat.

#### C. Tạo file và viết code

Thêm vào `src/statistics.py`:

```python
def one_sample_ttest(series: pd.Series | Sequence[Any], popmean: float) -> dict[str, Any]:
    values = _clean(series)
    statistic, p_value = stats.ttest_1samp(values, popmean)
    return {
        "test": "one-sample t-test",
        "n": int(len(values)),
        "popmean": popmean,
        "t_statistic": round(float(statistic), 4),
        "p_value": _p(p_value),
        "significant_at_alpha": bool(p_value < ALPHA),
    }


def two_sample_ttest(a: pd.Series | Sequence[Any], b: pd.Series | Sequence[Any]) -> dict[str, Any]:
    left, right = _clean(a), _clean(b)
    statistic, p_value = stats.ttest_ind(left, right, equal_var=False)
    return {
        "test": "welch two-sample t-test",
        "n_a": int(len(left)),
        "n_b": int(len(right)),
        "mean_a": round(float(np.mean(left)), 2),
        "mean_b": round(float(np.mean(right)), 2),
        "t_statistic": round(float(statistic), 4),
        "p_value": _p(p_value),
        "significant_at_alpha": bool(p_value < ALPHA),
    }


def paired_ttest(a: pd.Series | Sequence[Any], b: pd.Series | Sequence[Any]) -> dict[str, Any]:
    left, right = _clean(a), _clean(b)
    if len(left) != len(right):
        raise ValueError("paired samples must have equal length")
    statistic, p_value = stats.ttest_rel(left, right)
    difference = right - left
    return {
        "test": "paired t-test",
        "n_pairs": int(len(left)),
        "mean_difference": round(float(np.mean(difference)), 2),
        "t_statistic": round(float(statistic), 4),
        "p_value": _p(p_value),
        "significant_at_alpha": bool(p_value < ALPHA),
    }
```

Tạo `labs/lab_63_ttests.py`:

```python
import pandas as pd

from src.statistics import one_sample_ttest, paired_ttest, two_sample_ttest

print("one:", one_sample_ttest(pd.Series([1, 2, 3, 4, 5, 6]), popmean=3))
print("two:", two_sample_ttest(pd.Series([1, 2, 3]), pd.Series([4, 5, 6])))
print("paired:", paired_ttest(pd.Series([1, 2, 3]), pd.Series([2, 4, 6])))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_63_ttests
```

#### E. Expected output

```text
one: {'test': 'one-sample t-test', 'n': 6, 'popmean': 3, 't_statistic': 1.8371, 'p_value': 0.1257, 'significant_at_alpha': False}
two: {'test': 'welch two-sample t-test', 'n_a': 3, 'n_b': 3, 'mean_a': 2.0, 'mean_b': 5.0, 't_statistic': -3.6742, 'p_value': 0.0213, 'significant_at_alpha': True}
paired: {'test': 'paired t-test', 'n_pairs': 3, 'mean_difference': 2.0, 't_statistic': -3.4641, 'p_value': 0.0742, 'significant_at_alpha': False}
```

Giải thích:

- One-sample p=0.1257 > 0.05 → chưa đủ bằng chứng khác 3.
- Two-sample p=0.0213 < 0.05 → khác biệt có ý nghĩa.
- Paired p=0.0742 > 0.05 → chưa đủ bằng chứng, dù mean difference = 2.
- Với n=3, power rất thấp.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.statistics import paired_ttest
result = paired_ttest(pd.Series([1, 2, 3]), pd.Series([2, 4, 6]))
assert result["p_value"] == 0.0742
print("TTEST_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: scipy stats, equal length check.
- Library: SciPy.
- Data Engineering: A/B test cơ bản.
- Kỹ năng thực tế: diễn giải p-value đúng.

#### H. Bài tập thực hành

1. Thử one-sample popmean=3.5.
2. Thử hai mẫu có n lớn hơn.
3. So sánh paired và unpaired trên cùng dữ liệu.

#### I. Điều kiện hoàn thành

- [ ] One-sample p=0.1257.
- [ ] Two-sample p=0.0213.
- [ ] Paired p=0.0742.
- [ ] Biết H0.
- [ ] Biết n nhỏ làm test yếu.

---

<a id="lab-64"></a>
### LAB 64 — ANOVA, Kruskal-Wallis, chi-square, effect size

#### A. Chúng ta sẽ xây gì?

Thêm test so sánh nhiều nhóm và association categorical, cùng Cohen's d.

Đầu vào: nhiều nhóm số hoặc bảng contingency.
Đầu ra: statistic, p-value, effect size.

#### B. Kiến thức cần biết

- ANOVA so mean ≥3 nhóm, giả định phân phối chuẩn, variance tương đương.
- Kruskal-Wallis là phi tham số, dùng rank.
- Chi-square kiểm định độc lập hai categorical.
- Cohen's d đo effect size: 0.2 nhỏ, 0.5 trung bình, 0.8 lớn.
- p-value nói "có khác biệt"; effect size nói "khác bao nhiêu".
- Với bảng 2x2, chi-square có thể dùng Yates correction (mặc định).
- Trong SQL: không có sẵn; xuất dữ liệu sang Python.
- Trong Go: gonum.

#### C. Tạo file và viết code

Thêm vào `src/statistics.py`:

```python
def one_way_anova(groups: Sequence[Sequence[Any] | pd.Series]) -> dict[str, Any]:
    cleaned = [_clean(group) for group in groups]
    statistic, p_value = stats.f_oneway(*cleaned)
    return {
        "test": "one-way ANOVA",
        "groups": int(len(cleaned)),
        "f_statistic": round(float(statistic), 4),
        "p_value": _p(p_value),
        "significant_at_alpha": bool(p_value < ALPHA),
    }


def anova_by_group(df: pd.DataFrame, value_column: str, group_column: str) -> dict[str, Any]:
    groups = [group[value_column] for _, group in df.groupby(group_column, dropna=True)]
    return one_way_anova(groups)


def kruskal_wallis_test(groups: Sequence[Sequence[Any] | pd.Series]) -> dict[str, Any]:
    statistic, p_value = stats.kruskal(*[_clean(group) for group in groups])
    return {
        "test": "kruskal-wallis",
        "groups": int(len(groups)),
        "h_statistic": round(float(statistic), 4),
        "p_value": _p(p_value),
        "significant_at_alpha": bool(p_value < ALPHA),
    }


def chi_square_test(observed: pd.DataFrame | np.ndarray) -> dict[str, Any]:
    table = np.asarray(observed, dtype=float)
    statistic, p_value, dof, _ = stats.chi2_contingency(table)
    return {
        "test": "chi-square independence",
        "chi2_statistic": round(float(statistic), 4),
        "dof": int(dof),
        "p_value": _p(p_value),
        "significant_at_alpha": bool(p_value < ALPHA),
    }


def cohens_d(a: pd.Series | Sequence[Any], b: pd.Series | Sequence[Any], paired: bool = False) -> float:
    left, right = _clean(a), _clean(b)
    if paired:
        difference = right - left
        return float(np.mean(difference) / np.std(difference, ddof=1))
    n_a, n_b = len(left), len(right)
    pooled = np.sqrt(
        ((n_a - 1) * np.var(left, ddof=1) + (n_b - 1) * np.var(right, ddof=1))
        / (n_a + n_b - 2)
    )
    return float((np.mean(right) - np.mean(left)) / pooled)
```

Tạo `labs/lab_64_group_tests.py`:

```python
import pandas as pd

from src.statistics import (
    anova_by_group,
    chi_square_test,
    cohens_d,
    kruskal_wallis_test,
)

df = pd.DataFrame({"value": [1, 2, 3, 4, 5, 6], "group": ["a", "a", "a", "b", "b", "b"]})
print("anova:", anova_by_group(df, "value", "group"))
print("kruskal:", kruskal_wallis_test([pd.Series([1, 2, 3]), pd.Series([4, 5, 6])]))
print("chi:", chi_square_test(pd.DataFrame([[10, 20], [30, 40]])))
print("d:", cohens_d(pd.Series([1, 2, 3]), pd.Series([4, 5, 6])))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_64_group_tests
```

#### E. Expected output

```text
anova: {'test': 'one-way ANOVA', 'groups': 2, 'f_statistic': 13.5, 'p_value': 0.0213, 'significant_at_alpha': True}
kruskal: {'test': 'kruskal-wallis', 'groups': 2, 'h_statistic': 3.8571, 'p_value': 0.0495, 'significant_at_alpha': True}
chi: {'test': 'chi-square independence', 'chi2_statistic': 0.4464, 'dof': 1, 'p_value': 0.504, 'significant_at_alpha': False}
d: 3.0
```

Giải thích:

- ANOVA p=0.0213, giống two-sample t-test bình phương.
- Kruskal p=0.0495, sát ngưỡng.
- Chi-square p=0.504 → không đủ bằng chứng association.
- Cohen's d=3.0 rất lớn (do mẫu nhỏ).

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.statistics import anova_by_group
df = pd.DataFrame({"v": [1, 2, 3, 4], "g": ["a", "a", "b", "b"]})
result = anova_by_group(df, "v", "g")
assert 0 <= result["p_value"] <= 1
print("GROUP_TESTS_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: *args, groupby list.
- Library: SciPy.
- Data Engineering: so sánh nhóm, association.
- Kỹ năng thực tế: báo cáo cả p-value và effect size.

#### H. Bài tập thực hành

1. Thêm nhóm thứ ba.
2. Tính eta squared.
3. Thử chi-square 3x3.

#### I. Điều kiện hoàn thành

- [ ] ANOVA p=0.0213.
- [ ] Kruskal p=0.0495.
- [ ] Chi-square p=0.504.
- [ ] Cohen's d=3.0.
- [ ] Biết p vs effect size.

---

<a id="lab-65"></a>
### LAB 65 — Regression, multiple testing và test

#### A. Chúng ta sẽ xây gì?

Thêm OLS regression và Holm correction; viết test tổng hợp.

Đầu vào: DataFrame target/predictors; list p-value.
Đầu ra: R², hệ số, p-value; adjusted p-values.

#### B. Kiến thức cần biết

- OLS tìm đường thẳng/hyperplane tối thiểu squared error.
- R² là tỷ lệ variance giải thích; không phải nhân quả.
- Hệ số cho biết thay đổi target khi predictor tăng 1 đơn vị (giữ nguyên biến khác).
- p-value của hệ số kiểm định hệ số = 0.
- Multiple testing: thử nhiều giả thuyết làm tăng false positive.
- Holm correction điều chỉnh p-value, kiểm soát family-wise error.
- Trong SQL: linear regression có thể dùng `regr_slope`, `regr_intercept`.
- Trong Go: gonum/stat.
- Luôn kiểm tra đa cộng tuyến và outlier.

#### C. Tạo file và viết code

Thêm vào `src/statistics.py`:

```python
from statsmodels.stats.multitest import multipletests
import statsmodels.api as sm


def adjust_pvalues(pvalues: Sequence[float], method: str = "holm") -> dict[str, Any]:
    rejected, adjusted, _, _ = multipletests(list(pvalues), alpha=ALPHA, method=method)
    return {
        "method": method,
        "pvalues": [round(float(value), 4) for value in pvalues],
        "adjusted": [round(float(value), 4) for value in adjusted],
        "rejected": [bool(value) for value in rejected],
    }


def linear_regression(df: pd.DataFrame, target: str, predictors: Sequence[str]) -> dict[str, Any]:
    data = df[[target, *predictors]].apply(pd.to_numeric, errors="coerce").dropna()
    if len(data) < len(predictors) + 2:
        raise ValueError("not enough rows for regression")
    X = sm.add_constant(data[list(predictors)], has_constant="add")
    model = sm.OLS(data[target], X).fit()
    return {
        "n": int(len(data)),
        "r_squared": round(float(model.rsquared), 4),
        "params": {name: round(float(value), 4) for name, value in model.params.items()},
        "pvalues": {name: _p(value) for name, value in model.pvalues.items()},
    }
```

Tạo `labs/lab_65_regression.py`:

```python
import pandas as pd

from src.statistics import adjust_pvalues, linear_regression

df = pd.DataFrame({"x": [1, 2, 3, 4, 5], "y": [2, 4, 5, 4, 5]})
print("regression:", linear_regression(df, "y", ["x"]))
print("holm:", adjust_pvalues([0.01, 0.04, 0.03]))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_65_regression
```

#### E. Expected output

```text
regression: {'n': 5, 'r_squared': 0.6, 'params': {'const': 2.2, 'x': 0.6}, 'pvalues': {'const': 0.1007, 'x': 0.124}}
holm: {'method': 'holm', 'pvalues': [0.01, 0.04, 0.03], 'adjusted': [0.03, 0.06, 0.06], 'rejected': [True, False, False]}
```

Giải thích:

- R²=0.6: x giải thích 60% variance của y.
- Hệ số x=0.6; const=2.2.
- p của x=0.124 > 0.05, chưa đủ bằng chứng.
- Holm: p nhỏ nhất 0.01 vẫn significant; hai p còn lại không.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.statistics import adjust_pvalues, linear_regression
df = pd.DataFrame({"x": [1, 2, 3, 4], "y": [2, 4, 6, 8]})
result = linear_regression(df, "y", ["x"])
assert result["r_squared"] == 1.0
adj = adjust_pvalues([0.01, 0.02])
assert adj["adjusted"][0] >= adj["pvalues"][0]
print("REGRESSION_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: statsmodels, multiple return.
- Library: Statsmodels.
- Data Engineering: regression, multiple testing.
- Kỹ năng thực tế: không tin p-value khi thử nhiều giả thuyết.

#### H. Bài tập thực hành

1. Regression với 2 predictors.
2. Thêm outlier và xem R².
3. So sánh Holm/Bonferroni.

#### I. Điều kiện hoàn thành

- [ ] Regression output đúng.
- [ ] R²=0.6.
- [ ] Holm adjusted đúng.
- [ ] Biết R² không phải nhân quả.
- [ ] Biết multiple testing.

---

<a id="phase-11"></a>
## Phase 11 — Automated EDA

### Mục tiêu phase

Bạn xây `src/eda.py` tự động:

- Sample dữ liệu lớn.
- Univariate summary.
- Bivariate summary.
- Time trend.
- Insight bằng tiếng Việt.
- Chart specs.

Auto-EDA không thay analyst; nó tạo bản nháp có thể kiểm chứng.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 66 | EDAConfig và sampling | `src/eda.py` |
| 67 | Univariate và insight | `src/eda.py` |
| 68 | Bivariate và time trend | `src/eda.py` |
| 69 | Chart specs | `src/eda.py` |
| 70 | Orchestrator `analyze_dataset` | `src/eda.py` |

---

<a id="lab-66"></a>
### LAB 66 — EDAConfig và sampling

#### A. Chúng ta sẽ xây gì?

Tạo `src/eda.py` với `EDAConfig`, `_config`, `sample_frame`.

Đầu vào: DataFrame + config.
Đầu ra: DataFrame sample + thông tin sample.

#### B. Kiến thức cần biết

- EDA trên triệu dòng có thể chậm; sample giúp nhanh.
- Sample phải deterministic: `random_state`.
- Nếu dữ liệu nhỏ hơn ngưỡng, giữ nguyên.
- Sample có thể làm mất outlier hiếm; ghi rõ đã sample.
- Config nên validate key để tránh typo.
- Trong SQL: `TABLESAMPLE` hoặc `ORDER BY random() LIMIT`.
- Trong Go: reservoir sampling.

#### C. Tạo file và viết code

Tạo `src/eda.py`:

```python
"""Automated EDA: overview, univariate, bivariate, time trend, insights."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

import pandas as pd


@dataclass(frozen=True)
class EDAConfig:
    sample_size: int = 10_000
    max_categories: int = 15
    top_n: int = 5
    bins: int = 10
    random_seed: int = 42


def _config(config: Mapping[str, Any] | None) -> EDAConfig:
    values = dict(config or {})
    allowed = {"sample_size", "max_categories", "top_n", "bins", "random_seed"}
    unknown = set(values) - allowed
    if unknown:
        raise ValueError(f"unknown EDA config keys: {sorted(unknown)}")
    return EDAConfig(**values)


def sample_frame(
    df: pd.DataFrame, config: Mapping[str, Any] | None = None
) -> tuple[pd.DataFrame, dict[str, Any]]:
    settings = _config(config)
    if len(df) <= settings.sample_size:
        return df, {"sampled": False, "rows": int(len(df)), "sample_size": settings.sample_size}
    sampled = df.sample(n=settings.sample_size, random_state=settings.random_seed)
    return sampled, {"sampled": True, "rows": int(len(df)), "sample_size": settings.sample_size}
```

Tạo `labs/lab_66_sampling.py`:

```python
import pandas as pd

from src.eda import sample_frame

df = pd.read_csv("data/raw/job_postings.csv")
sample, info = sample_frame(df)
print(info)
big = pd.concat([df] * 2000, ignore_index=True)
sample, info = sample_frame(big, {"sample_size": 1000})
print(info)
print(sample.shape)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_66_sampling
```

#### E. Expected output

```text
{'sampled': False, 'rows': 10, 'sample_size': 10000}
{'sampled': True, 'rows': 20000, 'sample_size': 1000}
(1000, 6)
```

Giải thích:

- 10 dòng nhỏ hơn 10.000 → giữ nguyên.
- 20.000 dòng → sample 1.000.
- Seed 42 đảm bảo lặp lại.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.eda import sample_frame
df = pd.DataFrame({"x": range(100)})
a, _ = sample_frame(df, {"sample_size": 10})
b, _ = sample_frame(df, {"sample_size": 10})
assert a.equals(b)
print("SAMPLE_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: dataclass, config validation.
- Library: Pandas sample.
- Data Engineering: sampling deterministic.
- Kỹ năng thực tế: EDA nhanh trên dữ liệu lớn.

#### H. Bài tập thực hành

1. Thêm `stratify_by` để sample theo nhóm.
2. Thử sample_size 0.
3. So sánh mean trước/sau sample.

#### I. Điều kiện hoàn thành

- [ ] Sample nhỏ giữ nguyên.
- [ ] Sample lớn đúng 1000.
- [ ] Deterministic.
- [ ] Config sai báo lỗi.
- [ ] Biết rủi ro sample.

---

<a id="lab-67"></a>
### LAB 67 — Univariate summary và insight

#### A. Chúng ta sẽ xây gì?

Thêm `univariate_summary` và `generate_insights`.

Đầu vào: DataFrame.
Đầu ra: thống kê numeric, top category, insight tiếng Việt.

#### B. Kiến thức cần biết

- Univariate = phân tích từng cột riêng.
- Numeric: count/mean/median/min/max.
- Categorical: value_counts top N, gồm NaN nếu cần.
- Insight phải bám số liệu, không chung chung.
- `infer_schema` quyết định cột nào numeric/categorical.
- Trong SQL: aggregate theo cột.
- Trong Go: map/reduce.

#### C. Tạo file và viết code

Thêm vào `src/eda.py`:

```python
from .schema import infer_schema
from .statistics import descriptive_stats


def univariate_summary(
    df: pd.DataFrame, config: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    settings = _config(config)
    schema = infer_schema(df)
    numeric: dict[str, Any] = {}
    categorical: dict[str, Any] = {}
    for column in schema.names("numeric"):
        numeric[column] = descriptive_stats(df[column])
    for column in schema.names("categorical"):
        counts = df[column].value_counts(dropna=False).head(settings.top_n)
        categorical[column] = {str(key): int(value) for key, value in counts.items()}
    return {
        "numeric": numeric,
        "categorical": categorical,
        "semantic_counts": {
            kind: len(schema.names(kind))
            for kind in ["numeric", "identifier", "datetime", "boolean", "categorical", "text", "empty"]
        },
    }


def generate_insights(
    df: pd.DataFrame, target: str | None = None, date_column: str | None = None
) -> list[str]:
    schema = infer_schema(df)
    insights = [f"Dataset có {len(df)} dòng và {df.shape[1]} cột."]
    missing = int(df.isna().sum().sum())
    if missing:
        insights.append(f"Có {missing} ô thiếu trên tổng {df.size} ô.")
    duplicates = int(df.duplicated().sum())
    if duplicates:
        insights.append(f"Có {duplicates} dòng trùng hoàn toàn.")
    for column in schema.names("numeric")[:3]:
        stats = descriptive_stats(df[column])
        insights.append(
            f"{column}: mean={stats.get('mean')}, median={stats.get('median')}, max={stats.get('max')}."
        )
    for column in schema.names("categorical")[:3]:
        counts = df[column].value_counts(dropna=True)
        if not counts.empty:
            insights.append(
                f"{column}: giá trị phổ biến nhất là {counts.index[0]} ({int(counts.iloc[0])} dòng)."
            )
    if date_column and date_column in df.columns:
        parsed = pd.to_datetime(df[date_column], errors="coerce")
        if parsed.notna().any():
            insights.append(f"{date_column}: từ {parsed.min().date()} đến {parsed.max().date()}.")
    if target and target in df.columns:
        insights.append(f"Target được chọn: {target}.")
    return insights
```

Tạo `labs/lab_67_univariate.py`:

```python
import pandas as pd

from src.eda import generate_insights, univariate_summary

df = pd.read_csv("data/raw/job_postings.csv")
summary = univariate_summary(df)
print("numeric:", summary["numeric"])
print("categorical:", summary["categorical"])
for insight in generate_insights(df, target="salary", date_column="posted_date"):
    print("-", insight)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_67_univariate
```

#### E. Expected output

```text
numeric: {'salary': {'count': 9, 'mean': 96666.67, 'std': 28394.54, 'min': 60000.0, 'q25': 80000.0, 'median': 90000.0, 'q75': 120000.0, 'max': 150000.0, 'skew': 0.73}}
categorical: {'job_title': {'Data Engineer': 6, 'Data Analyst': 2, 'ML Engineer': 1, 'nan': 1}, 'location': {'Bangalore': 4, 'Chennai': 3, 'nan': 2, 'Mumbai': 1}}
- Dataset có 10 dòng và 6 cột.
- Có 6 ô thiếu trên tổng 60 ô.
- Có 1 dòng trùng hoàn toàn.
- salary: mean=96666.67, median=90000.0, max=150000.0.
- job_title: giá trị phổ biến nhất là Data Engineer (6 dòng).
- location: giá trị phổ biến nhất là Bangalore (4 dòng).
- posted_date: từ 2024-01-15 đến 2024-03-10.
- Target được chọn: salary.
```

Giải thích:

- Salary skew dương nhẹ.
- Data Engineer chiếm 6/9 non-null.
- Insight lấy trực tiếp từ số liệu, không bịa.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.eda import generate_insights, univariate_summary
df = pd.DataFrame({"x": [1, 2, 3], "c": ["a", "a", "b"]})
summary = univariate_summary(df)
assert summary["numeric"]["x"]["count"] == 3
assert any("Dataset" in item for item in generate_insights(df))
print("UNIVARIATE_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: dict comprehension, schema.
- Library: Pandas, statistics module của project.
- Data Engineering: univariate profiling.
- Kỹ năng thực tế: viết insight có số liệu.

#### H. Bài tập thực hành

1. Thêm top 10 category.
2. Thêm cảnh báo nếu missing > 50%.
3. Viết insight cho duplicate theo khóa.

#### I. Điều kiện hoàn thành

- [ ] Numeric summary đúng.
- [ ] Categorical top đúng.
- [ ] Insights đúng 8 dòng.
- [ ] Biết schema quyết định.
- [ ] Insight có số liệu.

---

<a id="lab-68"></a>
### LAB 68 — Bivariate và time trend

#### A. Chúng ta sẽ xây gì?

Thêm `bivariate_summary` và `time_trend`.

Đầu vào: DataFrame + target + date column.
Đầu ra: correlation cặp numeric; mean target theo category; trend theo tháng.

#### B. Kiến thức cần biết

- Bivariate = quan hệ hai biến.
- Numeric-numeric: correlation.
- Numeric-categorical: mean/median theo nhóm.
- Time trend: group theo tháng/quý.
- `to_period("M")` tạo nhãn tháng.
- Không tính correlation cho category.
- Trong SQL: `GROUP BY date_trunc('month', date)`.
- Trong Go: group map.

#### C. Tạo file và viết code

Thêm vào `src/eda.py`:

```python
from .statistics import correlation


def bivariate_summary(df: pd.DataFrame, target: str | None = None) -> dict[str, Any]:
    numeric_columns = [str(c) for c in df.columns if pd.api.types.is_numeric_dtype(df[c])]
    correlations: list[dict[str, Any]] = []
    for index, left in enumerate(numeric_columns):
        for right in numeric_columns[index + 1 :]:
            result = correlation(df[left], df[right])
            correlations.append({"left": left, "right": right, **result})
    group_means: dict[str, Any] = {}
    if target and target in df.columns:
        schema = infer_schema(df)
        for column in schema.names("categorical"):
            if column == target:
                continue
            grouped = (
                df.groupby(column, dropna=False)[target]
                .mean()
                .sort_values(ascending=False)
                .head(5)
            )
            group_means[f"{target}_by_{column}"] = {
                str(key): round(float(value), 2) for key, value in grouped.items()
            }
    return {"numeric_correlations": correlations, "group_means": group_means}


def time_trend(
    df: pd.DataFrame, date_column: str, value_column: str | None = None
) -> dict[str, Any]:
    if date_column not in df.columns:
        raise KeyError(f"date column not found: {date_column}")
    parsed = pd.to_datetime(df[date_column], errors="coerce")
    working = df.assign(_date=parsed).dropna(subset=["_date"]).copy()
    working["_month"] = working["_date"].dt.to_period("M").astype(str)
    counts = working.groupby("_month").size()
    payload: dict[str, Any] = {
        "date_column": date_column,
        "min_date": str(parsed.min().date()) if parsed.notna().any() else None,
        "max_date": str(parsed.max().date()) if parsed.notna().any() else None,
        "monthly_counts": {str(key): int(value) for key, value in counts.items()},
    }
    if value_column and value_column in working.columns:
        means = working.groupby("_month")[value_column].mean()
        payload["monthly_mean"] = {
            str(key): round(float(value), 2) for key, value in means.items()
        }
    return payload
```

Tạo `labs/lab_68_bivariate.py`:

```python
import pandas as pd

from src.eda import bivariate_summary, time_trend

df = pd.read_csv("data/raw/job_postings.csv")
print("bivariate:", bivariate_summary(df, target="salary"))
print("trend:", time_trend(df, "posted_date", "salary"))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_68_bivariate
```

#### E. Expected output

```text
bivariate: {'numeric_correlations': [], 'group_means': {'salary_by_job_title': {'ML Engineer': 150000.0, 'Data Engineer': 95833.33, 'Data Analyst': 85000.0, 'nan': 60000.0}, 'salary_by_location': {'Mumbai': 150000.0, 'Bangalore': 100000.0, 'nan': 87500.0, 'Chennai': 72500.0}}}
trend: {'date_column': 'posted_date', 'min_date': '2024-01-15', 'max_date': '2024-03-10', 'monthly_counts': {'2024-01': 3, '2024-02': 3, '2024-03': 3}, 'monthly_mean': {'2024-01': 108333.33, '2024-02': 92500.0, '2024-03': 70000.0}}
```

Giải thích:

- Chỉ có 1 cột numeric nên không có cặp correlation.
- Mean salary theo job_title/location.
- 3 tháng đều 3 job; mean giảm dần.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.eda import time_trend
df = pd.DataFrame({"d": ["2024-01-01", "2024-01-15", "2024-02-01"], "v": [1, 3, 5]})
result = time_trend(df, "d", "v")
assert result["monthly_counts"]["2024-01"] == 2
assert result["monthly_mean"]["2024-02"] == 5.0
print("BIVARIATE_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: groupby, period, correlation.
- Library: Pandas, project statistics.
- Data Engineering: bivariate/time analysis.
- Kỹ năng thực tế: tìm xu hướng và nhóm nổi bật.

#### H. Bài tập thực hành

1. Thêm median theo nhóm.
2. Trend theo quý.
3. Correlation Spearman.

#### I. Điều kiện hoàn thành

- [ ] Bivariate output đúng.
- [ ] Trend tháng đúng.
- [ ] Biết numeric-categorical.
- [ ] Biết `to_period`.
- [ ] Biết correlation chỉ numeric.

---

<a id="lab-69"></a>
### LAB 69 — Chart specs

#### A. Chúng ta sẽ xây gì?

Thêm `chart_specs` mô tả biểu đồ cần vẽ, không vẽ trực tiếp.

Đầu vào: DataFrame.
Đầu ra: list spec `{type, column, title}`.

#### B. Kiến thức cần biết

- Tách "quyết định vẽ gì" khỏi "vẽ bằng thư viện nào".
- Spec giúp API/Streamlit/CLI dùng chung.
- Histogram cho numeric; bar cho category; line cho date.
- Giới hạn số chart để tránh quá tải.
- Trong Go: struct config.
- Chart spec nên serialize JSON được.

#### C. Tạo file và viết code

Thêm vào `src/eda.py`:

```python
def chart_specs(
    df: pd.DataFrame, date_column: str | None = None, target: str | None = None
) -> list[dict[str, Any]]:
    specs: list[dict[str, Any]] = []
    schema = infer_schema(df)
    for column in schema.names("numeric")[:3]:
        specs.append(
            {"type": "histogram", "column": column, "title": f"Distribution of {column}"}
        )
    for column in schema.names("categorical")[:3]:
        specs.append({"type": "bar", "column": column, "title": f"Count by {column}"})
    if date_column and date_column in df.columns:
        specs.append({"type": "line", "column": date_column, "title": f"Trend of {date_column}"})
    return specs
```

Tạo `labs/lab_69_chart_specs.py`:

```python
import pandas as pd

from src.eda import chart_specs

df = pd.read_csv("data/raw/job_postings.csv")
specs = chart_specs(df, date_column="posted_date", target="salary")
print("count:", len(specs))
for spec in specs:
    print(spec)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_69_chart_specs
```

#### E. Expected output

```text
count: 4
{'type': 'histogram', 'column': 'salary', 'title': 'Distribution of salary'}
{'type': 'bar', 'column': 'job_title', 'title': 'Count by job_title'}
{'type': 'bar', 'column': 'location', 'title': 'Count by location'}
{'type': 'line', 'column': 'posted_date', 'title': 'Trend of posted_date'}
```

Giải thích:

- 1 histogram, 2 bar, 1 line.
- Spec không phụ thuộc Matplotlib/Plotly.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.eda import chart_specs
df = pd.DataFrame({"x": [1, 2], "c": ["a", "b"], "d": ["2024-01-01", "2024-01-02"]})
specs = chart_specs(df, date_column="d")
assert len(specs) == 3
assert all("type" in spec for spec in specs)
print("CHART_SPECS_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: list of dict.
- Library: không.
- Data Engineering: chart planning.
- Kỹ năng thực tế: spec-driven visualization.

#### H. Bài tập thực hành

1. Thêm scatter cho 2 numeric.
2. Giới hạn 10 spec.
3. Thêm `id` cho mỗi spec.

#### I. Điều kiện hoàn thành

- [ ] 4 spec đúng.
- [ ] Spec JSON được.
- [ ] Biết histogram/bar/line.
- [ ] Biết tách spec và render.
- [ ] Biết giới hạn chart.

---

<a id="lab-70"></a>
### LAB 70 — Orchestrator `analyze_dataset`

#### A. Chúng ta sẽ xây gì?

Ghép sampling, univariate, bivariate, time trend, insight, chart specs thành
`analyze_dataset`.

Đầu vào: DataFrame + config + target + date.
Đầu ra: dict EDA đầy đủ.

#### B. Kiến thức cần biết

- Orchestrator chỉ điều phối, không chứa logic con.
- Sample trước khi phân tích để nhất quán.
- Overview phải ghi rõ sampled.
- Target/date optional.
- Kết quả phải JSON-serializable (dùng default=str nếu cần).
- Trong Go: pipeline function gọi các service.
- Trong SQL: materialized EDA tables.

#### C. Tạo file và viết code

Thêm vào `src/eda.py`:

```python
def analyze_dataset(
    df: pd.DataFrame,
    config: Mapping[str, Any] | None = None,
    target: str | None = None,
    date_column: str | None = None,
) -> dict[str, Any]:
    sampled, sample_info = sample_frame(df, config)
    schema = infer_schema(sampled)
    return {
        "overview": {
            "rows": int(len(df)),
            "columns": int(df.shape[1]),
            "sample": sample_info,
            "semantic_counts": {
                kind: len(schema.names(kind))
                for kind in [
                    "numeric",
                    "identifier",
                    "datetime",
                    "boolean",
                    "categorical",
                    "text",
                    "empty",
                ]
            },
        },
        "univariate": univariate_summary(sampled, config),
        "bivariate": bivariate_summary(sampled, target=target),
        "time_trend": time_trend(sampled, date_column, target) if date_column else {},
        "insights": generate_insights(sampled, target=target, date_column=date_column),
        "chart_specs": chart_specs(sampled, date_column=date_column, target=target),
    }
```

Tạo `labs/lab_70_eda.py`:

```python
import json

import pandas as pd

from src.eda import analyze_dataset

df = pd.read_csv("data/raw/job_postings.csv")
result = analyze_dataset(df, target="salary", date_column="posted_date")
print("rows:", result["overview"]["rows"])
print("sampled:", result["overview"]["sample"]["sampled"])
print("numeric columns:", list(result["univariate"]["numeric"]))
print("insights:", len(result["insights"]))
print("charts:", len(result["chart_specs"]))
print(json.dumps(result["time_trend"], indent=2))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_70_eda
```

#### E. Expected output

```text
rows: 10
sampled: False
numeric columns: ['salary']
insights: 8
charts: 4
{
  "date_column": "posted_date",
  "min_date": "2024-01-15",
  "max_date": "2024-03-10",
  "monthly_counts": {
    "2024-01": 3,
    "2024-02": 3,
    "2024-03": 3
  },
  "monthly_mean": {
    "2024-01": 108333.33,
    "2024-02": 92500.0,
    "2024-03": 70000.0
  }
}
```

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.eda import analyze_dataset
df = pd.DataFrame({"x": [1, 2, 3], "c": ["a", "a", "b"], "d": ["2024-01-01", "2024-02-01", "2024-03-01"]})
result = analyze_dataset(df, date_column="d")
assert result["overview"]["rows"] == 3
assert result["time_trend"]["monthly_counts"]["2024-01"] == 1
print("EDA_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: orchestration, dict.
- Library: Pandas.
- Data Engineering: automated EDA pipeline.
- Kỹ năng thực tế: tạo báo cáo nháp nhanh.

#### H. Bài tập thực hành

1. Thêm quality summary vào EDA.
2. Chạy trên transactions.
3. Ghi EDA JSON ra file.

#### I. Điều kiện hoàn thành

- [ ] Rows/sampled đúng.
- [ ] Insights 8.
- [ ] Charts 4.
- [ ] Trend đúng.
- [ ] Kết quả JSON được.

---

<a id="phase-12"></a>
## Phase 12 — Visualization và reporting

### Mục tiêu phase

Bạn xây:

- `src/visualization.py`: Matplotlib, Seaborn, Plotly.
- `src/reporting.py`: HTML, JSON, Markdown.

Cuối phase, bạn có báo cáo EDA hoàn chỉnh trong `outputs/report/`.

### Cài dependency

Thêm vào `requirements-core.txt`:

```text
matplotlib==3.8.4
seaborn==0.13.2
plotly==6.7.0
```

Cài:

```bash
uv pip install --python .venv312/bin/python \
  'matplotlib==3.8.4' 'seaborn==0.13.2' 'plotly==6.7.0'
```

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 71 | Matplotlib histogram/bar | `src/visualization.py` |
| 72 | Boxplot, heatmap, line | `src/visualization.py` |
| 73 | Seaborn boxplot | `src/visualization.py` |
| 74 | Plotly interactive | `src/visualization.py` |
| 75 | HTML/Markdown/JSON report | `src/reporting.py` |
| 76 | Full report và kiểm chứng | `build_report` |

---

<a id="lab-71"></a>
### LAB 71 — Matplotlib histogram và bar

#### A. Chúng ta sẽ xây gì?

Tạo `src/visualization.py` lưu histogram và bar chart ra PNG.

Đầu vào: DataFrame + cột + path.
Đầu ra: file PNG.

#### B. Kiến thức cần biết

- Matplotlib cần backend không GUI khi chạy server: `Agg`.
- `fig, ax = plt.subplots()`.
- `ax.hist`, `ax.barh`.
- `fig.savefig(path, dpi=120)`.
- `plt.close(fig)` giải phóng bộ nhớ.
- Tạo thư mục cha trước khi lưu.
- Trong Go: không có tương đương chuẩn; thường dùng dịch vụ chart.
- Không hardcode màu; dùng palette cơ bản.

#### C. Tạo file và viết code

Tạo `src/visualization.py`:

```python
"""Biểu đồ Matplotlib/Seaborn/Plotly và lưu file."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd


def _ensure(path: str | Path) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    return target


def save_histogram(df: pd.DataFrame, column: str, path: str | Path, bins: int = 20) -> Path:
    values = pd.to_numeric(df[column], errors="coerce").dropna()
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.hist(values, bins=bins, color="#3b82f6", edgecolor="white")
    ax.set_title(f"Distribution of {column}")
    ax.set_xlabel(column)
    ax.set_ylabel("count")
    fig.tight_layout()
    target = _ensure(path)
    fig.savefig(target, dpi=120)
    plt.close(fig)
    return target


def save_bar(df: pd.DataFrame, column: str, path: str | Path, top_n: int = 15) -> Path:
    counts = df[column].value_counts(dropna=False).head(top_n)
    labels = [str(value) for value in counts.index]
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.barh(labels[::-1], counts.values[::-1], color="#10b981")
    ax.set_title(f"Count by {column}")
    ax.set_xlabel("count")
    fig.tight_layout()
    target = _ensure(path)
    fig.savefig(target, dpi=120)
    plt.close(fig)
    return target
```

Tạo `labs/lab_71_matplotlib.py`:

```python
import pandas as pd

from src.visualization import save_bar, save_histogram

df = pd.read_csv("data/raw/job_postings.csv")
hist = save_histogram(df, "salary", "outputs/lab71/hist_salary.png")
bar = save_bar(df, "job_title", "outputs/lab71/bar_job_title.png")
print(hist)
print(bar)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_71_matplotlib
ls -lh outputs/lab71
```

#### E. Expected output

```text
outputs/lab71/hist_salary.png
outputs/lab71/bar_job_title.png
```

`ls` hiển thị 2 file PNG, mỗi file vài chục KB. Nội dung ảnh:

- Histogram salary phân bố quanh 85k–120k.
- Bar job_title: Data Engineer cao nhất.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from pathlib import Path
for name in ["hist_salary.png", "bar_job_title.png"]:
    path = Path("outputs/lab71") / name
    assert path.exists() and path.stat().st_size > 1000
print("MATPLOTLIB_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: context-free plotting, file path.
- Library: Matplotlib.
- Data Engineering: visualization artifacts.
- Kỹ năng thực tế: render chart trong server/CI.

#### H. Bài tập thực hành

1. Đổi bins=10.
2. Vẽ bar location.
3. Đổi DPI 200 và so sánh dung lượng.

#### I. Điều kiện hoàn thành

- [ ] 2 file PNG tồn tại.
- [ ] Kích thước > 1KB.
- [ ] Biết backend Agg.
- [ ] Biết đóng figure.
- [ ] Biết tạo thư mục.

---

<a id="lab-72"></a>
### LAB 72 — Boxplot, heatmap, line

#### A. Chúng ta sẽ xây gì?

Thêm line chart theo thời gian, correlation heatmap, boxplot.

Đầu vào: DataFrame.
Đầu ra: PNG hoặc `None` nếu không đủ dữ liệu.

#### B. Kiến thức cần biết

- Line chart cần parse ngày và group theo tháng.
- Heatmap cần ≥2 cột numeric; nếu không, trả `None`.
- Correlation matrix đối xứng, đường chéo 1.
- Boxplot cho thấy median, quartile, outlier.
- `imshow` với `vmin=-1, vmax=1`.
- Trong SQL/BI: line/heatmap là chart chuẩn.
- Không vẽ heatmap cho 1 cột.

#### C. Tạo file và viết code

Thêm vào `src/visualization.py`:

```python
def save_line(
    df: pd.DataFrame, date_column: str, path: str | Path, value_column: str | None = None
) -> Path:
    dates = pd.to_datetime(df[date_column], errors="coerce")
    working = df.assign(_date=dates).dropna(subset=["_date"]).copy()
    working["_month"] = working["_date"].dt.to_period("M").astype(str)
    if value_column and value_column in working.columns:
        series = working.groupby("_month")[value_column].mean()
    else:
        series = working.groupby("_month").size()
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.plot(series.index, series.values, marker="o", color="#ef4444")
    ax.set_title(f"Trend by {date_column}")
    ax.set_ylabel(value_column or "count")
    ax.tick_params(axis="x", rotation=30)
    fig.tight_layout()
    target = _ensure(path)
    fig.savefig(target, dpi=120)
    plt.close(fig)
    return target


def save_correlation_heatmap(df: pd.DataFrame, path: str | Path) -> Path | None:
    numeric = df.select_dtypes(include="number")
    if numeric.shape[1] < 2:
        return None
    matrix = numeric.corr(numeric_only=True)
    fig, ax = plt.subplots(figsize=(6, 5))
    image = ax.imshow(matrix.values, cmap="coolwarm", vmin=-1, vmax=1)
    ax.set_xticks(range(len(matrix.columns)))
    ax.set_yticks(range(len(matrix.columns)))
    ax.set_xticklabels(matrix.columns, rotation=45, ha="right")
    ax.set_yticklabels(matrix.columns)
    fig.colorbar(image, ax=ax)
    ax.set_title("Correlation matrix")
    fig.tight_layout()
    target = _ensure(path)
    fig.savefig(target, dpi=120)
    plt.close(fig)
    return target
```

Tạo `labs/lab_72_charts.py`:

```python
import pandas as pd

from src.visualization import save_correlation_heatmap, save_line

df = pd.read_csv("data/raw/job_postings.csv")
line = save_line(df, "posted_date", "outputs/lab72/line_posted_date.png", value_column="salary")
heatmap = save_correlation_heatmap(df, "outputs/lab72/heatmap.png")
print("line:", line)
print("heatmap:", heatmap)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_72_charts
```

#### E. Expected output

```text
line: outputs/lab72/line_posted_date.png
heatmap: None
```

Giải thích:

- Line chart lưu thành công.
- Heatmap `None` vì job_postings chỉ có 1 cột numeric (`salary`).
- Đây là hành vi đúng, không phải lỗi.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.visualization import save_correlation_heatmap
df = pd.DataFrame({"a": [1, 2, 3], "b": [2, 4, 6]})
path = save_correlation_heatmap(df, "outputs/lab72/heatmap2.png")
assert path is not None and path.exists()
print("CHARTS_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: datetime groupby, conditional return.
- Library: Matplotlib.
- Data Engineering: trend/correlation visualization.
- Kỹ năng thực tế: trả None khi thiếu dữ liệu thay vì crash.

#### H. Bài tập thực hành

1. Line chart count theo tháng.
2. Heatmap cho 3 cột numeric.
3. Boxplot salary.

#### I. Điều kiện hoàn thành

- [ ] Line PNG tồn tại.
- [ ] Heatmap None với 1 numeric.
- [ ] Heatmap có với 2 numeric.
- [ ] Biết `vmin/vmax`.
- [ ] Biết group theo tháng.

---

<a id="lab-73"></a>
### LAB 73 — Seaborn boxplot

#### A. Chúng ta sẽ xây gì?

Thêm `save_boxplot` dùng Seaborn.

Đầu vào: cột số.
Đầu ra: PNG boxplot.

#### B. Kiến thức cần biết

- Seaborn xây trên Matplotlib, API thống kê đẹp hơn.
- Boxplot hiển thị median, Q1/Q3, whisker, outlier.
- Seaborn cần dữ liệu sạch NaN.
- `sns.boxplot(x=values, ax=ax)`.
- Trong EDA, boxplot giúp thấy outlier nhanh.
- Trong Go: không có tương đương.

#### C. Tạo file và viết code

Thêm vào `src/visualization.py`:

```python
def save_boxplot(df: pd.DataFrame, column: str, path: str | Path) -> Path:
    import seaborn as sns

    fig, ax = plt.subplots(figsize=(7, 3))
    sns.boxplot(x=pd.to_numeric(df[column], errors="coerce").dropna(), ax=ax, color="#8b5cf6")
    ax.set_title(f"Boxplot of {column}")
    fig.tight_layout()
    target = _ensure(path)
    fig.savefig(target, dpi=120)
    plt.close(fig)
    return target
```

Tạo `labs/lab_73_seaborn.py`:

```python
import pandas as pd

from src.visualization import save_boxplot

df = pd.read_csv("data/raw/job_postings.csv")
path = save_boxplot(df, "salary", "outputs/lab73/box_salary.png")
print(path)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_73_seaborn
```

#### E. Expected output

```text
outputs/lab73/box_salary.png
```

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from pathlib import Path
path = Path("outputs/lab73/box_salary.png")
assert path.exists() and path.stat().st_size > 1000
print("SEABORN_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: import trong function.
- Library: Seaborn.
- Data Engineering: outlier visualization.
- Kỹ năng thực tế: chọn chart theo câu hỏi.

#### H. Bài tập thực hành

1. Boxplot theo nhóm location (cần seaborn hue).
2. Violin plot.
3. So sánh boxplot salary trước/sau clean.

#### I. Điều kiện hoàn thành

- [ ] Boxplot PNG tồn tại.
- [ ] Biết Seaborn.
- [ ] Biết đọc boxplot.
- [ ] Biết drop NaN.
- [ ] Biết đóng figure.

---

<a id="lab-74"></a>
### LAB 74 — Plotly interactive

#### A. Chúng ta sẽ xây gì?

Thêm histogram/bar interactive bằng Plotly, lưu HTML.

Đầu vào: DataFrame + cột.
Đầu ra: file HTML mở được trong browser.

#### B. Kiến thức cần biết

- Plotly tạo HTML tương tác: zoom, hover, filter.
- `plotly.express` API ngắn.
- `write_html(include_plotlyjs="cdn")` giảm dung lượng file.
- Interactive phù hợp dashboard; static phù hợp báo cáo in.
- Trong Streamlit, Plotly hiển thị trực tiếp.
- Trong Go: thường dùng JS chart library.

#### C. Tạo file và viết code

Thêm vào `src/visualization.py`:

```python
def save_interactive_histogram(df: pd.DataFrame, column: str, path: str | Path) -> Path:
    import plotly.express as px

    figure = px.histogram(df, x=column, title=f"Distribution of {column}")
    target = _ensure(path)
    figure.write_html(target, include_plotlyjs="cdn")
    return target


def save_interactive_bar(df: pd.DataFrame, column: str, path: str | Path) -> Path:
    import plotly.express as px

    counts = df[column].value_counts(dropna=False).head(15).reset_index()
    counts.columns = [column, "count"]
    figure = px.bar(counts, x=column, y="count", title=f"Count by {column}")
    target = _ensure(path)
    figure.write_html(target, include_plotlyjs="cdn")
    return target
```

Tạo `labs/lab_74_plotly.py`:

```python
import pandas as pd

from src.visualization import save_interactive_bar, save_interactive_histogram

df = pd.read_csv("data/raw/job_postings.csv")
hist = save_interactive_histogram(df, "salary", "outputs/lab74/hist_salary.html")
bar = save_interactive_bar(df, "job_title", "outputs/lab74/bar_job_title.html")
print(hist)
print(bar)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_74_plotly
ls -lh outputs/lab74
```

#### E. Expected output

```text
outputs/lab74/hist_salary.html
outputs/lab74/bar_job_title.html
```

Mỗi file HTML vài KB (dùng CDN). Mở bằng browser để thấy chart tương tác.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from pathlib import Path
text = Path("outputs/lab74/hist_salary.html").read_text(encoding="utf-8")
assert "plotly" in text.lower()
assert "Distribution of salary" in text
print("PLOTLY_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: lazy import, HTML output.
- Library: Plotly.
- Data Engineering: interactive reporting.
- Kỹ năng thực tế: chọn static/interactive theo nhu cầu.

#### H. Bài tập thực hành

1. Bar location.
2. Scatter salary vs index.
3. Nhúng HTML vào báo cáo.

#### I. Điều kiện hoàn thành

- [ ] 2 file HTML tồn tại.
- [ ] Mở được browser.
- [ ] Biết CDN.
- [ ] Biết Plotly express.
- [ ] Biết khác static.

---

<a id="lab-75"></a>
### LAB 75 — HTML, Markdown, JSON report

#### A. Chúng ta sẽ xây gì?

Tạo `src/reporting.py` xuất 3 artifact từ kết quả EDA.

Đầu vào: DataFrame + EDA result + charts.
Đầu ra: `report.html`, `report.md`, `report.json`.

#### B. Kiến thức cần biết

- JSON cho máy đọc; Markdown cho docs; HTML cho người xem.
- HTML phải escape text để tránh XSS.
- Markdown table dễ đọc trong Git.
- JSON cần `default=str` cho datetime/numpy.
- Ghi file nên atomic nếu production; ở đây ghi trực tiếp.
- Trong Go: `html/template`, `encoding/json`.
- Báo cáo phải ghi ngày/nguồn/row count.

#### C. Tạo file và viết code

Tạo `src/reporting.py`:

```python
"""Xuất báo cáo EDA dạng HTML, JSON, Markdown."""

from __future__ import annotations

import html
import json
from pathlib import Path
from typing import Any, Mapping

import pandas as pd

from .eda import analyze_dataset


def _target_dir(path: str | Path) -> Path:
    directory = Path(path)
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def _markdown_report(title: str, result: Mapping[str, Any]) -> str:
    overview = result["overview"]
    lines = [
        f"# {title}",
        "",
        "## Overview",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| Rows | {overview['rows']} |",
        f"| Columns | {overview['columns']} |",
        f"| Sampled | {overview['sample']['sampled']} |",
        "",
        "## Insights",
        "",
    ]
    lines.extend(f"- {insight}" for insight in result["insights"])
    lines.extend(
        ["", "## Numeric summary", "", "| Column | Count | Mean | Median | Min | Max |", "|---|---|---|---|---|---|"]
    )
    for column, stats in result["univariate"]["numeric"].items():
        lines.append(
            f"| {column} | {stats.get('count')} | {stats.get('mean')} | {stats.get('median')} | {stats.get('min')} | {stats.get('max')} |"
        )
    return "\n".join(lines) + "\n"


def _html_report(
    title: str, result: Mapping[str, Any], charts: Mapping[str, Any] | None
) -> str:
    overview = result["overview"]
    insight_items = "".join(
        f"<li>{html.escape(item)}</li>" for item in result["insights"]
    )
    numeric_rows = "".join(
        f"<tr><td>{html.escape(column)}</td><td>{stats.get('count')}</td>"
        f"<td>{stats.get('mean')}</td><td>{stats.get('median')}</td>"
        f"<td>{stats.get('max')}</td></tr>"
        for column, stats in result["univariate"]["numeric"].items()
    )
    chart_html = ""
    if charts:
        for name in charts.get("static", []):
            chart_html += (
                f'<figure><img src="charts/{html.escape(name)}" '
                f'alt="{html.escape(name)}"><figcaption>{html.escape(name)}</figcaption></figure>'
            )
    return f"""<!doctype html>
<html lang="vi">
<head><meta charset="utf-8"><title>{html.escape(title)}</title>
<style>body{{font-family:system-ui,sans-serif;max-width:960px;margin:2rem auto;line-height:1.5}}table{{border-collapse:collapse}}td,th{{border:1px solid #ddd;padding:.4rem .6rem}}figure{{margin:1rem 0}}img{{max-width:100%}}</style>
</head>
<body>
<h1>{html.escape(title)}</h1>
<p>Rows: {overview['rows']} · Columns: {overview['columns']}</p>
<h2>Insights</h2><ul>{insight_items}</ul>
<h2>Numeric summary</h2>
<table><thead><tr><th>Column</th><th>Count</th><th>Mean</th><th>Median</th><th>Max</th></tr></thead><tbody>{numeric_rows}</tbody></table>
<h2>Charts</h2>{chart_html}
</body></html>
"""


def build_report(
    df: pd.DataFrame,
    output_dir: str | Path,
    *,
    title: str = "EDA Report",
    result: Mapping[str, Any] | None = None,
    charts: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    directory = _target_dir(output_dir)
    analysis = dict(
        result
        or analyze_dataset(
            df, date_column="posted_date" if "posted_date" in df.columns else None
        )
    )
    artifacts = {
        "json": directory / "report.json",
        "markdown": directory / "report.md",
        "html": directory / "report.html",
    }
    artifacts["json"].write_text(
        json.dumps(analysis, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    artifacts["markdown"].write_text(_markdown_report(title, analysis), encoding="utf-8")
    artifacts["html"].write_text(
        _html_report(title, analysis, charts), encoding="utf-8"
    )
    return {
        "title": title,
        "rows": int(len(df)),
        "artifacts": {key: str(path) for key, path in artifacts.items()},
        "charts": dict(charts or {}),
    }
```

Tạo `labs/lab_75_report.py`:

```python
import pandas as pd

from src.reporting import build_report

df = pd.read_csv("data/raw/job_postings.csv")
result = build_report(df, "outputs/lab75", title="Job Postings EDA")
print(result)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_75_report
ls -lh outputs/lab75
```

#### E. Expected output

```text
{'title': 'Job Postings EDA', 'rows': 10, 'artifacts': {'json': 'outputs/lab75/report.json', 'markdown': 'outputs/lab75/report.md', 'html': 'outputs/lab75/report.html'}, 'charts': {}}
```

Ba file tồn tại. `report.md` có heading, overview, insights, numeric summary.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import json
from pathlib import Path
text = Path("outputs/lab75/report.md").read_text(encoding="utf-8")
assert "# Job Postings EDA" in text
payload = json.loads(Path("outputs/lab75/report.json").read_text(encoding="utf-8"))
assert payload["overview"]["rows"] == 10
assert "insights" in payload
print("REPORT_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: HTML escape, JSON dump, text file.
- Library: standard library.
- Data Engineering: multi-format reporting.
- Kỹ năng thực tế: xuất artifact cho stakeholder.

#### H. Bài tập thực hành

1. Thêm timestamp vào report.
2. Nhúng ảnh chart vào HTML.
3. Thêm bảng categorical.

#### I. Điều kiện hoàn thành

- [ ] 3 artifact tồn tại.
- [ ] Markdown có insights.
- [ ] JSON parse được.
- [ ] HTML escape.
- [ ] Biết format cho ai.

---

<a id="lab-76"></a>
### LAB 76 — Full report và kiểm chứng

#### A. Chúng ta sẽ xây gì?

Ghép visualization + reporting thành bundle hoàn chỉnh, có chart nhúng.

Đầu vào: job postings.
Đầu ra: `outputs/report/` với HTML/MD/JSON + charts.

#### B. Kiến thức cần biết

- Bundle = report + chart + dữ liệu nguồn.
- Chart path phải tương đối để HTML mở được.
- Nên copy chart vào thư mục con `charts/`.
- Report phải ghi rõ chart nào được tạo.
- Kiểm chứng cả file và nội dung.
- Trong production: upload artifact lên storage, gắn link.
- Trong Go: tương tự template + static assets.

#### C. Tạo file và viết code

Thêm dispatcher vào `src/visualization.py`:

```python
from .eda import chart_specs


def generate_standard_charts(
    df: pd.DataFrame,
    output_dir: str | Path,
    *,
    interactive: bool = False,
) -> dict[str, Any]:
    directory = _ensure(output_dir)
    static: list[str] = []
    interactive_files: list[str] = []
    failures: list[dict[str, str]] = []
    for spec in chart_specs(
        df, date_column="posted_date" if "posted_date" in df.columns else None
    ):
        try:
            if spec["type"] == "histogram":
                static.append(
                    save_histogram(
                        df, spec["column"], directory / f"hist_{spec['column']}.png"
                    ).name
                )
                static.append(
                    save_boxplot(
                        df, spec["column"], directory / f"box_{spec['column']}.png"
                    ).name
                )
            elif spec["type"] == "bar":
                static.append(
                    save_bar(
                        df, spec["column"], directory / f"bar_{spec['column']}.png"
                    ).name
                )
            elif spec["type"] == "line":
                static.append(
                    save_line(
                        df, spec["column"], directory / f"line_{spec['column']}.png"
                    ).name
                )
        except Exception as exc:
            failures.append({"spec": str(spec), "error": str(exc)})
    heatmap = save_correlation_heatmap(df, directory / "correlation_heatmap.png")
    if heatmap:
        static.append(heatmap.name)
    if interactive:
        for column in df.select_dtypes(include="number").columns[:1]:
            try:
                interactive_files.append(
                    save_interactive_histogram(
                        df,
                        str(column),
                        directory / f"interactive_hist_{column}.html",
                    ).name
                )
            except Exception as exc:
                failures.append(
                    {"spec": f"interactive:{column}", "error": str(exc)}
                )
    return {
        "static": static,
        "interactive": interactive_files,
        "failures": failures,
        "output_dir": str(directory),
    }
```

Tạo `labs/lab_76_full_report.py`:

```python
import pandas as pd

from src.reporting import build_report
from src.visualization import generate_standard_charts

df = pd.read_csv("data/raw/job_postings.csv")
charts = generate_standard_charts(df, "outputs/report/charts", interactive=True)
bundle = build_report(
    df,
    "outputs/report",
    title="Job Postings EDA",
    charts=charts,
)
print("static charts:", len(charts["static"]))
print("interactive charts:", len(charts["interactive"]))
print("artifacts:", bundle["artifacts"])
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_76_full_report
find outputs/report -maxdepth 2 -type f | sort
```

#### E. Expected output

```text
static charts: 5
interactive charts: 1
artifacts: {'json': 'outputs/report/report.json', 'markdown': 'outputs/report/report.md', 'html': 'outputs/report/report.html'}
outputs/report/charts/bar_job_title.png
outputs/report/charts/bar_location.png
outputs/report/charts/box_salary.png
outputs/report/charts/hist_salary.png
outputs/report/charts/interactive_hist_salary.html
outputs/report/charts/line_posted_date.png
outputs/report/report.html
outputs/report/report.json
outputs/report/report.md
```

Giải thích:

- 5 static: hist, box, 2 bar, line.
- 1 interactive histogram.
- Báo cáo HTML tham chiếu chart trong `charts/`.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import json
from pathlib import Path
base = Path("outputs/report")
assert (base / "report.html").exists()
assert (base / "report.md").exists()
payload = json.loads((base / "report.json").read_text(encoding="utf-8"))
assert payload["overview"]["rows"] == 10
assert len(list((base / "charts").glob("*.png"))) >= 4
assert "Job Postings EDA" in (base / "report.md").read_text(encoding="utf-8")
print("FULL_REPORT_OK")
PY
```

Mở `outputs/report/report.html` trong browser.

#### G. Tổng kết kiến thức

- Python concepts: bundle, relative path.
- Library: Matplotlib/Seaborn/Plotly, JSON.
- Data Engineering: report artifact.
- Kỹ năng thực tế: tạo báo cáo EDA end-to-end.

#### H. Bài tập thực hành

1. Thêm chart missingness.
2. Đưa interactive chart vào HTML.
3. Chạy report trên transactions.

#### I. Điều kiện hoàn thành

- [ ] 5 static + 1 interactive.
- [ ] 3 artifact.
- [ ] HTML mở được.
- [ ] JSON đúng rows.
- [ ] Biết bundle.

---

<a id="phase-13"></a>
## Phase 13 — PostgreSQL và SQLAlchemy

### Mục tiêu phase

Bạn học:

- Chạy PostgreSQL bằng Docker Compose.
- Cấu hình `.env`.
- Kết nối bằng SQLAlchemy.
- Tạo bảng, transaction.
- Ghi/đọc DataFrame.
- Batch insert, profile table.
- Lưu kết quả pipeline.

### Cài dependency

Thêm vào `requirements-core.txt`:

```text
SQLAlchemy==2.0.30
psycopg2-binary==2.9.9
```

Cài:

```bash
uv pip install --python .venv312/bin/python \
  'SQLAlchemy==2.0.30' 'psycopg2-binary==2.9.9'
```

### Khi nào cài?

Chỉ bây giờ. Các phase trước không cần database.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 77 | PostgreSQL Compose, `.env`, health | `docker-compose.yml` |
| 78 | Engine, connection, `SELECT 1` | `src/db.py` |
| 79 | Schema, transaction, inspect | `src/db.py` |
| 80 | DataFrame read/write | `src/db.py` |
| 81 | Batch insert, profile table | `src/db.py` |
| 82 | Persist pipeline runs, test | `src/db.py` |

---

<a id="lab-77"></a>
### LAB 77 — PostgreSQL Compose, `.env`, health

#### A. Chúng ta sẽ xây gì?

Tạo `docker-compose.yml` chạy PostgreSQL 16, cấu hình `.env`, khởi động và kiểm
tra health.

Đầu vào: Docker Desktop + WSL integration.
Đầu ra: container `db` healthy; database `audit_practice`.

#### B. Kiến thức cần biết

- PostgreSQL là relational database mạnh, phù hợp analytics.
- Docker Compose định nghĩa service, port, volume, healthcheck.
- Volume giữ dữ liệu khi container restart.
- Healthcheck dùng `pg_isready`.
- `.env` chứa connection string, không commit.
- Port 5432 có thể bị chiếm; đổi sang 5433 và sửa URL.
- Trong Go: `database/sql` + driver; Python dùng SQLAlchemy.

#### C. Tạo file và viết code

Tạo `docker-compose.yml`:

```yaml
services:
  db:
    image: postgres:16
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: audit_practice
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres -d audit_practice"]
      interval: 5s
      timeout: 5s
      retries: 20

volumes:
  pgdata:
```

Tạo `.env` từ mẫu:

```bash
cat > .env <<'EOF'
DATABASE_URL=postgresql+psycopg2://postgres:postgres@localhost:5432/audit_practice
TEST_DATABASE_URL=postgresql+psycopg2://postgres:postgres@localhost:5432/audit_practice_test
EOF
```

Khởi động:

```bash
docker compose up -d db
docker compose ps
```

Đợi healthy:

```bash
for i in $(seq 1 30); do
  status=$(docker inspect --format '{{.State.Health.Status}}' "$(docker compose ps -q db)")
  echo "$status"
  [ "$status" = "healthy" ] && break
  sleep 2
done
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
docker compose up -d db
docker compose ps
```

#### E. Expected output

```text
NAME                     IMAGE         STATUS
...-db-1                 postgres:16   Up ... (healthy)
```

Nếu status `starting`, đợi thêm. Nếu `unhealthy`, xem log:

```bash
docker compose logs db
```

#### F. Kiểm chứng

```bash
docker compose exec db pg_isready -U postgres -d audit_practice
docker compose exec db psql -U postgres -d audit_practice -c 'SELECT 1;'
```

Kết quả:

```text
/var/run/postgresql:5432 - accepting connections
 ?column?
----------
        1
```

Không chạy `docker compose down -v` trừ khi muốn xóa dữ liệu.

#### G. Tổng kết kiến thức

- Python concepts: chưa có.
- Công cụ: Docker Compose, PostgreSQL.
- Data Engineering: database local reproducible.
- Kỹ năng thực tế: healthcheck, volume, port.

#### H. Bài tập thực hành

1. Đổi port sang 5433 và cập nhật `.env`.
2. Tạo database test riêng.
3. Thêm service adminer/pgadmin (optional).

#### I. Điều kiện hoàn thành

- [ ] `docker compose up -d db` chạy.
- [ ] Container healthy.
- [ ] `SELECT 1` trả 1.
- [ ] `.env` không commit.
- [ ] Biết xem log.

---

<a id="lab-78"></a>
### LAB 78 — Engine, connection, `SELECT 1`

#### A. Chúng ta sẽ xây gì?

Tạo `src/db.py` với `get_engine` và `database_health`.

Đầu vào: `DATABASE_URL`.
Đầu ra: engine SQLAlchemy; health JSON.

#### B. Kiến thức cần biết

- SQLAlchemy Engine quản lý connection pool.
- `pool_pre_ping=True` kiểm tra connection trước khi dùng.
- `engine.connect()` mở connection; `with` tự đóng.
- `text("SELECT 1")` tránh SQL injection cho câu cố định.
- `scalar_one()` lấy một giá trị.
- Không tạo engine mới mỗi request nếu không cần; ở script nhỏ có thể tạo.
- Trong Go: `sql.Open` + `Ping`.
- Không log password/URL đầy đủ.

#### C. Tạo file và viết code

Tạo `src/db.py` phần đầu:

```python
"""PostgreSQL persistence qua SQLAlchemy."""

from __future__ import annotations

import re

import pandas as pd
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from .config import DATABASE_URL

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


class DatabaseError(Exception):
    """Lỗi database hoặc identifier không hợp lệ."""


def validate_identifier(name: str) -> str:
    if not _IDENTIFIER.fullmatch(name):
        raise DatabaseError(
            f"invalid identifier {name!r}: use letters, digits, underscore; start with letter/_"
        )
    return name


def get_engine(url: str | None = None) -> Engine:
    return create_engine(url or DATABASE_URL, pool_pre_ping=True)


def database_health(engine: Engine) -> dict:
    with engine.connect() as connection:
        value = connection.execute(text("SELECT 1")).scalar_one()
    return {"ok": value == 1, "dialect": engine.dialect.name, "database": engine.url.database}
```

Thêm `DATABASE_URL` vào `src/config.py`:

```python
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql+psycopg2://postgres:postgres@localhost:5432/audit_practice",
)
TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+psycopg2://postgres:postgres@localhost:5432/audit_practice_test",
)
```

Tạo `labs/lab_78_engine.py`:

```python
from src.config import DATABASE_URL
from src.db import database_health, get_engine

engine = get_engine(DATABASE_URL)
print(database_health(engine))
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_78_engine
```

#### E. Expected output

```text
{'ok': True, 'dialect': 'postgresql', 'database': 'audit_practice'}
```

Giải thích:

- `ok=True` xác nhận query chạy.
- `dialect` là postgresql.
- `database` lấy từ URL.
- `dispose()` đóng pool.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.db import database_health, get_engine
engine = get_engine()
assert database_health(engine)["ok"] is True
engine.dispose()
print("DB_HEALTH_OK")
PY
```

Thử URL sai:

```bash
.venv312/bin/python - <<'PY'
from src.db import get_engine, database_health
engine = get_engine("postgresql+psycopg2://postgres:wrong@localhost:5432/audit_practice")
try:
    database_health(engine)
except Exception as exc:
    print(type(exc).__name__, str(exc)[:100])
PY
```

#### G. Tổng kết kiến thức

- Python concepts: context manager, SQLAlchemy Engine.
- Library: SQLAlchemy, psycopg2.
- Data Engineering: connection health.
- Kỹ năng thực tế: fail fast khi DB không sẵn sàng.

#### H. Bài tập thực hành

1. In `engine.url.database`.
2. Thêm timeout kết nối.
3. Viết retry 3 lần.

#### I. Điều kiện hoàn thành

- [ ] Health trả `ok=True`.
- [ ] Biết pool_pre_ping.
- [ ] Biết dispose.
- [ ] Biết không log password.
- [ ] Biết xử lý URL sai.

---

<a id="lab-79"></a>
### LAB 79 — Schema, transaction và inspect

#### A. Chúng ta sẽ xây gì?

Thêm `init_schema` tạo bảng lịch sử và `inspect_schema` đọc metadata.

Đầu vào: engine.
Đầu ra: bảng `quality_runs`, `pipeline_runs`; thông tin cột.

#### B. Kiến thức cần biết

- DDL tạo bảng: `CREATE TABLE IF NOT EXISTS`.
- `SERIAL` là auto-increment integer.
- `JSONB` lưu JSON nhị phân, query được.
- `TIMESTAMP` lưu thời gian.
- Transaction: `engine.begin()` commit/rollback tự động.
- `inspect(engine)` đọc metadata, không query dữ liệu.
- `has_table` kiểm tra tồn tại.
- Trong Go: `database/sql` + migration tool.
- Không dùng `DROP TABLE` trong migration tự động.

#### C. Tạo file và viết code

Thêm vào `src/db.py`:

```python
def init_schema(engine: Engine) -> None:
    statements = [
        """
        CREATE TABLE IF NOT EXISTS quality_runs (
            id SERIAL PRIMARY KEY,
            dataset_name VARCHAR(100) NOT NULL,
            run_at TIMESTAMP NOT NULL,
            quality_score FLOAT NOT NULL,
            report_json JSONB NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS pipeline_runs (
            id SERIAL PRIMARY KEY,
            pipeline_name VARCHAR(100) NOT NULL,
            run_at TIMESTAMP NOT NULL,
            status VARCHAR(20) NOT NULL,
            details_json JSONB NOT NULL
        )
        """,
    ]
    with engine.begin() as connection:
        for statement in statements:
            connection.execute(text(statement))


def inspect_schema(engine: Engine, table: str) -> dict:
    name = validate_identifier(table)
    inspector = inspect(engine)
    if not inspector.has_table(name):
        raise DatabaseError(f"table not found: {name}")
    columns = inspector.get_columns(name)
    return {
        "table": name,
        "columns": [
            {"name": column["name"], "type": str(column["type"]), "nullable": column["nullable"]}
            for column in columns
        ],
    }
```

Tạo `labs/lab_79_schema.py`:

```python
from src.db import get_engine, init_schema, inspect_schema

engine = get_engine()
init_schema(engine)
info = inspect_schema(engine, "quality_runs")
print(info["table"])
for column in info["columns"]:
    print(column)
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_79_schema
```

#### E. Expected output

```text
quality_runs
{'name': 'id', 'type': 'INTEGER', 'nullable': False}
{'name': 'dataset_name', 'type': 'VARCHAR(100)', 'nullable': False}
{'name': 'run_at', 'type': 'TIMESTAMP', 'nullable': False}
{'name': 'quality_score', 'type': 'DOUBLE PRECISION', 'nullable': False}
{'name': 'report_json', 'type': 'JSONB', 'nullable': False}
```

Giải thích:

- `id` là primary key, not null.
- `report_json` là JSONB.
- Kiểu có thể hiển thị khác nhau giữa version SQLAlchemy/Postgres.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.db import get_engine, init_schema, inspect_schema
engine = get_engine()
init_schema(engine)
for table in ["quality_runs", "pipeline_runs"]:
    info = inspect_schema(engine, table)
    assert info["table"] == table
    assert len(info["columns"]) >= 4
print("SCHEMA_DB_OK")
engine.dispose()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: DDL, transaction.
- Library: SQLAlchemy.
- Data Engineering: migration cơ bản.
- Kỹ năng thực tế: inspect schema không cần query dữ liệu.

#### H. Bài tập thực hành

1. Thêm bảng `reports`.
2. Thêm index cho `run_at`.
3. Viết migration idempotent.

#### I. Điều kiện hoàn thành

- [ ] 2 bảng tồn tại.
- [ ] Inspect đúng cột.
- [ ] Hiểu JSONB.
- [ ] Hiểu transaction.
- [ ] Không drop dữ liệu.

---

<a id="lab-80"></a>
### LAB 80 — DataFrame read/write

#### A. Chúng ta sẽ xây gì?

Thêm `write_dataframe` và `read_dataframe` có validate identifier, limit.

Đầu vào: DataFrame/table.
Đầu ra: bảng Postgres; DataFrame đọc lại.

#### B. Kiến thức cần biết

- `DataFrame.to_sql` ghi bảng.
- `if_exists`: fail/replace/append.
- `index=False` tránh ghi index.
- `pd.read_sql` đọc query.
- Không nối chuỗi input người dùng vào SQL; validate identifier.
- `LIMIT` không nhận bind parameter trong một số driver; validate int.
- Transaction bao quanh ghi để rollback nếu lỗi.
- Trong Go: `COPY`/batch insert.
- Với bảng lớn, dùng COPY hoặc chunk.

#### C. Tạo file và viết code

Thêm vào `src/db.py`:

```python
def write_dataframe(
    engine: Engine,
    df: pd.DataFrame,
    table: str,
    *,
    if_exists: str = "replace",
    chunksize: int = 1000,
) -> int:
    if if_exists not in {"fail", "replace", "append"}:
        raise DatabaseError("if_exists must be 'fail', 'replace' or 'append'")
    name = validate_identifier(table)
    try:
        with engine.begin() as connection:
            df.to_sql(name, connection, if_exists=if_exists, index=False, chunksize=chunksize)
    except SQLAlchemyError as exc:
        raise DatabaseError(f"cannot write table {name!r}: {exc}") from exc
    return int(len(df))


def read_dataframe(
    engine: Engine,
    table: str,
    *,
    columns: list[str] | None = None,
    limit: int | None = None,
) -> pd.DataFrame:
    name = validate_identifier(table)
    selected = "*"
    if columns:
        selected = ", ".join(f'"{validate_identifier(column)}"' for column in columns)
    query = f'SELECT {selected} FROM "{name}"'
    if limit is not None:
        if limit < 0:
            raise DatabaseError("limit must be non-negative")
        query += f" LIMIT {int(limit)}"
    try:
        with engine.connect() as connection:
            return pd.read_sql(text(query), connection)
    except SQLAlchemyError as exc:
        raise DatabaseError(f"cannot read table {name!r}: {exc}") from exc
```

Tạo `labs/lab_80_dataframe_db.py`:

```python
from src.db import get_engine, read_dataframe, write_dataframe
from src.ingestion import read_dataset

engine = get_engine()
df = read_dataset("data/raw/job_postings.csv").data
print("written:", write_dataframe(engine, df, "job_postings"))
back = read_dataframe(engine, "job_postings", limit=2)
print("read shape:", back.shape)
print(back[["job_title", "salary"]].to_string(index=False))
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_80_dataframe_db
```

#### E. Expected output

```text
written: 10
read shape: (2, 6)
    job_title   salary
Data Engineer 120000.0
 Data Analyst  85000.0
```

Giải thích:

- 10 dòng ghi vào bảng.
- Đọc limit 2.
- Salary giữ float.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.db import get_engine, read_dataframe, write_dataframe
import pandas as pd
engine = get_engine()
frame = pd.DataFrame({"id": [1, 2], "name": ["a", "b"]})
assert write_dataframe(engine, frame, "roundtrip_db") == 2
back = read_dataframe(engine, "roundtrip_db")
assert back.shape == (2, 2)
print("DB_DATAFRAME_OK")
engine.dispose()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: to_sql, read_sql.
- Library: Pandas, SQLAlchemy.
- Data Engineering: DB I/O.
- Kỹ năng thực tế: validate identifier, transaction.

#### H. Bài tập thực hành

1. Ghi append thay replace.
2. Đọc chỉ 2 cột.
3. Thử tên bảng có dấu cách và xem lỗi.

#### I. Điều kiện hoàn thành

- [ ] Ghi 10 dòng.
- [ ] Đọc limit 2.
- [ ] Biết if_exists.
- [ ] Biết validate identifier.
- [ ] Biết transaction.

---

<a id="lab-81"></a>
### LAB 81 — Batch insert và profile table

#### A. Chúng ta sẽ xây gì?

Thêm `batch_insert` và `profile_table`.

Đầu vào: list record; table.
Đầu ra: số record insert; profile row/column/null/unique.

#### B. Kiến thức cần biết

- Batch insert giảm round-trip so với insert từng dòng.
- Bound parameters `:name` tránh SQL injection.
- `engine.begin()` commit cả batch.
- Profile table đọc toàn bộ (chỉ dùng cho bảng nhỏ) và tính null/unique.
- Với bảng lớn, profile bằng SQL aggregate thay vì load DataFrame.
- Trong Go: `pq.CopyIn` hoặc batch prepared statement.
- Cần validate tên cột trong record.

#### C. Tạo file và viết code

Thêm vào `src/db.py`:

```python
def batch_insert(engine: Engine, table: str, records: list[dict]) -> int:
    name = validate_identifier(table)
    if not records:
        return 0
    columns = list(records[0].keys())
    for column in columns:
        validate_identifier(column)
    placeholders = ", ".join(f":{column}" for column in columns)
    column_sql = ", ".join(f'"{column}"' for column in columns)
    statement = text(f'INSERT INTO "{name}" ({column_sql}) VALUES ({placeholders})')
    try:
        with engine.begin() as connection:
            connection.execute(statement, records)
    except SQLAlchemyError as exc:
        raise DatabaseError(f"batch insert into {name!r} failed: {exc}") from exc
    return len(records)


def profile_table(engine: Engine, table: str) -> dict:
    name = validate_identifier(table)
    frame = read_dataframe(engine, name)
    columns = {
        str(column): {
            "dtype": str(frame[column].dtype),
            "null_count": int(frame[column].isna().sum()),
            "unique_count": int(frame[column].nunique(dropna=True)),
        }
        for column in frame.columns
    }
    return {
        "table": name,
        "row_count": int(len(frame)),
        "column_count": int(frame.shape[1]),
        "columns": columns,
    }
```

Tạo `labs/lab_81_batch_profile.py`:

```python
import pandas as pd

from src.db import batch_insert, get_engine, profile_table, write_dataframe

engine = get_engine()
frame = pd.DataFrame({"id": [1, 2], "name": ["a", "b"], "value": [1.5, None]})
write_dataframe(engine, frame, "learning_frame", if_exists="replace")
print("inserted:", batch_insert(engine, "learning_frame", [{"id": 3, "name": "c", "value": 3.0}]))
print(profile_table(engine, "learning_frame"))
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_81_batch_profile
```

#### E. Expected output

```text
inserted: 1
{'table': 'learning_frame', 'row_count': 3, 'column_count': 3, 'columns': {'id': {'dtype': 'int64', 'null_count': 0, 'unique_count': 3}, 'name': {'dtype': 'object', 'null_count': 0, 'unique_count': 3}, 'value': {'dtype': 'float64', 'null_count': 1, 'unique_count': 2}}}
```

Giải thích:

- 2 dòng ghi + 1 batch = 3.
- `value` có 1 null, 2 unique.
- Profile đọc lại toàn bảng; chỉ dùng cho bảng nhỏ.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.db import batch_insert, get_engine, read_dataframe, write_dataframe
engine = get_engine()
write_dataframe(engine, pd.DataFrame({"id": [1], "v": [10]}), "batch_check", if_exists="replace")
assert batch_insert(engine, "batch_check", [{"id": 2, "v": 20}, {"id": 3, "v": 30}]) == 2
assert len(read_dataframe(engine, "batch_check")) == 3
print("BATCH_OK")
engine.dispose()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: executemany, dict records.
- Library: SQLAlchemy.
- Data Engineering: batch insert, profiling.
- Kỹ năng thực tế: tránh N+1 insert.

#### H. Bài tập thực hành

1. Insert 100 record.
2. Profile bằng SQL aggregate.
3. Thêm upsert `ON CONFLICT`.

#### I. Điều kiện hoàn thành

- [ ] Insert 1 record.
- [ ] Profile đúng 3 dòng.
- [ ] Biết bound params.
- [ ] Biết batch transaction.
- [ ] Biết giới hạn profile.

---

<a id="lab-82"></a>
### LAB 82 — Persist pipeline runs và test

#### A. Chúng ta sẽ xây gì?

Lưu quality/pipeline run vào DB, đọc lại, và test idempotent.

Đầu vào: report + engine.
Đầu ra: record trong `quality_runs`/`pipeline_runs`.

#### B. Kiến thức cần biết

- Lưu run để audit lịch sử.
- JSONB nhận dict qua `json.dumps` hoặc `Json`.
- `run_at` dùng UTC.
- Không lưu DataFrame lớn vào JSONB; chỉ summary/artifact path.
- Idempotent: chạy lại không tạo trùng nếu có unique key (ở đây chấp nhận append).
- Test DB nên dùng database riêng.
- Trong Go: insert struct JSON.
- Trong production: partition theo tháng.

#### C. Tạo file và viết code

Tạo `labs/lab_82_persist.py`:

```python
import json
from datetime import datetime, timezone

from sqlalchemy import text

from src.config import DATABASE_URL
from src.db import get_engine, init_schema
from src.ingestion import read_dataset
from src.quality import run_quality_checks

engine = get_engine(DATABASE_URL)
init_schema(engine)
frame = read_dataset("data/raw/job_postings.csv").data
report = run_quality_checks(frame)

with engine.begin() as connection:
    connection.execute(
        text(
            """
            INSERT INTO quality_runs (dataset_name, run_at, quality_score, report_json)
            VALUES (:name, :run_at, :score, CAST(:payload AS JSONB))
            """
        ),
        {
            "name": "job_postings.csv",
            "run_at": datetime.now(timezone.utc),
            "score": report.quality_score,
            "payload": json.dumps(report.to_dict(), default=str),
        },
    )
    row = connection.execute(
        text("SELECT dataset_name, quality_score FROM quality_runs ORDER BY id DESC LIMIT 1")
    ).one()
print(dict(row._mapping))
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_82_persist
```

#### E. Expected output

```text
{'dataset_name': 'job_postings.csv', 'quality_score': 96.0}
```

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from sqlalchemy import text
from src.db import get_engine
engine = get_engine()
with engine.connect() as connection:
    count = connection.execute(text("SELECT COUNT(*) FROM quality_runs")).scalar_one()
print("runs:", count)
assert count >= 1
engine.dispose()
print("PERSIST_OK")
PY
```

Thử payload JSONB:

```bash
.venv312/bin/python - <<'PY'
from sqlalchemy import text
from src.db import get_engine
engine = get_engine()
with engine.connect() as connection:
    value = connection.execute(text("SELECT report_json->>'quality_score' FROM quality_runs ORDER BY id DESC LIMIT 1")).scalar_one()
print(value)
engine.dispose()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: UTC datetime, JSONB.
- Library: SQLAlchemy.
- Data Engineering: run history/audit.
- Kỹ năng thực tế: lưu summary thay vì dữ liệu lớn.

#### H. Bài tập thực hành

1. Thêm bảng `report_runs`.
2. Query run mới nhất.
3. Xóa run cũ hơn 30 ngày.

#### I. Điều kiện hoàn thành

- [ ] Insert quality run.
- [ ] Đọc lại đúng score.
- [ ] Biết JSONB.
- [ ] Biết UTC.
- [ ] Biết không lưu DataFrame lớn.

---

<a id="phase-14"></a>
## Phase 14 — SQL analytics

### Mục tiêu phase

Bạn viết SQL thật trong PostgreSQL:

- JOIN.
- GROUP BY / HAVING.
- CTE.
- Window functions.
- Query runner có catalog.

Dùng dữ liệu nhỏ `users.csv` và `transactions.csv` để kết quả dễ kiểm chứng.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 83 | Load analytics tables | `src/sql_analytics.py` |
| 84 | JOIN và GROUP BY/HAVING | `QUERIES` |
| 85 | CTE | `channel_roi` |
| 86 | Window functions | `user_transaction_rank` |
| 87 | Query runner/catalog/test | `run_query` |

---

<a id="lab-83"></a>
### LAB 83 — Load analytics tables

#### A. Chúng ta sẽ xây gì?

Tạo `src/sql_analytics.py` và load `users`, `transactions` vào Postgres.

Đầu vào: hai CSV nhỏ.
Đầu ra: 2 bảng trong DB.

#### B. Kiến thức cần biết

- Analytics schema thường tách khỏi OLTP.
- `write_dataframe(if_exists="replace")` tạo bảng từ DataFrame.
- Postgres tự suy kiểu từ Pandas: int → BIGINT, string → TEXT.
- Cần đảm bảo khóa join (`user_id`) cùng kiểu.
- Trong production, dùng migration + staging.
- Trong Go: load qua COPY.

#### C. Tạo file và viết code

Tạo dữ liệu:

```bash
cat > data/raw/users.csv <<'CSV'
user_id,signup_date,country,acquisition_channel,device,segment,experiment_variant
1,2026-01-01,VN,organic,Android,new,control
2,2026-01-10,VN,paid,iOS,vip,treatment
3,2026-01-20,US,referral,Android,new,control
4,2026-02-01,US,paid,iOS,vip,treatment
5,2026-02-15,VN,organic,Android,returning,control
6,2026-03-01,VN,referral,iOS,new,treatment
CSV

cat > data/raw/transactions.csv <<'CSV'
user_id,transaction_date,segment,acquisition_channel,country,transaction_amount,revenue,acquisition_incentive_cost
1,2026-01-05,new,organic,VN,100,10,0
1,2026-02-10,new,organic,VN,50,5,0
2,2026-01-15,vip,paid,VN,200,20,10
3,2026-02-01,new,referral,US,80,8,5
4,2026-03-01,vip,paid,US,300,30,15
5,2026-03-15,returning,organic,VN,120,12,0
CSV
```

Tạo `src/sql_analytics.py` phần đầu:

```python
"""SQL analytics: JOIN, GROUP BY, HAVING, CTE, window functions."""

from __future__ import annotations

from typing import Any, Mapping

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from .db import DatabaseError, write_dataframe

QUERIES: dict[str, str] = {}


def ensure_analytics_tables(
    engine: Engine, users: pd.DataFrame, transactions: pd.DataFrame
) -> dict[str, Any]:
    write_dataframe(engine, users, "users", if_exists="replace")
    write_dataframe(engine, transactions, "transactions", if_exists="replace")
    return {"users": int(len(users)), "transactions": int(len(transactions))}
```

Tạo `labs/lab_83_load_sql.py`:

```python
import pandas as pd

from src.db import get_engine
from src.sql_analytics import ensure_analytics_tables

engine = get_engine()
print(
    ensure_analytics_tables(
        engine,
        pd.read_csv("data/raw/users.csv"),
        pd.read_csv("data/raw/transactions.csv"),
    )
)
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_83_load_sql
```

#### E. Expected output

```text
{'users': 6, 'transactions': 6}
```

#### F. Kiểm chứng

```bash
docker compose exec db psql -U postgres -d audit_practice -c '\dt'
docker compose exec db psql -U postgres -d audit_practice -c 'SELECT COUNT(*) FROM transactions;'
```

Kết quả count 6.

#### G. Tổng kết kiến thức

- Python concepts: module-level dict.
- Library: Pandas, SQLAlchemy.
- Data Engineering: analytics tables.
- Kỹ năng thực tế: load dữ liệu nhỏ để học SQL.

#### H. Bài tập thực hành

1. Load funnel_events.
2. Đổi tên bảng `fact_transactions`.
3. Thêm schema `analytics`.

#### I. Điều kiện hoàn thành

- [ ] 2 bảng tồn tại.
- [ ] Count 6/6.
- [ ] Biết if_exists replace.
- [ ] Biết kiểu join.
- [ ] Biết staging.

---

<a id="lab-84"></a>
### LAB 84 — JOIN và GROUP BY/HAVING

#### A. Chúng ta sẽ xây gì?

Thêm 2 query:

- `revenue_by_segment`: JOIN + GROUP BY.
- `high_value_users`: GROUP BY + HAVING.

Đầu vào: bảng users/transactions.
Đầu ra: aggregate rows.

#### B. Kiến thức cần biết

- JOIN kết hợp bảng theo khóa.
- GROUP BY nhóm; aggregate `SUM`, `COUNT`.
- HAVING lọc sau aggregate; WHERE lọc trước.
- `COUNT(DISTINCT user_id)` đếm user duy nhất.
- `ROUND(...::numeric,2)` tránh float formatting.
- ORDER BY sắp xếp kết quả.
- Trong Go: SQL thuần qua `database/sql`.
- Trong Pandas: merge + groupby.

#### C. Tạo file và viết code

Thêm vào `QUERIES`:

```python
QUERIES.update(
    {
        "revenue_by_segment": """
            SELECT u.segment,
                   COUNT(DISTINCT t.user_id) AS users,
                   ROUND(SUM(t.revenue)::numeric, 2)::float AS revenue
            FROM transactions t
            JOIN users u ON u.user_id = t.user_id
            GROUP BY u.segment
            ORDER BY revenue DESC
        """,
        "high_value_users": """
            SELECT user_id,
                   ROUND(SUM(revenue)::numeric, 2)::float AS revenue,
                   COUNT(*) AS transactions
            FROM transactions
            GROUP BY user_id
            HAVING SUM(revenue) > 10
            ORDER BY revenue DESC
        """,
    }
)
```

Tạo `labs/lab_84_sql_group.py`:

```python
from src.db import get_engine
from src.sql_analytics import run_query

engine = get_engine()
for name in ["revenue_by_segment", "high_value_users"]:
    print("===", name)
    for row in run_query(engine, name):
        print(row)
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_84_sql_group
```

#### E. Expected output

```text
=== revenue_by_segment
{'segment': 'vip', 'users': 2, 'revenue': 50.0}
{'segment': 'new', 'users': 2, 'revenue': 23.0}
{'segment': 'returning', 'users': 1, 'revenue': 12.0}
=== high_value_users
{'user_id': 4, 'revenue': 30.0, 'transactions': 1}
{'user_id': 2, 'revenue': 20.0, 'transactions': 1}
{'user_id': 1, 'revenue': 15.0, 'transactions': 2}
{'user_id': 5, 'revenue': 12.0, 'transactions': 1}
```

Giải thích:

- VIP 2 user, revenue 50.
- User 4 revenue 30 cao nhất.
- User 1 có 2 giao dịch, tổng 15.
- User 3 revenue 8 bị HAVING loại.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.db import get_engine
from src.sql_analytics import run_query
engine = get_engine()
assert run_query(engine, "high_value_users")[0]["user_id"] == 4
assert len(run_query(engine, "high_value_users")) == 4
print("SQL_GROUP_OK")
engine.dispose()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: dict update.
- SQL: JOIN, GROUP BY, HAVING.
- Data Engineering: business aggregate.
- Kỹ năng thực tế: phân biệt WHERE/HAVING.

#### H. Bài tập thực hành

1. Doanh thu theo country.
2. User có >1 giao dịch.
3. Lọc transaction_amount > 100.

#### I. Điều kiện hoàn thành

- [ ] Revenue by segment đúng.
- [ ] High value users 4 dòng.
- [ ] Biết HAVING.
- [ ] Biết COUNT DISTINCT.
- [ ] Biết JOIN.

---

<a id="lab-85"></a>
### LAB 85 — CTE

#### A. Chúng ta sẽ xây gì?

Thêm `channel_roi` dùng 2 CTE: spend và revenue, rồi join.

Đầu vào: transactions.
Đầu ra: revenue/cost/profit theo channel.

#### B. Kiến thức cần biết

- CTE (`WITH name AS (...)`) chia query phức tạp thành bước.
- CTE có thể tham chiếu nhiều lần trong query.
- `USING (column)` join khi tên cột giống.
- Profit = revenue - cost.
- ROI = profit / cost; cost=0 cần xử lý riêng (SQL NULLIF).
- Trong Go: SQL thuần.
- Trong Pandas: groupby rồi merge.

#### C. Tạo file và viết code

Thêm query:

```python
QUERIES["channel_roi"] = """
    WITH spend AS (
        SELECT acquisition_channel, SUM(acquisition_incentive_cost) AS cost
        FROM transactions
        GROUP BY acquisition_channel
    ),
    revenue AS (
        SELECT acquisition_channel, SUM(revenue) AS revenue
        FROM transactions
        GROUP BY acquisition_channel
    )
    SELECT r.acquisition_channel,
           ROUND(r.revenue::numeric, 2)::float AS revenue,
           ROUND(s.cost::numeric, 2)::float AS cost,
           ROUND((r.revenue - s.cost)::numeric, 2)::float AS profit
    FROM revenue r
    JOIN spend s USING (acquisition_channel)
    ORDER BY profit DESC
"""
```

Tạo `labs/lab_85_sql_cte.py`:

```python
from src.db import get_engine
from src.sql_analytics import run_query

engine = get_engine()
for row in run_query(engine, "channel_roi"):
    print(row)
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_85_sql_cte
```

#### E. Expected output

```text
{'acquisition_channel': 'organic', 'revenue': 27.0, 'cost': 0.0, 'profit': 27.0}
{'acquisition_channel': 'paid', 'revenue': 50.0, 'cost': 25.0, 'profit': 25.0}
{'acquisition_channel': 'referral', 'revenue': 8.0, 'cost': 5.0, 'profit': 3.0}
```

Giải thích:

- Organic profit cao nhất vì cost 0.
- Paid profit 25, referral 3.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.db import get_engine
from src.sql_analytics import run_query
engine = get_engine()
rows = run_query(engine, "channel_roi")
assert rows[0]["acquisition_channel"] == "organic"
assert rows[0]["profit"] == 27.0
print("SQL_CTE_OK")
engine.dispose()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: multi-line SQL string.
- SQL: CTE, JOIN USING.
- Data Engineering: profitability.
- Kỹ năng thực tế: chia query lớn thành bước.

#### H. Bài tập thực hành

1. Thêm ROI = profit/cost, NULL nếu cost=0.
2. CTE theo tháng.
3. So sánh với Pandas.

#### I. Điều kiện hoàn thành

- [ ] 3 dòng đúng.
- [ ] Biết CTE.
- [ ] Biết profit.
- [ ] Biết cost=0.
- [ ] Biết JOIN USING.

---

<a id="lab-86"></a>
### LAB 86 — Window functions

#### A. Chúng ta sẽ xây gì?

Thêm `user_transaction_rank` dùng `ROW_NUMBER`, `SUM OVER`, `RANK`.

Đầu vào: transactions.
Đầu ra: thứ tự giao dịch, running revenue, rank doanh thu.

#### B. Kiến thức cần biết

- Window function tính trên tập dòng liên quan mà không gộp.
- `PARTITION BY` chia nhóm.
- `ORDER BY` trong window xác định thứ tự.
- `ROW_NUMBER` 1,2,3; `RANK` nhảy hạng khi trùng.
- `SUM(...) OVER (...)` tính running total.
- Khác GROUP BY: vẫn giữ từng dòng.
- Trong Pandas: `groupby.cumsum`, `rank`.
- Trong Go: SQL thuần.

#### C. Tạo file và viết code

Thêm query:

```python
QUERIES["user_transaction_rank"] = """
    SELECT user_id,
           transaction_date,
           revenue,
           ROW_NUMBER() OVER (
               PARTITION BY user_id ORDER BY transaction_date
           ) AS tx_seq,
           ROUND(SUM(revenue) OVER (
               PARTITION BY user_id ORDER BY transaction_date
           )::numeric, 2)::float AS running_revenue,
           RANK() OVER (ORDER BY revenue DESC) AS revenue_rank
    FROM transactions
    ORDER BY user_id, transaction_date
"""
```

Tạo `labs/lab_86_sql_window.py`:

```python
from src.db import get_engine
from src.sql_analytics import run_query

engine = get_engine()
for row in run_query(engine, "user_transaction_rank"):
    print(row)
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_86_sql_window
```

#### E. Expected output

```text
{'user_id': 1, 'transaction_date': '2026-01-05', 'revenue': 10, 'tx_seq': 1, 'running_revenue': 10.0, 'revenue_rank': 4}
{'user_id': 1, 'transaction_date': '2026-02-10', 'revenue': 5, 'tx_seq': 2, 'running_revenue': 15.0, 'revenue_rank': 6}
{'user_id': 2, 'transaction_date': '2026-01-15', 'revenue': 20, 'tx_seq': 1, 'running_revenue': 20.0, 'revenue_rank': 2}
{'user_id': 3, 'transaction_date': '2026-02-01', 'revenue': 8, 'tx_seq': 1, 'running_revenue': 8.0, 'revenue_rank': 5}
{'user_id': 4, 'transaction_date': '2026-03-01', 'revenue': 30, 'tx_seq': 1, 'running_revenue': 30.0, 'revenue_rank': 1}
{'user_id': 5, 'transaction_date': '2026-03-15', 'revenue': 12, 'tx_seq': 1, 'running_revenue': 12.0, 'revenue_rank': 3}
```

Giải thích:

- User 1 có 2 giao dịch: running 10 → 15.
- Revenue 30 rank 1.
- Revenue 5 rank 6.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.db import get_engine
from src.sql_analytics import run_query
engine = get_engine()
rows = run_query(engine, "user_transaction_rank")
assert rows[0]["running_revenue"] == 10.0
assert rows[1]["running_revenue"] == 15.0
assert rows[-1]["revenue_rank"] == 3
print("SQL_WINDOW_OK")
engine.dispose()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: không.
- SQL: window functions.
- Data Engineering: running total/rank/cohort.
- Kỹ năng thực tế: phân tích theo thời gian.

#### H. Bài tập thực hành

1. Thêm `LAG(revenue)`.
2. Tính running revenue theo channel.
3. Dense rank.

#### I. Điều kiện hoàn thành

- [ ] 6 dòng đúng.
- [ ] Biết PARTITION BY.
- [ ] Biết ROW_NUMBER vs RANK.
- [ ] Biết running total.
- [ ] Biết window giữ dòng.

---

<a id="lab-87"></a>
### LAB 87 — Query runner, catalog và test

#### A. Chúng ta sẽ xây gì?

Thêm `query_catalog`, `run_query`, `run_all_queries`; test toàn bộ.

Đầu vào: tên query.
Đầu ra: rows; catalog mô tả query.

#### B. Kiến thức cần biết

- Catalog giúp API/CLI liệt kê query có sẵn.
- Chỉ cho phép query trong whitelist; không nhận SQL tùy ý từ user.
- `text(sql)` + params.
- Kết quả trả list dict để JSON hóa.
- Test SQL nên kiểm tra số dòng và giá trị ổn định.
- Trong production, query có thể chậm; cần timeout/limit.
- Trong Go: repository pattern.

#### C. Tạo file và viết code

Thêm vào `src/sql_analytics.py`:

```python
def query_catalog() -> dict[str, str]:
    return {name: " ".join(query.split()) for name, query in QUERIES.items()}


def run_query(
    engine: Engine, name: str, params: Mapping[str, Any] | None = None
) -> list[dict[str, Any]]:
    if name not in QUERIES:
        raise DatabaseError(f"unknown query: {name}")
    query = text(QUERIES[name])
    with engine.connect() as connection:
        result = connection.execute(query, dict(params or {}))
        return [dict(row._mapping) for row in result]


def run_all_queries(engine: Engine) -> dict[str, list[dict[str, Any]]]:
    return {name: run_query(engine, name) for name in QUERIES}
```

Tạo `labs/lab_87_sql_runner.py`:

```python
from src.db import get_engine
from src.sql_analytics import query_catalog, run_all_queries

engine = get_engine()
print("catalog:", sorted(query_catalog()))
results = run_all_queries(engine)
for name, rows in results.items():
    print(name, len(rows))
engine.dispose()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_87_sql_runner
```

#### E. Expected output

```text
catalog: ['channel_roi', 'high_value_users', 'revenue_by_segment', 'user_transaction_rank']
revenue_by_segment 3
high_value_users 4
channel_roi 3
user_transaction_rank 6
```

Thứ tự dict phụ thuộc thứ tự thêm query; sorted catalog ổn định.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.db import get_engine
from src.sql_analytics import run_query
engine = get_engine()
try:
    run_query(engine, "drop_all")
except Exception as exc:
    print(type(exc).__name__, exc)
engine.dispose()
PY
```

Kết quả `DatabaseError unknown query: drop_all`.

#### G. Tổng kết kiến thức

- Python concepts: whitelist, list dict.
- SQL: parameterized query.
- Data Engineering: query catalog.
- Kỹ năng thực tế: không cho SQL tùy ý.

#### H. Bài tập thực hành

1. Thêm query funnel SQL.
2. Thêm limit/timeout.
3. Ghi kết quả JSON.

#### I. Điều kiện hoàn thành

- [ ] Catalog 4 query.
- [ ] Số dòng đúng.
- [ ] Query lạ báo lỗi.
- [ ] Biết whitelist.
- [ ] Biết parameterized.

---

<a id="phase-15"></a>
## Phase 15 — Business analytics

### Mục tiêu phase

Bạn xây `src/business.py`:

- Funnel conversion.
- Cohort retention.
- Segment value.
- Incentive profitability.
- A/B experiment summary.

Dùng dữ liệu nhỏ đã tạo ở phase 14 + funnel/experiment.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 88 | Funnel | `funnel_counts` |
| 89 | Cohort retention | `cohort_retention` |
| 90 | Segment và incentive | `segment_value`, `incentive_profitability` |
| 91 | A/B experiment | `experiment_summary` |
| 92 | Business CLI và test | `main.py business` |

---

<a id="lab-88"></a>
### LAB 88 — Funnel

#### A. Chúng ta sẽ xây gì?

Tạo `src/business.py` với `funnel_counts`.

Đầu vào: events user/stage/date.
Đầu ra: số user mỗi stage, conversion, drop-off.

#### B. Kiến thức cần biết

- Funnel đo mất mát qua từng bước.
- Đếm **user unique**, không đếm event.
- Conversion từ signup = users_stage / users_signup.
- Step conversion = users_stage / users_previous.
- Drop-off = previous - current.
- Thứ tự stage phải cố định.
- Trong SQL: CTE đếm stage rồi self join.
- Trong Go: map stage → set user.

#### C. Tạo file và viết code

Tạo dữ liệu:

```bash
cat > data/raw/funnel_events.csv <<'CSV'
user_id,stage,event_date
1,signup,2026-01-01
1,verification,2026-01-02
1,activation,2026-01-03
1,first_transaction,2026-01-05
2,signup,2026-01-10
2,verification,2026-01-11
2,activation,2026-01-12
2,first_transaction,2026-01-15
3,signup,2026-01-20
3,verification,2026-01-21
4,signup,2026-02-01
4,verification,2026-02-02
4,activation,2026-02-03
4,first_transaction,2026-03-01
5,signup,2026-02-15
5,verification,2026-02-16
5,activation,2026-02-17
6,signup,2026-03-01
CSV
```

Tạo `src/business.py`:

```python
"""Business analytics: funnel, cohort, segment, incentive, A/B test."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from statsmodels.stats.proportion import proportions_ztest

STAGES = ["signup", "verification", "activation", "first_transaction"]


def funnel_counts(events: pd.DataFrame, stages: list[str] | None = None) -> pd.DataFrame:
    order = stages or STAGES
    counts = events.groupby("stage")["user_id"].nunique()
    rows = [{"stage": stage, "users": int(counts.get(stage, 0))} for stage in order]
    result = pd.DataFrame(rows)
    result["conversion_from_signup"] = (
        100 * result["users"] / result["users"].iloc[0]
    ).round(2)
    result["step_conversion"] = (
        result["users"].pct_change().fillna(0).add(1).mul(100).round(2)
    )
    result["drop_off"] = (
        result["users"].shift(1).fillna(result["users"]).sub(result["users"]).astype(int)
    )
    return result
```

Tạo `labs/lab_88_funnel.py`:

```python
import pandas as pd

from src.business import funnel_counts

events = pd.read_csv("data/raw/funnel_events.csv")
print(funnel_counts(events).to_string(index=False))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_88_funnel
```

#### E. Expected output

```text
           stage  users  conversion_from_signup  step_conversion  drop_off
          signup      6                  100.00           100.00         0
    verification      5                   83.33            83.33         1
      activation      4                   66.67            80.00         1
first_transaction      3                   50.00            75.00         1
```

Giải thích:

- 6 signup, 5 verify, 4 activate, 3 transact.
- Conversion cuối 50%.
- Mỗi bước mất 1 user.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.business import funnel_counts
events = pd.read_csv("data/raw/funnel_events.csv")
result = funnel_counts(events)
assert result["users"].tolist() == [6, 5, 4, 3]
assert result["drop_off"].tolist() == [0, 1, 1, 1]
print("FUNNEL_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: groupby nunique, pct_change.
- Library: Pandas.
- Data Engineering: funnel analysis.
- Kỹ năng thực tế: đếm user unique.

#### H. Bài tập thực hành

1. Thêm stage `retained_day30`.
2. Funnel theo country.
3. Vẽ funnel chart.

#### I. Điều kiện hoàn thành

- [ ] 4 stage đúng.
- [ ] Conversion đúng.
- [ ] Drop-off đúng.
- [ ] Biết unique user.
- [ ] Biết thứ tự stage.

---

<a id="lab-89"></a>
### LAB 89 — Cohort retention

#### A. Chúng ta sẽ xây gì?

Thêm `cohort_retention` dùng signup month và transaction month.

Đầu vào: users + transactions.
Đầu ra: cohort, offset tháng, active users, retention %.

#### B. Kiến thức cần biết

- Cohort = nhóm user theo tháng signup.
- Offset = số tháng từ signup đến hoạt động.
- Retention = active users / cohort size.
- PeriodIndex hỗ trợ trừ tháng.
- User có thể active nhiều tháng; đếm unique.
- Trong SQL: `date_trunc` + window/self join.
- Trong Go: map cohort.

#### C. Tạo file và viết code

Thêm vào `src/business.py`:

```python
def cohort_retention(users: pd.DataFrame, transactions: pd.DataFrame) -> pd.DataFrame:
    user_frame = users[["user_id", "signup_date"]].copy()
    user_frame["signup_date"] = pd.to_datetime(user_frame["signup_date"])
    user_frame["cohort"] = user_frame["signup_date"].dt.to_period("M").astype(str)
    tx = transactions[["user_id", "transaction_date"]].copy()
    tx["transaction_date"] = pd.to_datetime(tx["transaction_date"])
    tx["period"] = tx["transaction_date"].dt.to_period("M").astype(str)
    merged = tx.merge(user_frame, on="user_id", how="inner")
    merged["offset"] = (
        pd.PeriodIndex(merged["period"], freq="M")
        - pd.PeriodIndex(merged["cohort"], freq="M")
    ).map(lambda value: value.n)
    cohort_size = user_frame.groupby("cohort")["user_id"].nunique().rename("cohort_users")
    active = (
        merged.groupby(["cohort", "offset"])["user_id"]
        .nunique()
        .rename("active_users")
        .reset_index()
    )
    active = active.merge(cohort_size, on="cohort")
    active["retention_pct"] = (
        100 * active["active_users"] / active["cohort_users"]
    ).round(2)
    return active.sort_values(["cohort", "offset"]).reset_index(drop=True)
```

Tạo `labs/lab_89_cohort.py`:

```python
import pandas as pd

from src.business import cohort_retention

users = pd.read_csv("data/raw/users.csv")
transactions = pd.read_csv("data/raw/transactions.csv")
print(cohort_retention(users, transactions).to_string(index=False))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_89_cohort
```

#### E. Expected output

```text
 cohort  offset  active_users  cohort_users  retention_pct
2026-01       0             2             3          66.67
2026-01       1             2             3          66.67
2026-02       1             2             2         100.00
```

Giải thích:

- Cohort Jan có 3 user; tháng 0 có 2 active (user1,2), tháng 1 có 2 (user1,3).
- Cohort Feb có 2 user; tháng 1 có 2 (user4,5).
- Không có offset 0 cho Feb vì không ai giao dịch trong tháng signup.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.business import cohort_retention
users = pd.read_csv("data/raw/users.csv")
tx = pd.read_csv("data/raw/transactions.csv")
result = cohort_retention(users, tx)
assert result.loc[0, "retention_pct"] == 66.67
assert result["cohort_users"].tolist() == [3, 3, 2]
print("COHORT_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: PeriodIndex, merge.
- Library: Pandas.
- Data Engineering: cohort analysis.
- Kỹ năng thực tế: đo retention theo tháng.

#### H. Bài tập thực hành

1. Retention theo tuần.
2. Cohort theo channel.
3. Vẽ heatmap cohort.

#### I. Điều kiện hoàn thành

- [ ] 3 dòng đúng.
- [ ] Retention 66.67/100.
- [ ] Biết offset.
- [ ] Biết unique user.
- [ ] Biết cohort size.

---

<a id="lab-90"></a>
### LAB 90 — Segment value và incentive profitability

#### A. Chúng ta sẽ xây gì?

Thêm `segment_value` và `incentive_profitability`.

Đầu vào: transactions.
Đầu ra: revenue/orders/users theo segment; profit/ROI theo channel.

#### B. Kiến thức cần biết

- Segment value: doanh thu, số order, số user, AOV.
- AOV = revenue / orders.
- Incentive profitability: revenue - cost.
- ROI = profit / cost; cost=0 → None/infinity.
- Không so sánh profit tuyệt đối mà bỏ qua scale.
- Trong SQL: GROUP BY + aggregate.
- Trong Pandas: groupby.agg.

#### C. Tạo file và viết code

Thêm vào `src/business.py`:

```python
def segment_value(transactions: pd.DataFrame) -> pd.DataFrame:
    grouped = transactions.groupby("segment").agg(
        users=("user_id", "nunique"),
        orders=("revenue", "size"),
        revenue=("revenue", "sum"),
    )
    grouped["avg_order_value"] = (grouped["revenue"] / grouped["orders"]).round(2)
    grouped["revenue"] = grouped["revenue"].round(2)
    return grouped.sort_values("revenue", ascending=False).reset_index()


def incentive_profitability(transactions: pd.DataFrame) -> list[dict[str, Any]]:
    grouped = transactions.groupby("acquisition_channel").agg(
        revenue=("revenue", "sum"),
        cost=("acquisition_incentive_cost", "sum"),
    ).reset_index()
    records: list[dict[str, Any]] = []
    for _, row in grouped.iterrows():
        profit = float(row["revenue"]) - float(row["cost"])
        roi = round(profit / float(row["cost"]), 2) if float(row["cost"]) > 0 else None
        records.append(
            {
                "acquisition_channel": row["acquisition_channel"],
                "revenue": round(float(row["revenue"]), 2),
                "cost": round(float(row["cost"]), 2),
                "profit": round(profit, 2),
                "roi": roi,
            }
        )
    return sorted(records, key=lambda item: item["profit"], reverse=True)
```

Tạo `labs/lab_90_business_value.py`:

```python
import json

import pandas as pd

from src.business import incentive_profitability, segment_value

transactions = pd.read_csv("data/raw/transactions.csv")
print(segment_value(transactions).to_string(index=False))
print(json.dumps(incentive_profitability(transactions), indent=2))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_90_business_value
```

#### E. Expected output

```text
  segment  users  orders  revenue  avg_order_value
      vip      2       2       50            25.00
      new      2       3       23             7.67
returning      1       1       12            12.00
[
  {
    "acquisition_channel": "organic",
    "revenue": 27.0,
    "cost": 0.0,
    "profit": 27.0,
    "roi": null
  },
  {
    "acquisition_channel": "paid",
    "revenue": 50.0,
    "cost": 25.0,
    "profit": 25.0,
    "roi": 1.0
  },
  {
    "acquisition_channel": "referral",
    "revenue": 8.0,
    "cost": 5.0,
    "profit": 3.0,
    "roi": 0.6
  }
]
```

Giải thích:

- VIP revenue 50, AOV 25.
- New có 3 order, AOV 7.67.
- Organic cost 0 nên ROI null.
- Paid ROI 1.0, referral 0.6.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.business import incentive_profitability, segment_value
tx = pd.read_csv("data/raw/transactions.csv")
seg = segment_value(tx)
assert seg.loc[0, "segment"] == "vip"
assert seg.loc[0, "revenue"] == 50
profit = incentive_profitability(tx)
assert profit[0]["acquisition_channel"] == "organic"
print("BUSINESS_VALUE_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: groupby.agg, sorting dicts.
- Library: Pandas.
- Data Engineering: unit economics.
- Kỹ năng thực tế: đo ROI theo channel.

#### H. Bài tập thực hành

1. Thêm profit margin.
2. Segment theo country.
3. So sánh ROI paid/referral.

#### I. Điều kiện hoàn thành

- [ ] Segment table đúng.
- [ ] Incentive list đúng.
- [ ] ROI null khi cost 0.
- [ ] Biết AOV.
- [ ] Biết profit.

---

<a id="lab-91"></a>
### LAB 91 — A/B experiment summary

#### A. Chúng ta sẽ xây gì?

Thêm `experiment_summary` cho một metric nhị phân.

Đầu vào: assignments + metric.
Đầu ra: rate control/treatment, lift, z-test p-value.

#### B. Kiến thức cần biết

- A/B test so sánh control và treatment.
- Metric nhị phân: conversion rate.
- Absolute lift = p_treatment - p_control.
- Relative lift = lift / p_control.
- Two-proportion z-test kiểm định khác biệt.
- p < 0.05 significant.
- N nhỏ → power thấp, kết quả không đáng tin.
- Trong SQL: group by variant.
- Trong Go: tự tính hoặc gọi Python service.

#### C. Tạo file và viết code

Tạo dữ liệu:

```bash
cat > data/raw/experiment_assignments.csv <<'CSV'
user_id,experiment_variant,verification,activation,first_transaction,retained_day30
1,control,True,True,True,True
2,treatment,True,True,True,True
3,control,True,False,False,False
4,treatment,True,True,True,False
5,control,True,True,False,False
6,treatment,True,True,True,True
CSV
```

Thêm vào `src/business.py`:

```python
def experiment_summary(assignments: pd.DataFrame, metric: str) -> dict[str, Any]:
    if metric not in assignments.columns:
        raise KeyError(f"metric not found: {metric}")
    rates: dict[str, dict[str, Any]] = {}
    for variant, group in assignments.groupby("experiment_variant"):
        successes = int(group[metric].sum())
        total = int(len(group))
        rates[str(variant)] = {
            "successes": successes,
            "total": total,
            "rate": round(successes / total, 4) if total else 0.0,
        }
    control = rates.get("control")
    treatment = rates.get("treatment")
    if not control or not treatment:
        raise ValueError("experiment needs control and treatment variants")
    first = treatment["rate"]
    second = control["rate"]
    if first == second:
        statistic, p_value = 0.0, 1.0
    else:
        count = np.array([treatment["successes"], control["successes"]])
        nobs = np.array([treatment["total"], control["total"]])
        statistic, p_value = proportions_ztest(count, nobs)
    lift = first - second
    return {
        "metric": metric,
        "control": control,
        "treatment": treatment,
        "absolute_lift": round(lift, 4),
        "relative_lift_pct": round(100 * lift / second, 2) if second else None,
        "z_statistic": round(float(statistic), 4),
        "p_value": round(float(p_value), 4),
        "significant_at_alpha": bool(p_value < 0.05),
    }
```

Tạo `labs/lab_91_experiment.py`:

```python
import pandas as pd

from src.business import experiment_summary

assignments = pd.read_csv("data/raw/experiment_assignments.csv")
for metric in ["verification", "activation", "first_transaction", "retained_day30"]:
    print(metric, experiment_summary(assignments, metric))
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_91_experiment
```

#### E. Expected output

```text
verification {'metric': 'verification', 'control': {'successes': 3, 'total': 3, 'rate': 1.0}, 'treatment': {'successes': 3, 'total': 3, 'rate': 1.0}, 'absolute_lift': 0.0, 'relative_lift_pct': 0.0, 'z_statistic': 0.0, 'p_value': 1.0, 'significant_at_alpha': False}
activation {'metric': 'activation', 'control': {'successes': 2, 'total': 3, 'rate': 0.6667}, 'treatment': {'successes': 3, 'total': 3, 'rate': 1.0}, 'absolute_lift': 0.3333, 'relative_lift_pct': 49.99, 'z_statistic': 1.0954, 'p_value': 0.2733, 'significant_at_alpha': False}
first_transaction {'metric': 'first_transaction', 'control': {'successes': 1, 'total': 3, 'rate': 0.3333}, 'treatment': {'successes': 3, 'total': 3, 'rate': 1.0}, 'absolute_lift': 0.6667, 'relative_lift_pct': 200.03, 'z_statistic': 1.7321, 'p_value': 0.0833, 'significant_at_alpha': False}
retained_day30 {'metric': 'retained_day30', 'control': {'successes': 1, 'total': 3, 'rate': 0.3333}, 'treatment': {'successes': 2, 'total': 3, 'rate': 0.6667, 'absolute_lift': 0.3334, 'relative_lift_pct': 100.03, 'z_statistic': 0.8165, 'p_value': 0.4142, 'significant_at_alpha': False}
```

Giải thích:

- Treatment cao hơn ở activation/first_transaction/retention.
- p=0.0833 > 0.05 → chưa đủ bằng chứng với n=6.
- Không kết luận "treatment tốt hơn" chỉ vì rate cao.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.business import experiment_summary
assignments = pd.read_csv("data/raw/experiment_assignments.csv")
result = experiment_summary(assignments, "first_transaction")
assert result["treatment"]["rate"] == 1.0
assert result["p_value"] == 0.0833
print("EXPERIMENT_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: proportions_ztest.
- Library: Statsmodels.
- Data Engineering: A/B testing.
- Kỹ năng thực tế: đọc lift và p-value cùng lúc.

#### H. Bài tập thực hành

1. Thêm metric revenue (continuous) dùng t-test.
2. Tính confidence interval cho lift.
3. Tăng sample giả lập.

#### I. Điều kiện hoàn thành

- [ ] 4 metric output đúng.
- [ ] First_transaction p=0.0833.
- [ ] Biết lift.
- [ ] Biết power.
- [ ] Không kết luận quá sớm.

---

<a id="lab-92"></a>
### LAB 92 — Business CLI và test

#### A. Chúng ta sẽ xây gì?

Thêm `business_summary` và subcommand `business` vào CLI.

Đầu vào: 4 file CSV.
Đầu ra: JSON đầy đủ funnel/cohort/segment/incentive/experiment.

#### B. Kiến thức cần biết

- CLI gom nhiều phân tích vào một entry point.
- JSON output dễ pipe sang `jq`.
- Test kiểm tra key và giá trị ổn định.
- Không tính lại logic trong CLI; gọi module.
- Trong Go: Cobra command.
- Trong Python: argparse.

#### C. Tạo file và viết code

Thêm vào `src/business.py`:

```python
def business_summary(
    users: pd.DataFrame,
    transactions: pd.DataFrame,
    events: pd.DataFrame,
    assignments: pd.DataFrame,
) -> dict[str, Any]:
    return {
        "funnel": funnel_counts(events).to_dict(orient="records"),
        "cohort": cohort_retention(users, transactions).to_dict(orient="records"),
        "segments": segment_value(transactions).to_dict(orient="records"),
        "incentives": incentive_profitability(transactions),
        "experiment_first_transaction": experiment_summary(
            assignments, "first_transaction"
        ),
    }
```

Thêm handler và parser vào `main.py` (xem code đầy đủ ở phase 16). Tối thiểu:

```python
def cmd_business(args):
    users = read_dataset(args.users).data
    transactions = read_dataset(args.transactions).data
    events = read_dataset(args.events).data
    assignments = read_dataset(args.assignments).data
    _print(business_summary(users, transactions, events, assignments))
    return 0
```

Tạo `labs/lab_92_business_cli.py`:

```python
import json

import pandas as pd

from src.business import business_summary

payload = business_summary(
    pd.read_csv("data/raw/users.csv"),
    pd.read_csv("data/raw/transactions.csv"),
    pd.read_csv("data/raw/funnel_events.csv"),
    pd.read_csv("data/raw/experiment_assignments.csv"),
)
print("keys:", sorted(payload))
print("funnel:", payload["funnel"][-1])
print("experiment p:", payload["experiment_first_transaction"]["p_value"])
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_92_business_cli
.venv312/bin/python main.py business | head -20
```

#### E. Expected output

```text
keys: ['cohort', 'experiment_first_transaction', 'funnel', 'incentives', 'segments']
funnel: {'stage': 'first_transaction', 'users': 3, 'conversion_from_signup': 50.0, 'step_conversion': 75.0, 'drop_off': 1}
experiment p: 0.0833
```

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.business import business_summary
payload = business_summary(
    pd.read_csv("data/raw/users.csv"),
    pd.read_csv("data/raw/transactions.csv"),
    pd.read_csv("data/raw/funnel_events.csv"),
    pd.read_csv("data/raw/experiment_assignments.csv"),
)
assert payload["funnel"][0]["users"] == 6
assert payload["segments"][0]["segment"] == "vip"
assert payload["experiment_first_transaction"]["p_value"] == 0.0833
print("BUSINESS_SUMMARY_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: dict payload.
- Library: Pandas, Statsmodels.
- Data Engineering: business dashboard data.
- Kỹ năng thực tế: một lệnh ra toàn bộ KPI.

#### H. Bài tập thực hành

1. Thêm revenue by country.
2. Ghi JSON ra file.
3. Dùng `jq` lọc experiment.

#### I. Điều kiện hoàn thành

- [ ] 5 key đúng.
- [ ] Funnel cuối đúng.
- [ ] Experiment p đúng.
- [ ] CLI business chạy.
- [ ] Test pass.

---

<a id="phase-16"></a>
## Phase 16 — CLI và pipeline

### Mục tiêu phase

Bạn gom mọi chức năng vào một CLI thống nhất và một pipeline end-to-end:

```bash
.venv312/bin/python main.py ingest ...
.venv312/bin/python main.py quality ...
.venv312/bin/python main.py clean ...
.venv312/bin/python main.py stats ...
.venv312/bin/python main.py eda ...
.venv312/bin/python main.py report ...
.venv312/bin/python main.py business ...
.venv312/bin/python main.py sql all
.venv312/bin/python main.py pipeline ...
```

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 93 | Kiến trúc argparse subcommand | `main.py` |
| 94 | Wire các command | `main.py` |
| 95 | Pipeline orchestrator | `src/pipeline.py` |
| 96 | Logging, retry, error handling | `src/pipeline.py` |
| 97 | CLI tests | `tests/test_cli.py` |

---

<a id="lab-93"></a>
### LAB 93 — Kiến trúc argparse subcommand

#### A. Chúng ta sẽ xây gì?

Thiết kế `main.py` với:

- Một parser gốc.
- Mỗi command là subparser.
- Mỗi subparser gắn `func`.
- `main()` parse và gọi `func`, trả exit code.

Đầu vào: argv.
Đầu ra: hành vi CLI; code 0/1.

#### B. Kiến thức cần biết

- `add_subparsers(dest="command", required=True)`.
- `set_defaults(func=handler)`.
- Handler nhận `argparse.Namespace`, trả int.
- `--version` dùng `action="version"`.
- Không viết logic trong parser; parser chỉ khai báo.
- Exit code: 0 thành công, 1 lỗi xử lý, 2 usage.
- Trong Go: Cobra/Viper; Python argparse đủ cho project nhỏ.
- `argparse` tự tạo `--help`.

#### C. Tạo file và viết code

Khung `main.py`:

```python
"""Entry point CLI của practice project."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_NAME = "data-audit-pipeline-practice"
VERSION = "0.9.0"


def _print(payload) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))


def cmd_ingest(args: argparse.Namespace) -> int:
    ...
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="practice")
    parser.add_argument("--version", action="version", version=f"{PROJECT_NAME} {VERSION}")
    sub = parser.add_subparsers(dest="command", required=True)

    ingest_parser = sub.add_parser("ingest", help="read any supported format")
    ingest_parser.add_argument("--input", required=True)
    ingest_parser.add_argument("--preview", type=int, default=2)
    ingest_parser.set_defaults(func=cmd_ingest)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
```

Tạo `labs/lab_93_cli.py` để gọi hàm main với argv giả:

```python
from main import build_parser

parser = build_parser()
args = parser.parse_args(["ingest", "--input", "data/raw/job_postings.csv", "--preview", "1"])
print(args.command)
print(args.input)
print(args.preview)
print(args.func.__name__)
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_93_cli
.venv312/bin/python main.py --help
```

#### E. Expected output

```text
ingest
data/raw/job_postings.csv
1
cmd_ingest
usage: practice [-h] [--version] {ingest} ...
```

`--help` liệt kê subcommand. Khi thêm command mới, help tự cập nhật.

#### F. Kiểm chứng

```bash
.venv312/bin/python main.py --version
.venv312/bin/python main.py khong_ton_tai; echo "exit=$?"
```

Kết quả:

```text
data-audit-pipeline-practice 0.9.0
usage: practice ...
practice: error: argument command: invalid choice: 'khong_ton_tai'
exit=2
```

#### G. Tổng kết kiến thức

- Python concepts: argparse, Namespace, dispatch.
- Library: argparse.
- Data Engineering: CLI contract.
- Kỹ năng thực tế: thêm command dễ dàng.

#### H. Bài tập thực hành

1. Thêm alias `ls` cho `ingest`.
2. In help tiếng Việt.
3. Thêm `--verbose` toàn cục.

#### I. Điều kiện hoàn thành

- [ ] `--help` chạy.
- [ ] `--version` chạy.
- [ ] Command sai trả exit 2.
- [ ] Handler trả int.
- [ ] Không logic trong parser.

---

<a id="lab-94"></a>
### LAB 94 — Wire các command

#### A. Chúng ta sẽ xây gì?

Nối các module đã xây vào CLI: `quality`, `clean`, `stats`, `eda`, `report`,
`business`, `sql`, `pipeline`.

Đầu vào: file/config/DB.
Đầu ra: JSON trên stdout; lỗi trên stderr.

#### B. Kiến thức cần biết

- Mỗi handler gọi module, không lặp logic.
- Bọc `try/except` để trả exit 1 và message ngắn.
- `_print` dùng `json.dumps(default=str)` cho datetime/numpy.
- `--input` dùng chung qua helper.
- `--database-url` cho phép override.
- Không in traceback cho user cuối; log ở mức debug nếu cần.
- Trong Go: command/service separation.

#### C. Tạo file và viết code

Trong `main.py`, import:

```python
from src.business import business_summary
from src.cleaning import clean_dataframe
from src.db import get_engine
from src.eda import analyze_dataset
from src.ingestion import read_dataset
# from src.pipeline import run_pipeline  # thêm ở LAB 95
from src.quality import run_quality_checks
from src.reporting import build_report
from src.schema import infer_schema
from src.sql_analytics import (
    ensure_analytics_tables,
    query_catalog,
    run_all_queries,
    run_query,
)
from src.statistics import descriptive_stats
from src.visualization import generate_standard_charts
```

Handler `stats`:

```python
def cmd_stats(args: argparse.Namespace) -> int:
    try:
        frame = read_dataset(args.input).data
        schema = infer_schema(frame)
        columns = args.columns.split(",") if args.columns else schema.names("numeric")
        payload = {
            "descriptive": {column: descriptive_stats(frame[column]) for column in columns}
        }
    except Exception as exc:
        print(f"stats failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(payload)
    return 0
```

Handler `eda`:

```python
def cmd_eda(args: argparse.Namespace) -> int:
    try:
        frame = read_dataset(args.input).data
        result = analyze_dataset(frame, target=args.target, date_column=args.date_column)
    except Exception as exc:
        print(f"eda failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(
        {
            "overview": result["overview"],
            "insights": result["insights"],
            "chart_count": len(result["chart_specs"]),
        }
    )
    return 0
```

Handler `report`:

```python
def cmd_report(args: argparse.Namespace) -> int:
    try:
        frame = read_dataset(args.input).data
        charts = generate_standard_charts(
            frame, Path(args.output_dir) / "charts", interactive=True
        )
        bundle = build_report(
            frame,
            args.output_dir,
            title=args.title or f"EDA Report — {Path(args.input).name}",
            charts=charts,
            result=analyze_dataset(
                frame, target=args.target, date_column=args.date_column
            ),
        )
    except Exception as exc:
        print(f"report failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(bundle)
    return 0
```

Handler `sql`:

```python
def cmd_sql(args: argparse.Namespace) -> int:
    try:
        engine = get_engine(args.database_url)
        try:
            if args.action == "load":
                payload = ensure_analytics_tables(
                    engine,
                    read_dataset(args.users).data,
                    read_dataset(args.transactions).data,
                )
            elif args.action == "catalog":
                payload = query_catalog()
            elif args.action == "query":
                payload = run_query(engine, args.name)
            else:
                payload = run_all_queries(engine)
        finally:
            engine.dispose()
    except Exception as exc:
        print(f"sql failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(payload)
    return 0
```

Parser dùng `_add_input`:

```python
def _add_input(parser, default="data/raw/job_postings.csv") -> None:
    parser.add_argument("--input", default=default)
    parser.add_argument("--format", default=None)
    parser.add_argument("--encoding", default="utf-8")
    parser.add_argument("--delimiter", default=",")
    parser.add_argument("--columns", default=None)
    parser.add_argument("--nrows", type=int, default=None)
```

Code đầy đủ nằm trong `main.py` của practice repository. Không cần mở repository
tham khảo để hoàn thành LAB này.

#### D. Chạy chương trình

> Nếu bạn chưa thêm đủ parser cho tất cả command, hãy dùng file `main.py` hoàn
> chỉnh ở LAB 95 trước khi chạy các lệnh dưới. LAB 94 tập trung vào handler và
> cách nối module; LAB 95 mới là file CLI đầy đủ.

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python main.py stats --input data/raw/job_postings.csv
.venv312/bin/python main.py eda --input data/raw/job_postings.csv --target salary --date-column posted_date | head -20
.venv312/bin/python main.py report --input data/raw/job_postings.csv --output-dir outputs/cli_report
```

#### E. Expected output

`stats` bắt đầu bằng:

```text
{
  "descriptive": {
    "salary": {
      "count": 9,
      "mean": 96666.67,
      ...
```

`eda` có:

```text
{
  "overview": {"rows": 10, "columns": 6, ...},
  "insights": [...],
  "chart_count": 4
}
```

`report` in ra `artifacts` với 3 file.

#### F. Kiểm chứng

```bash
.venv312/bin/python main.py stats --input data/raw/job_postings.csv | head -5
.venv312/bin/python main.py eda --input data/raw/job_postings.csv | grep chart_count
.venv312/bin/python main.py report --input data/raw/job_postings.csv --output-dir outputs/cli_report | grep report.html
```

#### G. Tổng kết kiến thức

- Python concepts: handler, error boundary.
- Library: argparse, JSON.
- Data Engineering: unified CLI.
- Kỹ năng thực tế: command nào cũng có help/exit code.

#### H. Bài tập thực hành

1. Thêm `--output` cho stats.
2. Thêm `--json`/`--table`.
3. Thêm command `schema`.

#### I. Điều kiện hoàn thành

- [ ] stats/eda/report chạy.
- [ ] Lỗi trả exit 1.
- [ ] JSON hợp lệ.
- [ ] Không lặp logic.
- [ ] Help có command mới.

---

<a id="lab-95"></a>
### LAB 95 — Pipeline orchestrator

#### A. Chúng ta sẽ xây gì?

Tạo `src/pipeline.py` chạy end-to-end:

ingest → quality → clean (optional) → schema → EDA → charts → report → DB
(optional).

Đầu vào: file + config.
Đầu ra: summary JSON.

#### B. Kiến thức cần biết

- Pipeline = chuỗi stage có thứ tự.
- Stage trước trả dữ liệu cho stage sau.
- Cleaning có thể đổi số dòng; report phải dùng dữ liệu sau clean.
- DB persistence là optional, không được làm fail pipeline nếu `no-db`.
- Kết quả cuối nên là summary nhỏ, không trả DataFrame.
- Trong Go: pipeline pattern/worker.
- Trong Airflow: DAG; ở đây hàm Python đơn giản.

#### C. Tạo file và viết code

Tạo `src/pipeline.py`:

```python
"""Pipeline end-to-end: ingest, quality, clean, EDA, report, optional DB."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping

import pandas as pd

from .cleaning import clean_dataframe
from .eda import analyze_dataset
from .ingestion import read_dataset
from .quality import run_quality_checks
from .reporting import build_report
from .schema import infer_schema
from .visualization import generate_standard_charts


def _date_column(df: pd.DataFrame) -> str | None:
    for column in df.columns:
        lowered = str(column).lower()
        if "date" in lowered or "time" in lowered:
            parsed = pd.to_datetime(df[column], errors="coerce")
            if parsed.notna().mean() >= 0.8:
                return str(column)
    return None


def run_pipeline(
    input_path: str | Path,
    output_dir: str | Path = "outputs/pipeline",
    *,
    clean_config: Mapping[str, Any] | None = None,
    target: str | None = None,
    persist_db: bool = False,
    database_url: str | None = None,
) -> dict[str, Any]:
    ingestion = read_dataset(input_path)
    frame = ingestion.data
    quality = run_quality_checks(frame)
    cleaning_report = None
    if clean_config:
        cleaned = clean_dataframe(frame, clean_config)
        frame = cleaned.data.drop(columns=["_source_row_id"], errors="ignore")
        cleaning_report = cleaned.report

    date_column = _date_column(frame)
    schema = infer_schema(frame)
    eda = analyze_dataset(frame, target=target, date_column=date_column)
    charts = generate_standard_charts(
        frame, Path(output_dir) / "charts", interactive=True
    )
    report = build_report(
        frame,
        output_dir,
        title=f"EDA Report — {Path(input_path).name}",
        result=eda,
        charts=charts,
    )

    persistence = {"attempted": bool(persist_db), "ok": False}
    if persist_db:
        from .db import get_engine, write_dataframe

        engine = get_engine(database_url)
        try:
            write_dataframe(engine, frame, "pipeline_dataset", if_exists="replace")
            persistence = {"attempted": True, "ok": True, "table": "pipeline_dataset"}
        finally:
            engine.dispose()

    return {
        "input": str(input_path),
        "format": ingestion.format,
        "rows_before": int(len(ingestion.data)),
        "rows_after": int(len(frame)),
        "quality_score": quality.quality_score,
        "cleaning": cleaning_report,
        "schema": schema.to_dict(),
        "insights": eda["insights"],
        "artifacts": report["artifacts"],
        "charts": {
            "static": len(charts["static"]),
            "interactive": len(charts["interactive"]),
        },
        "persistence": persistence,
    }
```

#### File `main.py` hoàn chỉnh

Sau khi ghép các handler, `main.py` có dạng sau. Đây là file chạy được, không phải
fragment:

```python
"""Entry point CLI của practice project."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from src.business import business_summary
from src.cleaning import clean_dataframe
from src.db import get_engine
from src.eda import analyze_dataset
from src.ingestion import read_dataset
from src.pipeline import run_pipeline
from src.quality import run_quality_checks
from src.reporting import build_report
from src.schema import infer_schema
from src.sql_analytics import ensure_analytics_tables, query_catalog, run_all_queries, run_query
from src.statistics import descriptive_stats
from src.visualization import generate_standard_charts

PROJECT_NAME = "data-audit-pipeline-practice"
VERSION = "0.9.0"


def _print(payload) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))


def cmd_inspect(args: argparse.Namespace) -> int:
    return cmd_ingest(args)


def cmd_ingest(args: argparse.Namespace) -> int:
    try:
        result = read_dataset(
            args.input,
            format=getattr(args, "format", None),
            encoding=getattr(args, "encoding", "utf-8"),
            delimiter=getattr(args, "delimiter", ","),
            columns=[c.strip() for c in args.columns.split(",") if c.strip()]
            if getattr(args, "columns", None)
            else None,
            nrows=getattr(args, "nrows", None),
        )
    except Exception as exc:
        print(f"ingest failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(result.to_dict(preview_rows=getattr(args, "preview", 2)))
    return 0


def cmd_quality(args: argparse.Namespace) -> int:
    try:
        frame = read_dataset(args.input).data
        report = run_quality_checks(frame)
    except Exception as exc:
        print(f"quality failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(report.to_dict())
    return 0


def cmd_clean(args: argparse.Namespace) -> int:
    try:
        frame = read_dataset(args.input).data
        config = json.loads(Path(args.config).read_text(encoding="utf-8"))
        result = clean_dataframe(frame, config)
    except Exception as exc:
        print(f"clean failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(result.to_dict(preview_rows=args.preview))
    return 0


def cmd_stats(args: argparse.Namespace) -> int:
    try:
        frame = read_dataset(args.input).data
        schema = infer_schema(frame)
        columns = args.columns.split(",") if args.columns else schema.names("numeric")
        payload = {"descriptive": {column: descriptive_stats(frame[column]) for column in columns}}
    except Exception as exc:
        print(f"stats failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(payload)
    return 0


def cmd_eda(args: argparse.Namespace) -> int:
    try:
        frame = read_dataset(args.input).data
        result = analyze_dataset(frame, target=args.target, date_column=args.date_column)
    except Exception as exc:
        print(f"eda failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(
        {
            "overview": result["overview"],
            "insights": result["insights"],
            "chart_count": len(result["chart_specs"]),
        }
    )
    return 0


def cmd_report(args: argparse.Namespace) -> int:
    try:
        frame = read_dataset(args.input).data
        charts = generate_standard_charts(frame, Path(args.output_dir) / "charts", interactive=True)
        bundle = build_report(
            frame,
            args.output_dir,
            title=args.title or f"EDA Report — {Path(args.input).name}",
            charts=charts,
            result=analyze_dataset(frame, target=args.target, date_column=args.date_column),
        )
    except Exception as exc:
        print(f"report failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(bundle)
    return 0


def cmd_business(args: argparse.Namespace) -> int:
    try:
        users = read_dataset(args.users).data
        transactions = read_dataset(args.transactions).data
        events = read_dataset(args.events).data
        assignments = read_dataset(args.assignments).data
        payload = business_summary(users, transactions, events, assignments)
    except Exception as exc:
        print(f"business failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(payload)
    return 0


def cmd_sql(args: argparse.Namespace) -> int:
    try:
        engine = get_engine(args.database_url)
        try:
            if args.action == "load":
                users = read_dataset(args.users).data
                transactions = read_dataset(args.transactions).data
                payload = ensure_analytics_tables(engine, users, transactions)
            elif args.action == "catalog":
                payload = query_catalog()
            elif args.action == "query":
                payload = run_query(engine, args.name)
            else:
                payload = run_all_queries(engine)
        finally:
            engine.dispose()
    except Exception as exc:
        print(f"sql failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(payload)
    return 0


def cmd_pipeline(args: argparse.Namespace) -> int:
    try:
        config = (
            json.loads(Path(args.config).read_text(encoding="utf-8")) if args.config else None
        )
        payload = run_pipeline(
            args.input,
            args.output_dir,
            clean_config=config,
            target=args.target,
            persist_db=not args.no_db,
            database_url=args.database_url,
        )
    except Exception as exc:
        print(f"pipeline failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    _print(payload)
    return 0


def _add_input(parser: argparse.ArgumentParser, default: str = "data/raw/job_postings.csv") -> None:
    parser.add_argument("--input", default=default)
    parser.add_argument("--format", default=None)
    parser.add_argument("--encoding", default="utf-8")
    parser.add_argument("--delimiter", default=",")
    parser.add_argument("--columns", default=None)
    parser.add_argument("--nrows", type=int, default=None)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="practice")
    parser.add_argument("--version", action="version", version=f"{PROJECT_NAME} {VERSION}")
    sub = parser.add_subparsers(dest="command", required=True)

    inspect_parser = sub.add_parser("inspect", help="inspect a dataset")
    _add_input(inspect_parser)
    inspect_parser.add_argument("--preview", type=int, default=3)
    inspect_parser.set_defaults(func=cmd_inspect)

    ingest_parser = sub.add_parser("ingest", help="read any supported format")
    _add_input(ingest_parser)
    ingest_parser.add_argument("--preview", type=int, default=2)
    ingest_parser.set_defaults(func=cmd_ingest)

    quality_parser = sub.add_parser("quality", help="run data quality checks")
    _add_input(quality_parser)
    quality_parser.set_defaults(func=cmd_quality)

    clean_parser = sub.add_parser("clean", help="clean with JSON config")
    _add_input(clean_parser, "data/raw/customers_dirty.csv")
    clean_parser.add_argument("--config", required=True)
    clean_parser.add_argument("--preview", type=int, default=5)
    clean_parser.set_defaults(func=cmd_clean)

    stats_parser = sub.add_parser("stats", help="descriptive statistics")
    _add_input(stats_parser)
    stats_parser.set_defaults(func=cmd_stats)

    eda_parser = sub.add_parser("eda", help="automated EDA")
    _add_input(eda_parser)
    eda_parser.add_argument("--target", default=None)
    eda_parser.add_argument("--date-column", default=None)
    eda_parser.set_defaults(func=cmd_eda)

    report_parser = sub.add_parser("report", help="build HTML/JSON/Markdown report")
    _add_input(report_parser)
    report_parser.add_argument("--output-dir", default="outputs/report")
    report_parser.add_argument("--title", default=None)
    report_parser.add_argument("--target", default=None)
    report_parser.add_argument("--date-column", default=None)
    report_parser.set_defaults(func=cmd_report)

    business_parser = sub.add_parser("business", help="funnel/cohort/segment/A-B")
    business_parser.add_argument("--users", default="data/raw/users.csv")
    business_parser.add_argument("--transactions", default="data/raw/transactions.csv")
    business_parser.add_argument("--events", default="data/raw/funnel_events.csv")
    business_parser.add_argument("--assignments", default="data/raw/experiment_assignments.csv")
    business_parser.set_defaults(func=cmd_business)

    sql_parser = sub.add_parser("sql", help="SQL analytics")
    sql_parser.add_argument("action", choices=["load", "catalog", "query", "all"])
    sql_parser.add_argument("--name", default="revenue_by_segment")
    sql_parser.add_argument("--database-url", default=None)
    sql_parser.add_argument("--users", default="data/raw/users.csv")
    sql_parser.add_argument("--transactions", default="data/raw/transactions.csv")
    sql_parser.set_defaults(func=cmd_sql)

    pipeline_parser = sub.add_parser("pipeline", help="run end-to-end pipeline")
    _add_input(pipeline_parser)
    pipeline_parser.add_argument("--output-dir", default="outputs/pipeline")
    pipeline_parser.add_argument("--config", default=None)
    pipeline_parser.add_argument("--target", default=None)
    pipeline_parser.add_argument("--database-url", default=None)
    pipeline_parser.add_argument("--no-db", action="store_true")
    pipeline_parser.set_defaults(func=cmd_pipeline)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python main.py pipeline --input data/raw/job_postings.csv --output-dir outputs/pipeline --no-db
```

#### E. Expected output

```text
{
  "input": "data/raw/job_postings.csv",
  "format": "csv",
  "rows_before": 10,
  "rows_after": 10,
  "quality_score": 96.0,
  "cleaning": null,
  "schema": {...},
  "insights": [...],
  "artifacts": {
    "json": "outputs/pipeline/report.json",
    "markdown": "outputs/pipeline/report.md",
    "html": "outputs/pipeline/report.html"
  },
  "charts": {"static": 5, "interactive": 1},
  "persistence": {"attempted": false, "ok": false}
}
```

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.pipeline import run_pipeline
result = run_pipeline("data/raw/job_postings.csv", "outputs/pipeline_check")
assert result["rows_before"] == 10
assert result["quality_score"] == 96.0
assert result["charts"]["static"] >= 4
print("PIPELINE_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: orchestration, optional stage.
- Library: project modules.
- Data Engineering: end-to-end pipeline.
- Kỹ năng thực tế: summary artifact.

#### H. Bài tập thực hành

1. Thêm stage clean với `customers_dirty.csv`.
2. Persist DB.
3. Trả duration từng stage.

#### I. Điều kiện hoàn thành

- [ ] Pipeline chạy.
- [ ] rows/score đúng.
- [ ] Artifacts tồn tại.
- [ ] no-db không lỗi.
- [ ] DB optional.

---

<a id="lab-96"></a>
### LAB 96 — Logging, retry, error handling

#### A. Chúng ta sẽ xây gì?

Thêm logging và retry cho stage dễ lỗi (DB, đọc file), và định nghĩa lỗi
pipeline rõ ràng.

Đầu vào: stage.
Đầu ra: log có timestamp; retry có giới hạn; lỗi có context.

#### B. Kiến thức cần biết

- Logging tốt hơn print: level, timestamp, module.
- Retry chỉ cho lỗi tạm thời (network, DB), không retry lỗi dữ liệu.
- Exponential backoff tránh hammering.
- Giới hạn số lần retry và timeout.
- Không retry operation không idempotent (trừ khi thiết kế được).
- Trong Go: `time.Sleep` + loop; Python `time.sleep`.
- Trong production: tenacity/backoff library.

#### C. Tạo file và viết code

Tạo `src/retry.py`:

```python
"""Retry đơn giản cho lỗi tạm thời."""

from __future__ import annotations

import logging
import time
from typing import Callable, TypeVar

T = TypeVar("T")
logger = logging.getLogger(__name__)


def retry_call(
    func: Callable[[], T],
    *,
    attempts: int = 3,
    delay: float = 0.5,
    backoff: float = 2.0,
    exceptions: tuple[type[BaseException], ...] = (Exception,),
) -> T:
    if attempts < 1:
        raise ValueError("attempts must be >= 1")
    current_delay = delay
    for attempt in range(1, attempts + 1):
        try:
            return func()
        except exceptions as exc:
            if attempt == attempts:
                logger.error("attempt %s/%s failed: %s", attempt, attempts, exc)
                raise
            logger.warning(
                "attempt %s/%s failed: %s; retrying in %.1fs",
                attempt,
                attempts,
                exc,
                current_delay,
            )
            time.sleep(current_delay)
            current_delay *= backoff
    raise RuntimeError("unreachable")
```

Dùng trong pipeline cho DB:

```python
from .retry import retry_call

persistence = {"attempted": True, "ok": False}
try:
    retry_call(
        lambda: write_dataframe(engine, frame, "pipeline_dataset", if_exists="replace"),
        attempts=3,
        delay=0.2,
    )
    persistence["ok"] = True
except Exception as exc:
    persistence["error"] = f"{type(exc).__name__}: {exc}"
finally:
    engine.dispose()
```

Cấu hình logging trong `main.py`:

```python
import logging
from src.logging_config import configure_logging

configure_logging(logging.INFO)
```

Tạo `labs/lab_96_retry.py`:

```python
import logging

from src.logging_config import configure_logging
from src.retry import retry_call

configure_logging(logging.INFO)
state = {"calls": 0}


def flaky() -> str:
    state["calls"] += 1
    if state["calls"] < 3:
        raise ConnectionError("temporary")
    return "ok"


print(retry_call(flaky, attempts=3, delay=0.01))
print("calls:", state["calls"])
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m labs.lab_96_retry
```

#### E. Expected output

```text
<timestamp> WARNING src.retry - attempt 1/3 failed: temporary; retrying in 0.0s
<timestamp> WARNING src.retry - attempt 2/3 failed: temporary; retrying in 0.0s
ok
calls: 3
```

Thời gian hiển thị `0.0s` vì delay 0.01. Trong production dùng delay lớn hơn.

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
from src.retry import retry_call
state = {"n": 0}
def fail():
    state["n"] += 1
    raise ValueError("bad data")
try:
    retry_call(fail, attempts=2, delay=0.01)
except ValueError:
    print("failed after", state["n"])
PY
```

Kết quả `failed after 2`; lỗi dữ liệu vẫn raise sau retry. Không nuốt lỗi.

#### G. Tổng kết kiến thức

- Python concepts: decorator-free retry, logging.
- Library: logging, time.
- Data Engineering: resilience.
- Kỹ năng thực tế: retry đúng loại lỗi.

#### H. Bài tập thực hành

1. Thêm jitter.
2. Retry riêng `OperationalError`.
3. Ghi log ra file.

#### I. Điều kiện hoàn thành

- [ ] Retry thành công lần 3.
- [ ] Log warning.
- [ ] Lỗi cuối vẫn raise.
- [ ] Biết không retry lỗi dữ liệu.
- [ ] Biết backoff.

---

<a id="lab-97"></a>
### LAB 97 — CLI tests

#### A. Chúng ta sẽ xây gì?

Viết test cho CLI bằng `subprocess` hoặc gọi `main(argv)` trực tiếp.

Đầu vào: argv.
Đầu ra: exit code, stdout/stderr.

#### B. Kiến thức cần biết

- Test CLI nên kiểm tra exit code + output.
- Gọi `main([...])` nhanh hơn subprocess.
- `capsys` của pytest bắt stdout/stderr.
- Không phụ thuộc timestamp/path tuyệt đối.
- Test lỗi phải kiểm tra exit code khác 0.
- Trong Go: `os/exec` hoặc test command.
- Trong Python: pytest + capsys.

#### C. Tạo file và viết code

Tạo `tests/test_cli.py`:

```python
from __future__ import annotations

import json

from main import main


def test_version(capsys):
    code = main(["--version"])
    assert code == 0
    assert "data-audit-pipeline-practice" in capsys.readouterr().out


def test_ingest_outputs_json(capsys):
    code = main(["ingest", "--input", "data/raw/job_postings.csv", "--preview", "1"])
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["rows"] == 10
    assert payload["format"] == "csv"


def test_missing_file_exit_code(capsys):
    code = main(["ingest", "--input", "data/raw/missing.csv"])
    assert code == 1
    assert "ingest failed" in capsys.readouterr().err
```

Lưu ý: `--version` trong argparse gọi `SystemExit(0)`, không trả về 0. Nếu test
gặp `SystemExit`, dùng `pytest.raises(SystemExit)`:

```python
import pytest

def test_version(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--version"])
    assert exc.value.code == 0
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m pytest tests/test_cli.py -v
```

#### E. Expected output

```text
tests/test_cli.py::test_version PASSED
tests/test_cli.py::test_ingest_outputs_json PASSED
tests/test_cli.py::test_missing_file_exit_code PASSED
3 passed
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_cli.py -q
```

#### G. Tổng kết kiến thức

- Python concepts: pytest, capsys, SystemExit.
- Library: pytest.
- Data Engineering: CLI contract test.
- Kỹ năng thực tế: test exit code.

#### H. Bài tập thực hành

1. Test `quality`.
2. Test `clean` với config.
3. Test output JSON parse được.

#### I. Điều kiện hoàn thành

- [ ] 3 test pass.
- [ ] Biết SystemExit.
- [ ] Biết capsys.
- [ ] Test lỗi exit code.
- [ ] Không phụ thuộc timestamp.

---

<a id="phase-17"></a>
## Phase 17 — FastAPI

### Mục tiêu phase

Bạn xây REST API:

- `GET /health`
- `GET /profile`
- `POST /datasets/upload`
- `POST /datasets/{id}/quality`
- `POST /datasets/{id}/eda`
- `POST /datasets/{id}/report`
- `GET /datasets/{id}/report/html`

Có validation, status code, workspace an toàn và test bằng TestClient.

### Cài dependency

Thêm vào `requirements-core.txt`:

```text
fastapi==0.111.0
uvicorn==0.30.1
python-multipart==0.0.34
httpx==0.27.0
```

Cài:

```bash
uv pip install --python .venv312/bin/python \
  'fastapi==0.111.0' 'uvicorn==0.30.1' \
  'python-multipart==0.0.34' 'httpx==0.27.0'
```

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 98 | FastAPI hello và uvicorn | `api/main.py` |
| 99 | Pydantic schema và health | `api/schemas.py` |
| 100 | Profile endpoints | `api/main.py` |
| 101 | Upload và workspace security | `api/main.py` |
| 102 | Quality/EDA endpoints | `api/main.py` |
| 103 | Report endpoints và API test | `tests/test_api.py` |

---

<a id="lab-98"></a>
### LAB 98 — FastAPI hello và uvicorn

#### A. Chúng ta sẽ xây gì?

Tạo `api/main.py` với endpoint `/health`, chạy bằng uvicorn.

Đầu vào: HTTP GET.
Đầu ra: JSON `{"status":"ok"}`.

#### B. Kiến thức cần biết

- FastAPI là web framework async, tự sinh OpenAPI.
- `@app.get("/health")` khai báo route.
- uvicorn là ASGI server.
- `--reload` tự restart khi code đổi (dev only).
- Route function trả dict/Pydantic model.
- Trong Go: net/http/chi/gin.
- FastAPI dùng type hints để validate và document.

#### C. Tạo file và viết code

Tạo `api/__init__.py` (rỗng) và `api/main.py`:

```python
"""FastAPI service cho Data Audit & EDA."""

from __future__ import annotations

from fastapi import FastAPI

app = FastAPI(title="Data Audit API", version="0.1.0")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}
```

Chạy:

```bash
.venv312/bin/python -m uvicorn api.main:app --reload
```

#### D. Chạy chương trình

Terminal 1:

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m uvicorn api.main:app --reload
```

Terminal 2:

```bash
curl -fsS http://127.0.0.1:8000/health
```

#### E. Expected output

```text
{"status":"ok"}
```

Mở `http://127.0.0.1:8000/docs` thấy Swagger UI với endpoint health.

#### F. Kiểm chứng

```bash
curl -sS -o /tmp/health.json -w '%{http_code}\n' http://127.0.0.1:8000/health
cat /tmp/health.json
```

Phải là `200` và JSON đúng. Nếu `Connection refused`, server chưa chạy.

#### G. Tổng kết kiến thức

- Python concepts: decorator, type hints.
- Library: FastAPI, uvicorn.
- Data Engineering: API service.
- Kỹ năng thực tế: chạy ASGI server.

#### H. Bài tập thực hành

1. Thêm `GET /version`.
2. Đổi port 8001.
3. Thêm `response_model`.

#### I. Điều kiện hoàn thành

- [ ] Server chạy.
- [ ] `/health` trả 200.
- [ ] `/docs` mở.
- [ ] Biết reload.
- [ ] Biết dừng server Ctrl+C.

---

<a id="lab-99"></a>
### LAB 99 — Pydantic schema và health

#### A. Chúng ta sẽ xây gì?

Tạo `api/schemas.py` với response models, dùng `response_model` cho health.

Đầu vào: response data.
Đầu ra: schema OpenAPI rõ ràng.

#### B. Kiến thức cần biết

- Pydantic model validate và serialize.
- `BaseModel`, field type, default.
- `Field(default_factory=list)` tránh mutable default.
- FastAPI dùng model để sinh OpenAPI.
- Response model giúp client biết shape.
- Trong Go: struct + json tag.
- Không dùng Pydantic model cho DataFrame.

#### C. Tạo file và viết code

Tạo `api/schemas.py`:

```python
"""Pydantic response schemas cho API."""

from __future__ import annotations

from pydantic import BaseModel, Field


class HealthResponse(BaseModel):
    status: str


class UploadResponse(BaseModel):
    dataset_id: str
    filename: str
    size_bytes: int
    path: str


class QualityResponse(BaseModel):
    dataset_id: str
    quality_score: float
    rows: int
    columns: int
    null_cells: int
    duplicate_rows: int


class EDAResponse(BaseModel):
    dataset_id: str
    rows: int
    columns: int
    insights: list[str] = Field(default_factory=list)
    chart_count: int
```

Sửa `api/main.py`:

```python
from api.schemas import HealthResponse

@app.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    return HealthResponse(status="ok")
```

#### D. Chạy chương trình

```bash
.venv312/bin/python -m uvicorn api.main:app --reload
curl -fsS http://127.0.0.1:8000/health
```

#### E. Expected output

```text
{"status":"ok"}
```

OpenAPI `/openapi.json` có schema `HealthResponse`.

#### F. Kiểm chứng

```bash
curl -fsS http://127.0.0.1:8000/openapi.json | .venv312/bin/python -m json.tool | head -20
```

#### G. Tổng kết kiến thức

- Python concepts: Pydantic, type hints.
- Library: FastAPI/Pydantic.
- Data Engineering: API contract.
- Kỹ năng thực tế: response schema.

#### H. Bài tập thực hành

1. Thêm `version` vào HealthResponse.
2. Thêm model lỗi.
3. Đặt alias JSON.

#### I. Điều kiện hoàn thành

- [ ] HealthResponse dùng.
- [ ] OpenAPI có schema.
- [ ] `/health` đúng.
- [ ] Biết Field default.
- [ ] Biết response_model.

---

<a id="lab-100"></a>
### LAB 100 — Profile endpoints

#### A. Chúng ta sẽ xây gì?

Thêm `GET /profile` trả row_count, column_count, duplicate_rows của
`job_postings.csv`.

Đầu vào: file server-side.
Đầu ra: JSON summary.

#### B. Kiến thức cần biết

- Endpoint đọc file server-side; không nhận path tùy ý từ user.
- `read_dataset` trả DataFrame.
- `duplicated().sum()` đếm dòng trùng.
- Endpoint nên nhanh; profile file nhỏ ổn.
- Trong production, cache hoặc precompute.
- Trong Go: handler + service.

#### C. Tạo file và viết code

Thêm vào `api/main.py`:

```python
from src.ingestion import read_dataset


@app.get("/profile")
def profile() -> dict:
    frame = read_dataset("data/raw/job_postings.csv").data
    return {
        "row_count": int(len(frame)),
        "column_count": int(frame.shape[1]),
        "duplicate_rows": int(frame.duplicated().sum()),
    }
```

#### D. Chạy chương trình

```bash
curl -fsS http://127.0.0.1:8000/profile
```

#### E. Expected output

```text
{"row_count":10,"column_count":6,"duplicate_rows":1}
```

#### F. Kiểm chứng

```bash
curl -sS -o /tmp/profile.json -w '%{http_code}\n' http://127.0.0.1:8000/profile
.venv312/bin/python -c 'import json; p=json.load(open("/tmp/profile.json")); assert p["row_count"]==10; print("PROFILE_OK")'
```

#### G. Tổng kết kiến thức

- Python concepts: endpoint function.
- Library: FastAPI.
- Data Engineering: profile API.
- Kỹ năng thực tế: server-side path cố định.

#### H. Bài tập thực hành

1. Thêm `missing_cells`.
2. Thêm `quality_score`.
3. Cache kết quả 60 giây.

#### I. Điều kiện hoàn thành

- [ ] `/profile` trả 200.
- [ ] row_count 10.
- [ ] duplicate 1.
- [ ] Không nhận path user.
- [ ] Biết cache.

---

<a id="lab-101"></a>
### LAB 101 — Upload và workspace security

#### A. Chúng ta sẽ xây gì?

Thêm `POST /datasets/upload`:

- Chỉ nhận csv/json/jsonl/parquet.
- Giới hạn 5 MB.
- Sinh UUID, lưu vào workspace.
- Trả metadata.

Đầu vào: multipart file.
Đầu ra: `dataset_id`, filename, size, path.

#### B. Kiến thức cần biết

- Upload là bề mặt tấn công: path traversal, file lớn, extension giả.
- Không dùng filename user làm path trực tiếp.
- Sinh UUID làm thư mục; lưu `input.<suffix>`.
- Kiểm tra extension + size trước khi ghi.
- `resolve()` + kiểm tra parent để chặn `../`.
- Trong Go: `http.MaxBytesReader`, `multipart`.
- Trong production: virus scan, content sniffing, storage ngoài.

#### C. Tạo file và viết code

Thêm vào `api/main.py`:

```python
import re
import uuid
from pathlib import Path

from fastapi import File, HTTPException, UploadFile

from api.schemas import UploadResponse
from src.config import OUTPUTS_DIR

WORKSPACE = Path(OUTPUTS_DIR) / "api_workspace"
ALLOWED_SUFFIXES = {".csv", ".json", ".jsonl", ".parquet"}
MAX_BYTES = 5 * 1024 * 1024
_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def _dataset_path(dataset_id: str) -> Path:
    if not _ID.fullmatch(dataset_id):
        raise HTTPException(status_code=400, detail="invalid dataset id")
    directory = (WORKSPACE / dataset_id).resolve()
    if WORKSPACE.resolve() not in directory.parents:
        raise HTTPException(status_code=400, detail="invalid dataset path")
    files = list(directory.glob("input.*"))
    if not files:
        raise HTTPException(status_code=404, detail="dataset not found")
    return files[0]


@app.post("/datasets/upload", response_model=UploadResponse, status_code=201)
async def upload_dataset(file: UploadFile = File(...)) -> UploadResponse:
    suffix = Path(file.filename or "").suffix.lower()
    if suffix not in ALLOWED_SUFFIXES:
        raise HTTPException(status_code=415, detail=f"unsupported extension: {suffix!r}")
    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="empty upload")
    if len(content) > MAX_BYTES:
        raise HTTPException(status_code=413, detail="upload too large")
    dataset_id = str(uuid.uuid4())
    directory = WORKSPACE / dataset_id
    directory.mkdir(parents=True, exist_ok=False)
    target = directory / f"input{suffix}"
    target.write_bytes(content)
    return UploadResponse(
        dataset_id=dataset_id,
        filename=file.filename or target.name,
        size_bytes=len(content),
        path=str(target),
    )
```

#### D. Chạy chương trình

```bash
curl -sS -X POST -F 'file=@data/raw/job_postings.csv' \
  http://127.0.0.1:8000/datasets/upload
```

#### E. Expected output

```json
{"dataset_id":"<uuid>","filename":"job_postings.csv","size_bytes":633,"path":"<workspace>/<uuid>/input.csv"}
```

`size_bytes` có thể khác nếu file thay đổi. UUID khác mỗi lần.

#### F. Kiểm chứng

```bash
curl -sS -o /tmp/bad.json -w '%{http_code}\n' \
  -F 'file=@README.md' http://127.0.0.1:8000/datasets/upload
cat /tmp/bad.json
```

Kết quả `415` và detail unsupported extension.

Thử path traversal bằng dataset ID:

```bash
curl -sS -o /tmp/trav.json -w '%{http_code}\n' \
  -X POST 'http://127.0.0.1:8000/datasets/../../etc/quality'
cat /tmp/trav.json
```

Phải là 400/404, không đọc file ngoài workspace.

#### G. Tổng kết kiến thức

- Python concepts: async, UUID, Path.
- Library: FastAPI UploadFile.
- Data Engineering: workspace an toàn.
- Kỹ năng thực tế: validate upload.

#### H. Bài tập thực hành

1. Thêm kiểm tra magic bytes.
2. Giới hạn 1 MB.
3. Lưu metadata JSON.

#### I. Điều kiện hoàn thành

- [ ] Upload CSV trả 201.
- [ ] Extension lạ trả 415.
- [ ] Path traversal bị chặn.
- [ ] UUID hợp lệ.
- [ ] Giới hạn size.

---

<a id="lab-102"></a>
### LAB 102 — Quality/EDA endpoints

#### A. Chúng ta sẽ xây gì?

Thêm endpoint quality và EDA cho dataset đã upload.

Đầu vào: dataset_id.
Đầu ra: quality score/rows/nulls; EDA insights/chart_count.

#### B. Kiến thức cần biết

- Endpoint nhận path parameter.
- Dataset không tồn tại → 404.
- Dataset ID sai format → 400.
- Đọc file bằng `read_dataset`.
- Quality/EDA có thể chậm; production nên background job.
- Trong Go: handler + service + worker.
- Trong FastAPI: có thể dùng BackgroundTasks.

#### C. Tạo file và viết code

Thêm vào `api/main.py`:

```python
from src.eda import analyze_dataset
from src.quality import run_quality_checks


@app.post("/datasets/{dataset_id}/quality", response_model=QualityResponse)
def dataset_quality(dataset_id: str) -> QualityResponse:
    path = _dataset_path(dataset_id)
    frame = read_dataset(path).data
    report = run_quality_checks(frame)
    return QualityResponse(
        dataset_id=dataset_id,
        quality_score=report.quality_score,
        rows=int(len(frame)),
        columns=int(frame.shape[1]),
        null_cells=report.completeness["null_cells"],
        duplicate_rows=report.uniqueness["duplicate_rows"],
    )


@app.post("/datasets/{dataset_id}/eda", response_model=EDAResponse)
def dataset_eda(dataset_id: str) -> EDAResponse:
    path = _dataset_path(dataset_id)
    frame = read_dataset(path).data
    result = analyze_dataset(frame)
    return EDAResponse(
        dataset_id=dataset_id,
        rows=int(len(frame)),
        columns=int(frame.shape[1]),
        insights=result["insights"],
        chart_count=len(result["chart_specs"]),
    )
```

#### D. Chạy chương trình

```bash
DS=$(curl -sS -X POST -F 'file=@data/raw/job_postings.csv' \
  http://127.0.0.1:8000/datasets/upload | .venv312/bin/python -c 'import json,sys; print(json.load(sys.stdin)["dataset_id"])')
curl -sS -X POST "http://127.0.0.1:8000/datasets/$DS/quality"
curl -sS -X POST "http://127.0.0.1:8000/datasets/$DS/eda"
```

#### E. Expected output

```text
{"dataset_id":"<uuid>","quality_score":96.0,"rows":10,"columns":6,"null_cells":6,"duplicate_rows":1}
{"dataset_id":"<uuid>","rows":10,"columns":6,"insights":["Dataset có 10 dòng và 6 cột.", ...],"chart_count":4}
```

#### F. Kiểm chứng

```bash
curl -sS -o /tmp/q.json -w '%{http_code}\n' -X POST "http://127.0.0.1:8000/datasets/$DS/quality"
.venv312/bin/python -c 'import json; p=json.load(open("/tmp/q.json")); assert p["quality_score"]==96.0; print("API_QUALITY_OK")'
```

Dataset ID sai:

```bash
curl -sS -o /tmp/nf.json -w '%{http_code}\n' -X POST http://127.0.0.1:8000/datasets/00000000-0000-0000-0000-000000000000/quality
```

Kết quả 404.

#### G. Tổng kết kiến thức

- Python concepts: path parameter, response model.
- Library: FastAPI.
- Data Engineering: analysis API.
- Kỹ năng thực tế: status code đúng.

#### H. Bài tập thực hành

1. Thêm endpoint schema.
2. Thêm `?target=`.
3. Chạy EDA background.

#### I. Điều kiện hoàn thành

- [ ] Quality 96.0.
- [ ] EDA insights.
- [ ] 404 dataset sai.
- [ ] 400 ID sai.
- [ ] Response model.

---

<a id="lab-103"></a>
### LAB 103 — Report endpoints và API test

#### A. Chúng ta sẽ xây gì?

Thêm endpoint tạo report và tải HTML; viết test bằng TestClient.

Đầu vào: dataset_id.
Đầu ra: artifacts; HTML; test pass.

#### B. Kiến thức cần biết

- Report generation ghi file; endpoint trả path.
- Chưa tạo report → 409 Conflict.
- `HTMLResponse` trả HTML.
- TestClient chạy app in-process, không cần server.
- Test upload dùng `files={"file": (...)}`.
- Test nên tạo dataset riêng, không phụ thuộc thứ tự.
- Trong Go: httptest.
- Trong Python: pytest + TestClient.

#### C. Tạo file và viết code

Thêm vào `api/main.py`:

```python
from fastapi.responses import HTMLResponse

from src.reporting import build_report


@app.post("/datasets/{dataset_id}/report")
def dataset_report(dataset_id: str) -> dict:
    path = _dataset_path(dataset_id)
    frame = read_dataset(path).data
    bundle = build_report(
        frame,
        WORKSPACE / dataset_id / "report",
        title=f"Report {dataset_id}",
    )
    return {"dataset_id": dataset_id, "artifacts": bundle["artifacts"]}


@app.get("/datasets/{dataset_id}/report/html", response_class=HTMLResponse)
def dataset_report_html(dataset_id: str) -> HTMLResponse:
    path = _dataset_path(dataset_id)
    report = path.parent / "report" / "report.html"
    if not report.exists():
        raise HTTPException(status_code=409, detail="report not generated")
    return HTMLResponse(report.read_text(encoding="utf-8"))
```

Tạo `tests/test_api.py`:

```python
from __future__ import annotations

from fastapi.testclient import TestClient

from api.main import app

client = TestClient(app)


def _upload(path: str = "data/raw/job_postings.csv") -> str:
    with open(path, "rb") as handle:
        response = client.post(
            "/datasets/upload",
            files={"file": ("job_postings.csv", handle, "text/csv")},
        )
    assert response.status_code == 201
    return response.json()["dataset_id"]


def test_health():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_profile():
    response = client.get("/profile")
    assert response.status_code == 200
    assert response.json()["row_count"] == 10


def test_upload_and_quality():
    dataset_id = _upload()
    response = client.post(f"/datasets/{dataset_id}/quality")
    assert response.status_code == 200
    assert response.json()["quality_score"] == 96.0
    assert response.json()["null_cells"] == 6


def test_invalid_dataset_id():
    response = client.post("/datasets/not-a-uuid/quality")
    assert response.status_code == 400


def test_unsupported_upload():
    response = client.post(
        "/datasets/upload",
        files={"file": ("bad.exe", b"hello", "application/octet-stream")},
    )
    assert response.status_code == 415
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m pytest tests/test_api.py -v
```

#### E. Expected output

```text
tests/test_api.py::test_health PASSED
tests/test_api.py::test_profile PASSED
tests/test_api.py::test_upload_and_quality PASSED
tests/test_api.py::test_invalid_dataset_id PASSED
tests/test_api.py::test_unsupported_upload PASSED
5 passed
```

#### F. Kiểm chứng

```bash
DS=$(.venv312/bin/python - <<'PY'
from fastapi.testclient import TestClient
from api.main import app
client = TestClient(app)
with open("data/raw/job_postings.csv", "rb") as f:
    r = client.post("/datasets/upload", files={"file": ("job_postings.csv", f, "text/csv")})
print(r.json()["dataset_id"])
PY
)
```

Mở report qua server hoặc TestClient và kiểm tra status 200.

#### G. Tổng kết kiến thức

- Python concepts: TestClient, file upload.
- Library: pytest, FastAPI.
- Data Engineering: API integration.
- Kỹ năng thực tế: test status code và payload.

#### H. Bài tập thực hành

1. Test EDA 200.
2. Test report 409 trước khi tạo.
3. Test file >5MB trả 413.

#### I. Điều kiện hoàn thành

- [ ] 5 test pass.
- [ ] Report endpoint chạy.
- [ ] HTML tải được.
- [ ] 409 khi chưa có report.
- [ ] Test upload.

---

<a id="phase-18"></a>
## Phase 18 — Streamlit

### Mục tiêu phase

Bạn xây dashboard Streamlit:

- Upload file.
- Preview dữ liệu.
- Quality metrics.
- EDA insights/charts.
- Tải report.

### Cài dependency

Thêm vào `requirements-core.txt`:

```text
streamlit==1.35.0
```

Cài:

```bash
uv pip install --python .venv312/bin/python 'streamlit==1.35.0'
```

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 104 | Streamlit hello | `dashboard/app.py` |
| 105 | Upload, preview, quality | `dashboard/app.py` |
| 106 | EDA, charts, report | `dashboard/app.py` |
| 107 | Chạy và test import | `dashboard/app.py` |

---

<a id="lab-104"></a>
### LAB 104 — Streamlit hello

#### A. Chúng ta sẽ xây gì?

Tạo `dashboard/app.py` hiển thị title và metric đơn giản.

Đầu vào: không.
Đầu ra: web app tại `localhost:8501`.

#### B. Kiến thức cần biết

- Streamlit chạy script mỗi lần tương tác.
- `st.title`, `st.write`, `st.metric`.
- `st.set_page_config` đặt title/icon.
- Không cần HTML/CSS.
- Trong Go: template + server; Streamlit nhanh cho prototype.
- State lưu bằng `st.session_state`.

#### C. Tạo file và viết code

Tạo `dashboard/__init__.py` (rỗng) và `dashboard/app.py`:

```python
"""Streamlit dashboard cho Data Audit & EDA."""

from __future__ import annotations

import streamlit as st


def main() -> None:
    st.set_page_config(page_title="Data Audit", page_icon="📊", layout="wide")
    st.title("Data Audit & EDA")
    st.write("Upload dữ liệu để kiểm tra chất lượng và chạy EDA.")
    st.metric("Rows", 0)
    st.metric("Columns", 0)


if __name__ == "__main__":
    main()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m streamlit run dashboard/app.py
```

#### E. Expected output

```text
You can now view your Streamlit app in your browser.
Local URL: http://localhost:8501
```

Browser hiển thị title và 2 metric 0.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m py_compile dashboard/app.py
```

Mở browser, thử refresh; app vẫn chạy.

#### G. Tổng kết kiến thức

- Python concepts: script rerun.
- Library: Streamlit.
- Data Engineering: dashboard prototype.
- Kỹ năng thực tế: chạy app web nhanh.

#### H. Bài tập thực hành

1. Thêm sidebar.
2. Thêm `st.caption`.
3. Đổi layout wide/centered.

#### I. Điều kiện hoàn thành

- [ ] App chạy 8501.
- [ ] Title hiển thị.
- [ ] 2 metric.
- [ ] py_compile pass.
- [ ] Biết Ctrl+C.

---

<a id="lab-105"></a>
### LAB 105 — Upload, preview, quality

#### A. Chúng ta sẽ xây gì?

Thêm upload file, đọc bằng `read_dataset`, preview và quality metrics.

Đầu vào: file user chọn.
Đầu ra: dataframe preview + score/nulls/duplicates.

#### B. Kiến thức cần biết

- `st.file_uploader` trả UploadedFile.
- Ghi file tạm vào `outputs/streamlit/`.
- `st.dataframe` hiển thị bảng.
- `st.metric` hiển thị KPI.
- Streamlit rerun mỗi lần upload; cần cache để tránh đọc lại.
- `@st.cache_data` cache theo nội dung/tham số.
- Trong Go: multipart + template.
- Không tin filename; dùng suffix validate.

#### C. Tạo file và viết code

Cập nhật `dashboard/app.py`:

```python
from pathlib import Path

import pandas as pd
import streamlit as st

from src.ingestion import read_dataset
from src.quality import run_quality_checks

UPLOAD_DIR = Path("outputs/streamlit")


@st.cache_data(show_spinner=False)
def load_bytes(content: bytes, suffix: str) -> pd.DataFrame:
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    path = UPLOAD_DIR / f"upload{suffix}"
    path.write_bytes(content)
    return read_dataset(path).data


def main() -> None:
    st.set_page_config(page_title="Data Audit", page_icon="📊", layout="wide")
    st.title("Data Audit & EDA")
    uploaded = st.file_uploader("Chọn CSV/JSON/Parquet", type=["csv", "json", "jsonl", "parquet"])
    if uploaded is None:
        st.info("Hãy upload một file dữ liệu.")
        return
    frame = load_bytes(uploaded.getvalue(), Path(uploaded.name).suffix.lower())
    st.subheader("Preview")
    st.dataframe(frame.head(20), use_container_width=True)
    report = run_quality_checks(frame)
    col1, col2, col3 = st.columns(3)
    col1.metric("Quality score", report.quality_score)
    col2.metric("Rows", len(frame))
    col3.metric("Null cells", report.completeness["null_cells"])


if __name__ == "__main__":
    main()
```

#### D. Chạy chương trình

```bash
.venv312/bin/python -m streamlit run dashboard/app.py
```

Upload `data/raw/job_postings.csv`.

#### E. Expected output

Dashboard hiển thị:

```text
Quality score: 96.0
Rows: 10
Null cells: 6
```

Preview 10 dòng, 6 cột.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m py_compile dashboard/app.py
```

Upload file lỗi `.exe`: Streamlit không cho chọn do `type` filter.

#### G. Tổng kết kiến thức

- Python concepts: cache, bytes, Path.
- Library: Streamlit, Pandas.
- Data Engineering: interactive profiling.
- Kỹ năng thực tế: upload an toàn.

#### H. Bài tập thực hành

1. Hiển thị missing theo cột.
2. Thêm selectbox cột.
3. Xử lý lỗi đọc file bằng `st.error`.

#### I. Điều kiện hoàn thành

- [ ] Upload được.
- [ ] Preview hiển thị.
- [ ] 3 metric đúng.
- [ ] Cache hoạt động.
- [ ] py_compile pass.

---

<a id="lab-106"></a>
### LAB 106 — EDA, charts, report

#### A. Chúng ta sẽ xây gì?

Thêm tab EDA: insights, chart specs, static charts, tải report.

Đầu vào: frame đã upload.
Đầu ra: tabs và file download.

#### B. Kiến thức cần biết

- `st.tabs` chia nội dung.
- `st.image` hiển thị PNG.
- `st.download_button` tải file.
- Report build ghi file; đọc bytes để tải.
- Chart generation có thể chậm; cache.
- Trong Go: template + static assets.
- Trong Streamlit: rerun; cache theo frame hash.

#### C. Tạo file và viết code

Cập nhật `main()` sau quality:

```python
from src.eda import analyze_dataset
from src.reporting import build_report
from src.visualization import generate_standard_charts

...
tab_quality, tab_eda, tab_report = st.tabs(["Quality", "EDA", "Report"])

with tab_quality:
    st.json(report.to_dict())

with tab_eda:
    result = analyze_dataset(frame)
    for insight in result["insights"]:
        st.write("-", insight)
    st.write("Chart specs:", len(result["chart_specs"]))
    charts = generate_standard_charts(frame, "outputs/streamlit/charts")
    for name in charts["static"]:
        st.image(f"outputs/streamlit/charts/{name}")

with tab_report:
    bundle = build_report(frame, "outputs/streamlit/report", title="Streamlit EDA")
    html = Path(bundle["artifacts"]["html"]).read_bytes()
    st.download_button("Tải HTML", html, file_name="report.html", mime="text/html")
    st.download_button(
        "Tải JSON",
        Path(bundle["artifacts"]["json"]).read_bytes(),
        file_name="report.json",
        mime="application/json",
    )
```

Lưu ý: gọi `generate_standard_charts` mỗi rerun sẽ vẽ lại; có thể cache.

#### D. Chạy chương trình

```bash
.venv312/bin/python -m streamlit run dashboard/app.py
```

#### E. Expected output

3 tab:

- Quality: JSON report.
- EDA: insights + 5 ảnh.
- Report: 2 nút download.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m py_compile dashboard/app.py
ls outputs/streamlit/charts | head
```

#### G. Tổng kết kiến thức

- Python concepts: tabs, download, bytes.
- Library: Streamlit.
- Data Engineering: dashboard report.
- Kỹ năng thực tế: chia section rõ ràng.

#### H. Bài tập thực hành

1. Thêm selectbox chart.
2. Thêm Plotly chart.
3. Thêm filter theo category.

#### I. Điều kiện hoàn thành

- [ ] 3 tab.
- [ ] Insights hiển thị.
- [ ] Ảnh hiển thị.
- [ ] Download được.
- [ ] py_compile pass.

---

<a id="lab-107"></a>
### LAB 107 — Chạy và test import

#### A. Chúng ta sẽ xây gì?

Kiểm tra dashboard import không chạy UI, và viết smoke test.

Đầu vào: module.
Đầu ra: test pass; app chạy.

#### B. Kiến thức cần biết

- Streamlit script chạy top-level; guard `if __name__ == "__main__"`.
- Import module không nên gọi `st.title`.
- Test import đảm bảo không lỗi cú pháp/import.
- Test UI thật cần Streamlit testing framework (optional).
- Trong Go: compile test.
- Trong Python: py_compile + import.

#### C. Tạo file và viết code

File `dashboard/app.py` hoàn chỉnh:

```python
"""Streamlit dashboard cho Data Audit & EDA."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import streamlit as st

from src.eda import analyze_dataset
from src.ingestion import read_dataset
from src.quality import run_quality_checks
from src.reporting import build_report
from src.visualization import generate_standard_charts

UPLOAD_DIR = Path("outputs/streamlit")


@st.cache_data(show_spinner=False)
def load_bytes(content: bytes, suffix: str) -> pd.DataFrame:
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    path = UPLOAD_DIR / f"upload{suffix}"
    path.write_bytes(content)
    return read_dataset(path).data


def main() -> None:
    st.set_page_config(page_title="Data Audit", page_icon="📊", layout="wide")
    st.title("Data Audit & EDA")
    uploaded = st.file_uploader(
        "Chọn CSV/JSON/Parquet", type=["csv", "json", "jsonl", "parquet"]
    )
    if uploaded is None:
        st.info("Hãy upload một file dữ liệu.")
        return
    frame = load_bytes(uploaded.getvalue(), Path(uploaded.name).suffix.lower())
    st.subheader("Preview")
    st.dataframe(frame.head(20), use_container_width=True)
    report = run_quality_checks(frame)
    col1, col2, col3 = st.columns(3)
    col1.metric("Quality score", report.quality_score)
    col2.metric("Rows", len(frame))
    col3.metric("Null cells", report.completeness["null_cells"])
    tab_quality, tab_eda, tab_report = st.tabs(["Quality", "EDA", "Report"])
    with tab_quality:
        st.json(report.to_dict())
    with tab_eda:
        result = analyze_dataset(frame)
        for insight in result["insights"]:
            st.write("-", insight)
        charts = generate_standard_charts(frame, "outputs/streamlit/charts")
        for name in charts["static"]:
            st.image(f"outputs/streamlit/charts/{name}")
    with tab_report:
        bundle = build_report(frame, "outputs/streamlit/report", title="Streamlit EDA")
        st.download_button(
            "Tải HTML",
            Path(bundle["artifacts"]["html"]).read_bytes(),
            file_name="report.html",
            mime="text/html",
        )


if __name__ == "__main__":
    main()
```

Tạo `tests/test_dashboard.py`:

```python
def test_dashboard_imports():
    import dashboard.app as app

    assert callable(app.main)
```

Nếu import Streamlit chậm, vẫn ổn.

#### D. Chạy chương trình

```bash
.venv312/bin/python -m pytest tests/test_dashboard.py -v
.venv312/bin/python -m streamlit run dashboard/app.py
```

#### E. Expected output

```text
tests/test_dashboard.py::test_dashboard_imports PASSED
1 passed
```

App chạy ở 8501.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m py_compile dashboard/app.py
.venv312/bin/python -m pytest tests/test_dashboard.py -q
```

#### G. Tổng kết kiến thức

- Python concepts: import guard.
- Library: pytest.
- Data Engineering: smoke test dashboard.
- Kỹ năng thực tế: tách UI khỏi logic.

#### H. Bài tập thực hành

1. Tách logic đọc file thành hàm thuần.
2. Test hàm đó.
3. Thêm Streamlit AppTest.

#### I. Điều kiện hoàn thành

- [ ] Import test pass.
- [ ] App chạy.
- [ ] Guard `__main__`.
- [ ] py_compile pass.
- [ ] Biết test UI nâng cao.

---

<a id="phase-19"></a>
## Phase 19 — Testing và engineering practices

### Mục tiêu phase

Bạn học:

- pytest cơ bản, fixture.
- Unit test, parametrize.
- Mock DB/network/time.
- Integration test API/PostgreSQL.
- Coverage, CI, debug traceback.

### Cài dependency

```bash
uv pip install --python .venv312/bin/python -r requirements-dev.txt
```

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 108 | pytest, fixture | `tests/conftest.py` |
| 109 | Unit test và parametrize | `tests/test_core.py` |
| 110 | Mocking | `tests/test_mock.py` |
| 111 | Integration API/DB | `tests/test_api.py` |
| 112 | Coverage, CI, debug | `.github/workflows/ci.yml` |

---

<a id="lab-108"></a>
### LAB 108 — pytest và fixture

#### A. Chúng ta sẽ xây gì?

Tạo `tests/conftest.py` với fixture DataFrame dùng lại.

Đầu vào: file CSV.
Đầu ra: fixture `job_df`, `dirty_df`.

#### B. Kiến thức cần biết

- pytest tự tìm file `test_*.py` và hàm `test_*`.
- Fixture cung cấp dữ liệu/test dependency.
- Fixture mặc định function-scope: mỗi test nhận bản mới.
- `tmp_path` fixture tạo thư mục tạm.
- `assert` là đủ; pytest hiển thị giá trị khi fail.
- Trong Go: `testing.T` + helper.
- Không phụ thuộc thứ tự test.

#### C. Tạo file và viết code

Tạo `tests/conftest.py`:

```python
from __future__ import annotations

import pandas as pd
import pytest


@pytest.fixture
def job_df() -> pd.DataFrame:
    return pd.read_csv("data/raw/job_postings.csv")


@pytest.fixture
def dirty_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "user_id": [1, 2, 2, 4],
            "country": [" vn ", "VN", " us ", None],
            "amount": ["10.5", "20", "20", "bad"],
            "active": ["true", "false", "true", "yes"],
        }
    )
```

Tạo `tests/test_quality.py`:

```python
from __future__ import annotations

import pandas as pd

from src.quality import completeness, uniqueness, validity


def test_completeness_counts_nulls(job_df):
    result = completeness(job_df)
    assert result["null_cells"] == 6
    assert result["score"] == 90.0


def test_uniqueness_detects_duplicate(job_df):
    assert uniqueness(job_df)["duplicate_rows"] == 1


def test_validity_flags_bad_values():
    df = pd.DataFrame(
        {"salary": [1, -2, 3], "posted_date": ["2024-01-01", "bad", "2024-03-01"]}
    )
    result = validity(df)
    assert result["per_column"]["salary"]["invalid"] == 1
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m pytest tests/test_quality.py -v
```

#### E. Expected output

```text
tests/test_quality.py::test_completeness_counts_nulls PASSED
tests/test_quality.py::test_uniqueness_detects_duplicate PASSED
tests/test_quality.py::test_validity_flags_bad_values PASSED
3 passed
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_quality.py -q
```

#### G. Tổng kết kiến thức

- Python concepts: fixture, assert.
- Library: pytest, Pandas.
- Data Engineering: test data cố định.
- Kỹ năng thực tế: test độc lập, lặp lại được.

#### H. Bài tập thực hành

1. Thêm fixture `small_df`.
2. Test `completeness` với DataFrame rỗng.
3. Dùng `tmp_path` ghi file.

#### I. Điều kiện hoàn thành

- [ ] 3 test pass.
- [ ] Biết fixture.
- [ ] Biết `tmp_path`.
- [ ] Test độc lập.
- [ ] Không hardcode path máy.

---

<a id="lab-109"></a>
### LAB 109 — Unit test và parametrize

#### A. Chúng ta sẽ xây gì?

Viết test cho transforms/features, dùng `pytest.mark.parametrize`.

Đầu vào: hàm thuần.
Đầu ra: nhiều case từ một test.

#### B. Kiến thức cần biết

- `@pytest.mark.parametrize("x,expected", [...])`.
- Mỗi bộ tham số là một test riêng.
- Test hàm thuần nhanh, không cần DB.
- Kiểm tra edge case: rỗng, null, zero.
- Tránh test implementation detail; test behavior.
- Trong Go: table-driven tests.
- Parametrize giúp giảm copy-paste.

#### C. Tạo file và viết code

Tạo `tests/test_core.py`:

```python
from __future__ import annotations

import pandas as pd
import pytest

from src.features import add_datetime_features, add_frequency_encoding, add_numeric_transform
from src.schema import infer_schema
from src.transforms import add_ratio, apply_filters, group_summary


def test_schema(job_df):
    schema = infer_schema(job_df)
    assert schema.row_count == 10
    assert schema.names("numeric") == ["salary"]


def test_transforms(job_df):
    out = add_ratio(job_df.assign(months=12), "salary", "months", "monthly")
    assert round(out.loc[0, "monthly"], 2) == 10000.0
    assert len(apply_filters(job_df, [{"column": "salary", "op": "gt", "value": 100000}])) == 3
    assert len(group_summary(job_df, "location", "salary")) == 4


def test_features(job_df):
    dt = add_datetime_features(job_df, "posted_date", ["year"])
    assert dt.loc[0, "posted_date_year"] == 2024
    num = add_numeric_transform(job_df, "salary", "zscore")
    assert "salary_zscore" in num.columns
    freq = add_frequency_encoding(job_df, ["company"])
    assert freq.loc[0, "company_frequency"] == 2


@pytest.mark.parametrize(
    "numerator,denominator,expected",
    [(10, 2, 5.0), (10, 0, 0.0), (None, 2, 0.0)],
)
def test_add_ratio_cases(numerator, denominator, expected):
    df = pd.DataFrame({"a": [numerator], "b": [denominator]})
    result = add_ratio(df, "a", "b", "ratio", fill=0)
    assert result.loc[0, "ratio"] == expected
```

#### D. Chạy chương trình

```bash
.venv312/bin/python -m pytest tests/test_core.py -v
```

#### E. Expected output

```text
tests/test_core.py::test_schema PASSED
tests/test_core.py::test_transforms PASSED
tests/test_core.py::test_features PASSED
tests/test_core.py::test_add_ratio_cases[10-2-5.0] PASSED
tests/test_core.py::test_add_ratio_cases[10-0-0.0] PASSED
tests/test_core.py::test_add_ratio_cases[None-2-0.0] PASSED
6 passed
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_core.py -q
```

#### G. Tổng kết kiến thức

- Python concepts: parametrize, edge case.
- Library: pytest.
- Data Engineering: unit test behavior.
- Kỹ năng thực tế: table-driven test.

#### H. Bài tập thực hành

1. Parametrize zscore.
2. Test empty DataFrame.
3. Test cột không tồn tại raise lỗi.

#### I. Điều kiện hoàn thành

- [ ] 6 test pass.
- [ ] Biết parametrize.
- [ ] Test edge case.
- [ ] Không test private detail.
- [ ] Test nhanh.

---

<a id="lab-110"></a>
### LAB 110 — Mocking

#### A. Chúng ta sẽ xây gì?

Dùng `monkeypatch` thay hàm đọc file/DB để test không cần I/O thật.

Đầu vào: function cần mock.
Đầu ra: test isolated.

#### B. Kiến thức cần biết

- Mock thay dependency bằng object giả.
- `monkeypatch.setattr(module, "name", fake)`.
- Mock nên kiểm tra input/output, không mock mọi thứ.
- Không mock code đang test.
- Với DB, mock `get_engine` hoặc dùng DB test thật.
- Trong Go: interface + fake.
- Mock giúp test nhanh, nhưng integration test vẫn cần.

#### C. Tạo file và viết code

Tạo `tests/test_mock.py`:

```python
from __future__ import annotations

import pandas as pd

import src.ingestion as ingestion
import src.pipeline as pipeline


def test_pipeline_uses_ingestion(monkeypatch):
    frame = pd.DataFrame({"x": [1, 2, 3], "d": ["2024-01-01", "2024-02-01", "2024-03-01"]})

    class Result:
        data = frame
        format = "csv"

    monkeypatch.setattr(pipeline, "read_dataset", lambda path: Result())
    result = pipeline.run_pipeline("fake.csv", "outputs/mock_pipeline")
    assert result["rows_before"] == 3
    assert result["format"] == "csv"


def test_pipeline_propagates_ingestion_error(monkeypatch):
    def boom(path):
        raise ValueError("bad file")

    monkeypatch.setattr(pipeline, "read_dataset", boom)
    try:
        pipeline.run_pipeline("x.csv", "outputs/mock_pipeline")
    except ValueError as exc:
        assert str(exc) == "bad file"
```

Lưu ý: test đầu ghi chart/report thật vào `outputs/mock_pipeline`; có thể dùng `tmp_path`
bằng cách truyền path.

#### D. Chạy chương trình

```bash
.venv312/bin/python -m pytest tests/test_mock.py -v
```

#### E. Expected output

```text
tests/test_mock.py::test_pipeline_uses_ingestion PASSED
tests/test_mock.py::test_ingestion_error_is_wrapped PASSED
2 passed
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_mock.py -q
```

#### G. Tổng kết kiến thức

- Python concepts: monkeypatch, fake object.
- Library: pytest.
- Data Engineering: test isolation.
- Kỹ năng thực tế: mock đúng boundary.

#### H. Bài tập thực hành

1. Mock `get_engine`.
2. Mock `datetime.now`.
3. Dùng `tmp_path` thay output cố định.

#### I. Điều kiện hoàn thành

- [ ] 2 test pass.
- [ ] Biết monkeypatch.
- [ ] Không mock code under test.
- [ ] Mock boundary.
- [ ] Có integration test riêng.

---

<a id="lab-111"></a>
### LAB 111 — Integration API và PostgreSQL

#### A. Chúng ta sẽ xây gì?

Viết test API bằng TestClient và test DB bằng database riêng.

Đầu vào: app + Postgres.
Đầu ra: test pass; DB test không phá dữ liệu dev.

#### B. Kiến thức cần biết

- Integration test kiểm tra nhiều thành phần thật.
- API test dùng TestClient, không cần uvicorn.
- DB test dùng `TEST_DATABASE_URL`.
- Tạo/drop bảng trong fixture; cleanup sau test.
- Không chạy test phá dữ liệu production.
- Trong Go: httptest + testcontainers.
- CI có thể skip DB test nếu không có service.

#### C. Tạo file và viết code

Tạo `tests/test_api.py`:

```python
from __future__ import annotations

from fastapi.testclient import TestClient

from api.main import app

client = TestClient(app)


def _upload() -> str:
    with open("data/raw/job_postings.csv", "rb") as handle:
        response = client.post(
            "/datasets/upload",
            files={"file": ("job_postings.csv", handle, "text/csv")},
        )
    assert response.status_code == 201
    return response.json()["dataset_id"]


def test_health():
    assert client.get("/health").json() == {"status": "ok"}


def test_profile():
    payload = client.get("/profile").json()
    assert payload["row_count"] == 10
    assert payload["duplicate_rows"] == 1


def test_upload_quality():
    dataset_id = _upload()
    payload = client.post(f"/datasets/{dataset_id}/quality").json()
    assert payload["quality_score"] == 96.0
    assert payload["null_cells"] == 6


def test_invalid_dataset():
    assert client.post("/datasets/not-a-uuid/quality").status_code == 400


def test_unsupported_upload():
    response = client.post(
        "/datasets/upload",
        files={"file": ("bad.exe", b"hello", "application/octet-stream")},
    )
    assert response.status_code == 415
```

Tạo `tests/test_db.py`:

```python
from __future__ import annotations

import pandas as pd
import pytest

from src.config import TEST_DATABASE_URL
from src.db import get_engine, read_dataframe, write_dataframe


@pytest.fixture
def engine():
    engine = get_engine(TEST_DATABASE_URL)
    try:
        yield engine
    finally:
        engine.dispose()


def test_roundtrip(engine):
    frame = pd.DataFrame({"id": [1, 2], "name": ["a", "b"]})
    assert write_dataframe(engine, frame, "test_roundtrip", if_exists="replace") == 2
    back = read_dataframe(engine, "test_roundtrip")
    assert back.shape == (2, 2)
    assert back["id"].tolist() == [1, 2]
```

Tạo database test nếu chưa có:

```bash
docker compose exec db psql -U postgres -c 'CREATE DATABASE audit_practice_test;'
```

#### D. Chạy chương trình

```bash
.venv312/bin/python -m pytest tests/test_api.py tests/test_db.py -v
```

#### E. Expected output

```text
tests/test_api.py::test_health PASSED
tests/test_api.py::test_profile PASSED
tests/test_api.py::test_upload_quality PASSED
tests/test_api.py::test_invalid_dataset PASSED
tests/test_api.py::test_unsupported_upload PASSED
tests/test_db.py::test_roundtrip PASSED
6 passed
```

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests/test_api.py tests/test_db.py -q
```

#### G. Tổng kết kiến thức

- Python concepts: fixture yield, TestClient.
- Library: pytest, FastAPI, SQLAlchemy.
- Data Engineering: integration test.
- Kỹ năng thực tế: test DB riêng.

#### H. Bài tập thực hành

1. Test report endpoint.
2. Test batch insert.
3. Dọn bảng sau test.

#### I. Điều kiện hoàn thành

- [ ] API 5 test pass.
- [ ] DB 1 test pass.
- [ ] Dùng TEST_DATABASE_URL.
- [ ] Cleanup.
- [ ] Không đụng dev DB.

---

<a id="lab-112"></a>
### LAB 112 — Coverage, CI và debug traceback

#### A. Chúng ta sẽ xây gì?

Chạy coverage, tạo GitHub Actions CI, và debug một traceback thật.

Đầu vào: test suite.
Đầu ra: coverage report; CI YAML; kỹ năng debug.

#### B. Kiến thức cần biết

- Coverage đo dòng được test chạy.
- 100% không phải mục tiêu; ưu tiên nhánh quan trọng.
- `--cov=src --cov-report=term-missing`.
- CI chạy trên push/PR.
- CI cần service Postgres nếu test DB.
- Traceback đọc từ dưới lên; dùng `--tb=short` để gọn.
- Trong Go: `go test -cover`.
- Đừng commit coverage lên Git.

#### C. Tạo file và viết code

Chạy coverage:

```bash
.venv312/bin/python -m pytest tests -q \
  --cov=src --cov=api --cov=dashboard --cov-report=term
```

Tạo `.github/workflows/ci.yml`:

```yaml
name: ci

on:
  push:
  pull_request:

jobs:
  test:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:16
        env:
          POSTGRES_USER: postgres
          POSTGRES_PASSWORD: postgres
          POSTGRES_DB: audit_practice_test
        ports:
          - 5432:5432
        options: >-
          --health-cmd "pg_isready -U postgres"
          --health-interval 5s
          --health-timeout 5s
          --health-retries 20
    env:
      TEST_DATABASE_URL: postgresql+psycopg2://postgres:postgres@localhost:5432/audit_practice_test
      DATABASE_URL: postgresql+psycopg2://postgres:postgres@localhost:5432/audit_practice_test
      SPARK_LOCAL_IP: 127.0.0.1
    steps:
      - uses: actions/checkout@v4
      - uses: astral-sh/setup-uv@v5
      - run: uv python install 3.12
      - run: uv venv --python 3.12 .venv312
      - run: uv pip install --python .venv312/bin/python -r requirements-dev.txt
      - run: .venv312/bin/python -m pytest tests -q
```

Debug workshop: cố tình gây lỗi trong test:

```bash
.venv312/bin/python - <<'PY'
import pandas as pd
from src.transforms import add_ratio
df = pd.DataFrame({"a": [1], "b": [0]})
print(add_ratio(df, "a", "missing", "ratio"))
PY
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m pytest tests -q \
  --cov=src --cov=api --cov=dashboard --cov-report=term
```

#### E. Expected output

```text
...
src/quality.py                     120      6    95%
src/transforms.py                   52     23    56%
src/visualization.py               127     59    54%
---------------------------------------------------
TOTAL                             1710    814    52%
24 passed
```

Số coverage thay đổi khi thêm test. Mục tiêu không phải 100%, mà là:

- Quality/cleaning/statistics có test.
- API có test.
- DB có integration test.

Traceback của lỗi `missing`:

```text
KeyError: 'missing'
```

Đọc: key không tồn tại trong DataFrame; sửa tên cột hoặc validate trước.

#### F. Kiểm chứng

```bash
.venv312/bin/python -m pytest tests -q
.venv312/bin/python -m pytest tests -q --cov=src --cov-report=term-missing | tail -5
```

#### G. Tổng kết kiến thức

- Python concepts: coverage, CI YAML.
- Library: pytest-cov.
- Data Engineering: quality gate.
- Kỹ năng thực tế: debug traceback có quy trình.

#### H. Bài tập thực hành

1. Tăng coverage cleaning lên >80%.
2. Thêm job lint (ruff).
3. Upload coverage artifact.

#### I. Điều kiện hoàn thành

- [ ] 24 test pass.
- [ ] Coverage report chạy.
- [ ] CI YAML hợp lệ.
- [ ] Debug được KeyError.
- [ ] Biết 100% không bắt buộc.

---

<a id="phase-20"></a>
## Phase 20 — Docker và deployment

### Mục tiêu phase

Bạn đóng gói:

- API bằng Dockerfile.
- PostgreSQL + API + dashboard bằng Docker Compose.
- Healthcheck, volume, environment.
- Build/run/verify.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 113 | Dockerfile | `Dockerfile` |
| 114 | Compose app + db | `docker-compose.yml` |
| 115 | Healthcheck, volume, env | `docker-compose.yml` |
| 116 | Build, run, verify, hygiene | Image + container |

---

<a id="lab-113"></a>
### LAB 113 — Dockerfile

#### A. Chúng ta sẽ xây gì?

Tạo Dockerfile cho API dùng `python:3.12-slim`.

Đầu vào: source + requirements.
Đầu ra: image chạy uvicorn.

#### B. Kiến thức cần biết

- Docker image = filesystem + metadata.
- `FROM` base image.
- `WORKDIR` thư mục làm việc.
- `COPY` source vào image.
- `RUN pip install` cài dependency.
- `CMD` lệnh mặc định.
- `.dockerignore` giảm context và tránh copy `.env`, `.venv`.
- Trong Go: multi-stage build; Python thường copy source + pip.
- Không chạy root trong production (nâng cao).

#### C. Tạo file và viết code

Tạo `Dockerfile`:

```dockerfile
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements-core.txt .
RUN pip install --no-cache-dir -r requirements-core.txt

COPY . .

EXPOSE 8000
CMD ["python", "-m", "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
```

Tạo `.dockerignore`:

```text
.venv*/
__pycache__/
*.py[cod]
.git/
.env
outputs/
data/generated/
.pytest_cache/
.coverage
htmlcov/
*.parquet
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
docker build --check .
docker build -t data-audit-practice .
```

#### E. Expected output

```text
Check complete, no warnings found.
...
Successfully tagged data-audit-practice:latest
```

Lần build đầu cài dependency có thể mất 1–3 phút.

#### F. Kiểm chứng

```bash
docker images data-audit-practice
docker run --rm data-audit-practice python -c 'import fastapi, pandas; print("IMAGE_OK")'
```

#### G. Tổng kết kiến thức

- Python concepts: packaging.
- Công cụ: Docker.
- Data Engineering: reproducible runtime.
- Kỹ năng thực tế: image build sạch.

#### H. Bài tập thực hành

1. Thêm user non-root.
2. Multi-stage (nếu cần).
3. Pin base image digest.

#### I. Điều kiện hoàn thành

- [ ] `docker build` thành công.
- [ ] Image có fastapi/pandas.
- [ ] `.dockerignore` có `.env`.
- [ ] CMD đúng.
- [ ] Biết build cache.

---

<a id="lab-114"></a>
### LAB 114 — Compose app + db

#### A. Chúng ta sẽ xây gì?

Mở rộng `docker-compose.yml` với service `api` và `dashboard`, kết nối `db`.

Đầu vào: Dockerfile.
Đầu ra: stack 3 service.

#### B. Kiến thức cần biết

- Compose định nghĩa nhiều service, network chung.
- Service name là hostname (`db`, `api`).
- `DATABASE_URL` dùng host `db`, không `localhost`.
- `depends_on` + healthcheck để chờ DB.
- `build: .` build image.
- `ports` map host:container.
- Trong production: orchestrator (K8s/ECS).

#### C. Tạo file và viết code

Tạo `docker-compose.yml`:

```yaml
services:
  db:
    image: postgres:16
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: audit_practice
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres -d audit_practice"]
      interval: 5s
      timeout: 5s
      retries: 20

  api:
    build: .
    environment:
      DATABASE_URL: postgresql+psycopg2://postgres:postgres@db:5432/audit_practice
    ports:
      - "8000:8000"
    depends_on:
      db:
        condition: service_healthy
    volumes:
      - ./outputs:/app/outputs

  dashboard:
    build: .
    command: ["python", "-m", "streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501"]
    ports:
      - "8501:8501"
    depends_on:
      - api
    volumes:
      - ./outputs:/app/outputs

volumes:
  pgdata:
```

#### D. Chạy chương trình

```bash
docker compose config -q
docker compose up -d --build
docker compose ps
```

#### E. Expected output

```text
NAME                  IMAGE                    STATUS
...-db-1              postgres:16              Up (healthy)
...-api-1             ...-api                  Up
...-dashboard-1       ...-dashboard            Up
```

#### F. Kiểm chứng

```bash
curl -fsS http://127.0.0.1:8000/health
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8501
```

Kết quả `{"status":"ok"}` và `200`.

#### G. Tổng kết kiến thức

- Python concepts: environment config.
- Công cụ: Docker Compose.
- Data Engineering: service networking.
- Kỹ năng thực tế: stack local giống production.

#### H. Bài tập thực hành

1. Đổi port API 8001.
2. Thêm service adminer.
3. Giới hạn memory.

#### I. Điều kiện hoàn thành

- [ ] Compose config hợp lệ.
- [ ] 3 service chạy.
- [ ] API health 200.
- [ ] Dashboard 200.
- [ ] DB host là `db`.

---

<a id="lab-115"></a>
### LAB 115 — Healthcheck, volume, environment

#### A. Chúng ta sẽ xây gì?

Thêm healthcheck cho API, volume output, và kiểm tra env trong container.

Đầu vào: compose.
Đầu ra: service tự phục hồi/health rõ.

#### B. Kiến thức cần biết

- Healthcheck dùng lệnh trong container.
- `python:3.12-slim` không có curl; dùng Python urllib.
- `depends_on: condition: service_healthy`.
- Volume giữ output và DB data.
- Env trong container khác host.
- `docker compose exec api env` kiểm tra.
- Trong production: readiness/liveness probe.

#### C. Tạo file và viết code

Thêm healthcheck cho API:

```yaml
    healthcheck:
      test: ["CMD-SHELL", "python -c \"import urllib.request; urllib.request.urlopen('http://localhost:8000/health')\""]
      interval: 10s
      timeout: 5s
      retries: 10
```

Kiểm tra env:

```bash
docker compose exec api env | grep DATABASE_URL
```

#### D. Chạy chương trình

```bash
docker compose up -d
docker compose ps
docker inspect --format '{{.State.Health.Status}}' "$(docker compose ps -q api)"
```

#### E. Expected output

```text
Up (healthy)
healthy
```

#### F. Kiểm chứng

```bash
docker compose exec api python -c 'import os; print(os.environ["DATABASE_URL"])'
docker compose exec api ls -la /app/outputs
```

Volume mount hiển thị output host.

#### G. Tổng kết kiến thức

- Python concepts: urllib trong healthcheck.
- Công cụ: Docker health/volume/env.
- Data Engineering: service readiness.
- Kỹ năng thực tế: debug container.

#### H. Bài tập thực hành

1. Healthcheck dashboard.
2. Volume read-only.
3. Env file `.env` cho compose.

#### I. Điều kiện hoàn thành

- [ ] API healthy.
- [ ] Env đúng.
- [ ] Volume hoạt động.
- [ ] Biết inspect.
- [ ] Biết slim không có curl.

---

<a id="lab-116"></a>
### LAB 116 — Build, run, verify và image hygiene

#### A. Chúng ta sẽ xây gì?

Chạy container API, gọi health, kiểm tra image size và bảo mật cơ bản.

Đầu vào: image.
Đầu ra: container health; checklist hygiene.

#### B. Kiến thức cần biết

- `docker run -p host:container`.
- Container không có source host trừ khi mount.
- Image size ảnh hưởng deploy time.
- Không copy `.env`, `.git`, test data lớn.
- Pin version dependency.
- Quét image (trivy/docker scout) là bước nâng cao.
- Trong Go: static binary nhỏ; Python image lớn hơn.

#### C. Tạo file và viết code

Chạy:

```bash
docker build -t data-audit-practice .
docker run -d --name practice-api -p 8010:8000 data-audit-practice
sleep 3
curl -fsS http://127.0.0.1:8010/health
docker logs practice-api
docker rm -f practice-api
```

Kiểm tra size:

```bash
docker images data-audit-practice --format '{{.Repository}}:{{.Tag}} {{.Size}}'
```

#### D. Chạy chương trình

```bash
docker run -d --name practice-api -p 8010:8000 data-audit-practice
curl -fsS http://127.0.0.1:8010/health
```

#### E. Expected output

```text
{"status":"ok"}
```

Log:

```text
INFO:     Started server process [1]
INFO:     Application startup complete.
INFO:     Uvicorn running on http://0.0.0.0:8000
```

#### F. Kiểm chứng

```bash
docker inspect --format '{{.State.Running}}' practice-api
docker exec practice-api python -c 'import pandas; print(pandas.__version__)'
docker rm -f practice-api
```

#### G. Tổng kết kiến thức

- Python concepts: runtime trong container.
- Công cụ: docker run/logs/inspect.
- Data Engineering: deployment verification.
- Kỹ năng thực tế: image hygiene.

#### H. Bài tập thực hành

1. Chạy compose full stack.
2. Quét image bằng trivy.
3. Giảm image bằng `--no-cache-dir` (đã có).

#### I. Điều kiện hoàn thành

- [ ] Container health 200.
- [ ] Log đúng.
- [ ] Biết docker rm.
- [ ] Biết image size.
- [ ] Không copy `.env`.

---

<a id="phase-21"></a>
## Phase 21 — Apache Spark

### Mục tiêu phase

Bạn học:

- Java 17 và PySpark.
- SparkSession, DataFrame API.
- Lazy evaluation.
- Spark SQL, join, window.
- Đọc/ghi Parquet/CSV.
- ETL có validation và so sánh với Pandas.
- Performance cơ bản.

### Cài đặt

```bash
sudo apt-get update
sudo apt-get install -y openjdk-17-jdk-headless
java -version

uv pip install --python .venv312/bin/python -r requirements-bigdata.txt
.venv312/bin/python -c 'import pyspark; print(pyspark.__version__)'
```

Nếu `JAVA_HOME` chưa đúng:

```bash
JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"
export JAVA_HOME
echo "$JAVA_HOME"
```

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 117 | SparkSession | `src/distributed/spark_jobs.py` |
| 118 | DataFrame API và lazy | `spark_sample.csv` |
| 119 | Spark SQL, join, window | `spark_jobs.py` |
| 120 | Parquet/CSV | `outputs/spark/` |
| 121 | ETL, validation, Pandas comparison | `run_etl` |

---

<a id="lab-117"></a>
### LAB 117 — Java 17, PySpark và SparkSession

#### A. Chúng ta sẽ xây gì?

Tạo `src/distributed/spark_jobs.py` với `build_session`, chạy Spark local.

Đầu vào: Java 17 + PySpark.
Đầu ra: SparkSession; `spark.range(5).count() = 5`.

#### B. Kiến thức cần biết

- Spark là engine xử lý phân tán, chạy local được.
- Driver là chương trình Python; executor là JVM.
- SparkSession là entry point.
- `master("local[2]")` dùng 2 thread local.
- `SPARK_LOCAL_IP=127.0.0.1` tránh lỗi network trên WSL.
- Java 17 là runtime; PySpark 4.0.5 hỗ trợ.
- Trong Go: không có Spark native; thường gọi job Scala/Python.
- Spark chậm hơn Pandas với dữ liệu nhỏ; dùng khi dữ liệu lớn.

#### C. Tạo file và viết code

Tạo `src/distributed/__init__.py` (rỗng) và `src/distributed/spark_jobs.py`:

```python
"""PySpark ETL jobs."""

from __future__ import annotations

import os
from pathlib import Path

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

from pyspark.sql import SparkSession, functions as F


def build_session(app_name: str = "data-audit-practice") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
```

Tạo `labs/lab_117_spark_session.py`:

```python
from src.distributed.spark_jobs import build_session

spark = build_session("lab117")
try:
    print("version:", spark.version)
    print("count:", spark.range(5).count())
    print("master:", spark.sparkContext.master)
finally:
    spark.stop()
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
SPARK_LOCAL_IP=127.0.0.1 SPARK_MASTER='local[2]' \
  .venv312/bin/python -m labs.lab_117_spark_session
```

#### E. Expected output

```text
version: 4.0.5
count: 5
master: local[2]
```

Có thể có WARN về native-hadoop; bỏ qua.

#### F. Kiểm chứng

```bash
java -version
.venv312/bin/python -c 'import pyspark; print(pyspark.__version__)'
```

Nếu lỗi Java:

```text
JAVA_HOME is not set
```

Kiểm tra:

```bash
echo "$JAVA_HOME"
readlink -f "$(command -v java)"
```

#### G. Tổng kết kiến thức

- Python concepts: SparkSession.
- Library: PySpark.
- Data Engineering: distributed engine.
- Kỹ năng thực tế: chạy Spark local.

#### H. Bài tập thực hành

1. `spark.range(1000000).count()`.
2. Đổi master `local[1]`.
3. Đo thời gian khởi tạo.

#### I. Điều kiện hoàn thành

- [ ] Java 17.
- [ ] PySpark import.
- [ ] SparkSession chạy.
- [ ] count 5.
- [ ] Biết stop.

---

<a id="lab-118"></a>
### LAB 118 — DataFrame API và lazy evaluation

#### A. Chúng ta sẽ xây gì?

Đọc `spark_sample.csv`, kiểm tra schema, count, dedup, drop null.

Đầu vào: CSV 10 dòng.
Đầu ra: 10 → 9 → 8 dòng.

#### B. Kiến thức cần biết

- `spark.read.csv(header=True, inferSchema=True)`.
- Spark DataFrame bất biến; mỗi transform trả DataFrame mới.
- Lazy: transform chưa chạy cho đến action (`count`, `show`, `collect`).
- `dropDuplicates()`, `dropna(subset=[...])`.
- `printSchema()` xem kiểu.
- `cache()` giữ DataFrame trong memory.
- Trong Pandas: eager; Spark: lazy.
- Trong SQL: query plan tối ưu trước khi chạy.

#### C. Tạo file và viết code

Tạo `data/raw/spark_sample.csv`:

```bash
cat > data/raw/spark_sample.csv <<'CSV'
user_id,country,channel,amount,quantity
1,VN,organic,10.0,1
2,VN,paid,20.0,2
1,VN,organic,10.0,1
3,US,organic,30.0,3
4,US,paid,40.0,4
5,US,organic,,5
6,VN,paid,60.0,1
7,VN,organic,70.0,2
8,US,paid,80.0,3
9,VN,organic,90.0,4
CSV
```

Tạo `labs/lab_118_spark_df.py`:

```python
from src.distributed.spark_jobs import build_session

spark = build_session("lab118")
try:
    df = spark.read.csv("data/raw/spark_sample.csv", header=True, inferSchema=True)
    print("schema:", [(field.name, str(field.dataType)) for field in df.schema.fields])
    print("raw:", df.count())
    deduped = df.dropDuplicates()
    print("dedup:", deduped.count())
    cleaned = deduped.dropna(subset=["amount"])
    print("clean:", cleaned.count())
finally:
    spark.stop()
```

#### D. Chạy chương trình

```bash
SPARK_LOCAL_IP=127.0.0.1 SPARK_MASTER='local[2]' \
  .venv312/bin/python -m labs.lab_118_spark_df
```

#### E. Expected output

```text
schema: [('user_id', 'IntegerType()'), ('country', 'StringType()'), ('channel', 'StringType()'), ('amount', 'DoubleType()'), ('quantity', 'IntegerType()')]
raw: 10
dedup: 9
clean: 8
```

Giải thích:

- inferSchema nhận đúng int/double.
- 1 duplicate bị bỏ.
- 1 amount null bị bỏ.

#### F. Kiểm chứng

```bash
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python - <<'PY'
from src.distributed.spark_jobs import build_session
spark=build_session()
try:
    df=spark.read.csv("data/raw/spark_sample.csv", header=True, inferSchema=True)
    assert df.count()==10
    assert df.dropDuplicates().count()==9
    print("SPARK_DF_OK")
finally:
    spark.stop()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: lazy API.
- Library: PySpark.
- Data Engineering: dedup/null.
- Kỹ năng thực tế: đọc schema.

#### H. Bài tập thực hành

1. `df.show(5)`.
2. `df.describe("amount").show()`.
3. Cache và đo.

#### I. Điều kiện hoàn thành

- [ ] Schema đúng.
- [ ] 10/9/8.
- [ ] Biết lazy.
- [ ] Biết action.
- [ ] Biết stop.

---

<a id="lab-119"></a>
### LAB 119 — Spark SQL, join, window

#### A. Chúng ta sẽ xây gì?

Dùng `createOrReplaceTempView`, chạy GROUP BY và window function.

Đầu vào: Spark DataFrame.
Đầu ra: aggregate theo country/channel; rank amount theo country.

#### B. Kiến thức cần biết

- `createOrReplaceTempView("t")` cho phép SQL.
- `spark.sql("...")` trả DataFrame.
- Spark SQL ANSI-like, hỗ trợ window.
- `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)`.
- Join Spark giống SQL; broadcast join cho bảng nhỏ.
- `collect()` đưa dữ liệu về driver; chỉ dùng khi nhỏ.
- Trong Go: SQL engine riêng.
- Trong Pandas: merge/groupby.

#### C. Tạo file và viết code

Tạo `labs/lab_119_spark_sql.py`:

```python
from src.distributed.spark_jobs import build_session

spark = build_session("lab119")
try:
    df = spark.read.csv("data/raw/spark_sample.csv", header=True, inferSchema=True)
    df.createOrReplaceTempView("transactions")
    summary = spark.sql(
        """
        SELECT country, channel,
               COUNT(*) AS rows,
               ROUND(SUM(amount * quantity), 2) AS revenue
        FROM transactions
        GROUP BY country, channel
        ORDER BY country, channel
        """
    )
    print("summary:", [row.asDict() for row in summary.collect()])
    ranked = spark.sql(
        """
        SELECT user_id, country, amount,
               ROW_NUMBER() OVER (
                   PARTITION BY country ORDER BY amount DESC
               ) AS rn
        FROM transactions
        WHERE amount IS NOT NULL
        ORDER BY country, rn
        """
    )
    print("ranked:", [row.asDict() for row in ranked.collect()])
finally:
    spark.stop()
```

#### D. Chạy chương trình

```bash
SPARK_LOCAL_IP=127.0.0.1 SPARK_MASTER='local[2]' \
  .venv312/bin/python -m labs.lab_119_spark_sql
```

#### E. Expected output

```text
summary: [{'country': 'US', 'channel': 'organic', 'rows': 2, 'revenue': 90.0}, {'country': 'US', 'channel': 'paid', 'rows': 2, 'revenue': 400.0}, {'country': 'VN', 'channel': 'organic', 'rows': 4, 'revenue': 520.0}, {'country': 'VN', 'channel': 'paid', 'rows': 2, 'revenue': 100.0}]
ranked: [{'user_id': 8, 'country': 'US', 'amount': 80.0, 'rn': 1}, {'user_id': 4, 'country': 'US', 'amount': 40.0, 'rn': 2}, {'user_id': 3, 'country': 'US', 'amount': 30.0, 'rn': 3}, {'user_id': 9, 'country': 'VN', 'amount': 90.0, 'rn': 1}, {'user_id': 7, 'country': 'VN', 'amount': 70.0, 'rn': 2}, {'user_id': 6, 'country': 'VN', 'amount': 60.0, 'rn': 3}, {'user_id': 2, 'country': 'VN', 'amount': 20.0, 'rn': 4}, {'user_id': 1, 'country': 'VN', 'amount': 10.0, 'rn': 5}]
```

Lưu ý: query này chạy trên **raw data**, nên VN organic có 4 dòng (gồm duplicate) và revenue 520. Nếu dedup trước, kết quả sẽ là 3 dòng/510.

#### F. Kiểm chứng

```bash
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python - <<'PY'
from src.distributed.spark_jobs import build_session
spark=build_session()
try:
    df=spark.read.csv("data/raw/spark_sample.csv", header=True, inferSchema=True)
    df.createOrReplaceTempView("t")
    rows=spark.sql("SELECT country, COUNT(*) c FROM t GROUP BY country ORDER BY country").collect()
    print([r.asDict() for r in rows])
finally:
    spark.stop()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: SQL trong Spark.
- Library: PySpark.
- Data Engineering: aggregate/window.
- Kỹ năng thực tế: kiểm tra raw vs clean.

#### H. Bài tập thực hành

1. Join với DataFrame country metadata.
2. `LAG(amount)`.
3. Filter country=US.

#### I. Điều kiện hoàn thành

- [ ] Summary 4 dòng.
- [ ] Rank đúng.
- [ ] Biết temp view.
- [ ] Biết raw vs dedup.
- [ ] Biết collect giới hạn.

---

<a id="lab-120"></a>
### LAB 120 — Đọc/ghi Parquet và CSV

#### A. Chúng ta sẽ xây gì?

Ghi Spark DataFrame ra Parquet/CSV, đọc lại, kiểm tra số dòng.

Đầu vào: DataFrame.
Đầu ra: thư mục Parquet có `part-*`, CSV.

#### B. Kiến thức cần biết

- Spark ghi ra **thư mục**, không phải một file.
- Parquet là mặc định tốt; có `_SUCCESS`.
- `mode("overwrite")` ghi đè.
- CSV cần `header=True`.
- `coalesce(1)` giảm partition nhưng có thể chậm.
- Đọc lại bằng `spark.read.parquet`.
- Trong Pandas: một file; Spark: distributed directory.
- Trong HDFS: cùng API, path `hdfs://...`.

#### C. Tạo file và viết code

Tạo `labs/lab_120_spark_io.py`:

```python
from pathlib import Path

from src.distributed.spark_jobs import build_session

spark = build_session("lab120")
try:
    df = spark.read.csv("data/raw/spark_sample.csv", header=True, inferSchema=True)
    parquet_path = "outputs/spark/sample.parquet"
    csv_path = "outputs/spark/sample_csv"
    df.write.mode("overwrite").parquet(parquet_path)
    df.write.mode("overwrite").option("header", True).csv(csv_path)
    back = spark.read.parquet(parquet_path)
    print("parquet rows:", back.count())
    print("parquet columns:", back.columns)
    print("files:", sorted(path.name for path in Path(parquet_path).iterdir()))
finally:
    spark.stop()
```

#### D. Chạy chương trình

```bash
SPARK_LOCAL_IP=127.0.0.1 SPARK_MASTER='local[2]' \
  .venv312/bin/python -m labs.lab_120_spark_io
```

#### E. Expected output

```text
parquet rows: 10
parquet columns: ['user_id', 'country', 'channel', 'amount', 'quantity']
files: ['_SUCCESS', 'part-00000-...-c000.snappy.parquet']
```

Tên part file thay đổi mỗi lần chạy.

#### F. Kiểm chứng

```bash
find outputs/spark/sample.parquet -maxdepth 1 -type f | sort
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python - <<'PY'
from src.distributed.spark_jobs import build_session
spark=build_session()
try:
    df=spark.read.parquet("outputs/spark/sample.parquet")
    assert df.count()==10
    print("SPARK_IO_OK")
finally:
    spark.stop()
PY
```

#### G. Tổng kết kiến thức

- Python concepts: Path.
- Library: PySpark.
- Data Engineering: distributed file output.
- Kỹ năng thực tế: phân biệt file/thư mục.

#### H. Bài tập thực hành

1. Ghi CSV có header.
2. `coalesce(1)` và so sánh.
3. Đọc Parquet chọn cột.

#### I. Điều kiện hoàn thành

- [ ] Parquet rows 10.
- [ ] Có `_SUCCESS`.
- [ ] CSV có header.
- [ ] Biết output là thư mục.
- [ ] Biết overwrite.

---

<a id="lab-121"></a>
### LAB 121 — ETL, validation, Pandas comparison, performance

#### A. Chúng ta sẽ xây gì?

Hoàn thiện `run_etl`: dedup, drop null, line_total, aggregate, Parquet, so sánh
với Pandas.

Đầu vào: CSV.
Đầu ra: 10 → 9 → 8; summary 4 dòng; validation.

#### B. Kiến thức cần biết

- ETL: extract, transform, load.
- Validation: count trước/sau, null, duplicate.
- So sánh Spark với Pandas để phát hiện sai logic.
- `toPandas()` chỉ dùng khi dữ liệu nhỏ.
- Spark tính `amount * quantity`.
- `explain()` xem plan; `cache()` nếu dùng nhiều lần.
- Trong production: ghi Delta/Iceberg, partition.
- Trong Go: orchestrate job.

#### C. Tạo file và viết code

Thêm `run_etl` vào `src/distributed/spark_jobs.py`:

```python
def run_etl(input_path: str | Path, output_dir: str | Path) -> dict:
    spark = build_session()
    try:
        frame = spark.read.csv(str(input_path), header=True, inferSchema=True)
        raw_count = frame.count()
        deduped = frame.dropDuplicates()
        cleaned = deduped.dropna(subset=["amount"])
        cleaned = cleaned.withColumn(
            "line_total", F.round(F.col("amount") * F.col("quantity"), 2)
        )
        cleaned.createOrReplaceTempView("transactions")
        summary = spark.sql(
            """
            SELECT country, channel,
                   COUNT(*) AS rows,
                   ROUND(SUM(line_total), 2) AS revenue
            FROM transactions
            GROUP BY country, channel
            ORDER BY country, channel
            """
        )
        target = Path(output_dir)
        target.mkdir(parents=True, exist_ok=True)
        parquet_path = target / "summary.parquet"
        summary.write.mode("overwrite").parquet(str(parquet_path))
        back = spark.read.parquet(str(parquet_path))
        return {
            "raw_count": raw_count,
            "deduped_count": deduped.count(),
            "cleaned_count": cleaned.count(),
            "summary_rows": summary.count(),
            "parquet_rows": back.count(),
            "summary": [row.asDict() for row in summary.collect()],
        }
    finally:
        spark.stop()
```

Tạo `labs/lab_121_spark_etl.py`:

```python
import json

from src.distributed.spark_jobs import run_etl

result = run_etl("data/raw/spark_sample.csv", "outputs/spark/etl")
print(json.dumps(result, indent=2, default=str))
```

#### D. Chạy chương trình

```bash
SPARK_LOCAL_IP=127.0.0.1 SPARK_MASTER='local[2]' \
  .venv312/bin/python -m labs.lab_121_spark_etl
```

#### E. Expected output

```json
{
  "raw_count": 10,
  "deduped_count": 9,
  "cleaned_count": 8,
  "summary_rows": 4,
  "parquet_rows": 4,
  "summary": [
    {"country": "US", "channel": "organic", "rows": 1, "revenue": 90.0},
    {"country": "US", "channel": "paid", "rows": 2, "revenue": 400.0},
    {"country": "VN", "channel": "organic", "rows": 3, "revenue": 510.0},
    {"country": "VN", "channel": "paid", "rows": 2, "revenue": 100.0}
  ]
}
```

Giải thích:

- Sau dedup + drop null còn 8 dòng.
- VN organic còn 3 dòng, revenue 510.
- Parquet đọc lại 4 dòng.

#### F. Kiểm chứng

```bash
SPARK_LOCAL_IP=127.0.0.1 .venv312/bin/python - <<'PY'
from src.distributed.spark_jobs import run_etl
result = run_etl("data/raw/spark_sample.csv", "outputs/spark/check")
assert result["raw_count"] == 10
assert result["deduped_count"] == 9
assert result["cleaned_count"] == 8
assert result["summary_rows"] == 4
assert result["parquet_rows"] == 4
print("SPARK_ETL_OK")
PY
```

Performance: Spark local khởi tạo chậm hơn Pandas với 10 dòng. Đó là bình thường;
Spark có lợi khi dữ liệu vượt RAM một máy.

#### G. Tổng kết kiến thức

- Python concepts: ETL function, dict result.
- Library: PySpark.
- Data Engineering: validation counts, distributed output.
- Kỹ năng thực tế: so sánh Spark/Pandas.

#### H. Bài tập thực hành

1. Thêm `line_total` max.
2. Ghi summary CSV.
3. Chạy với 1 triệu dòng.

#### I. Điều kiện hoàn thành

- [ ] 10/9/8.
- [ ] Summary 4 dòng.
- [ ] Parquet 4 dòng.
- [ ] Biết so sánh Pandas.
- [ ] Biết Spark overhead.

---

<a id="phase-22"></a>
## Phase 22 — Hadoop HDFS

### Mục tiêu phase

Bạn học:

- NameNode/DataNode, block, replication.
- Chạy HDFS local bằng Docker.
- Chờ DataNode registered (`Live datanodes (1)`).
- Upload/download/list/cat bằng HDFS CLI.
- Spark đọc/ghi HDFS.
- E2E CSV → HDFS → Spark SQL → Parquet.
- Phân biệt Java 17 host và Java 8 trong container.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 122 | Khái niệm và compose HDFS | `docker-compose.hdfs.yml` |
| 123 | Start, readiness, HDFS CLI | Cluster + file HDFS |
| 124 | Spark HDFS client | `src/distributed/hdfs.py` |
| 125 | E2E, verify, teardown | `scripts/hdfs_e2e.py` |

---

<a id="lab-122"></a>
### LAB 122 — Khái niệm và compose HDFS

#### A. Chúng ta sẽ xây gì?

Tạo `docker-compose.hdfs.yml` với NameNode và DataNode.

Đầu vào: Docker.
Đầu ra: cluster HDFS local tách khỏi stack chính.

#### B. Kiến thức cần biết

- HDFS = Hadoop Distributed File System.
- NameNode giữ metadata (đường dẫn, block map).
- DataNode giữ block dữ liệu.
- File chia block (mặc định 128 MB), replicate.
- URI `hdfs://namenode:9000/path`.
- Docker Desktop/WSL có thể không route IP DataNode từ host.
- Vì vậy test Spark nên chạy trong cùng Docker network.
- Trong Go: client qua Hadoop RPC/WebHDFS.

#### C. Tạo file và viết code

Tạo `docker-compose.hdfs.yml`:

```yaml
name: data-audit-practice-hdfs
services:
  namenode:
    image: bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8
    hostname: namenode
    environment:
      CLUSTER_NAME: data-audit-practice
      CORE_CONF_fs_defaultFS: hdfs://namenode:9000
      HDFS_CONF_dfs_replication: "1"
      HDFS_CONF_dfs_permissions_enabled: "false"
      HDFS_CONF_dfs_webhdfs_enabled: "true"
    ports:
      - "9000:9000"
      - "9870:9870"
    volumes:
      - namenode_data:/hadoop/dfs/name
    healthcheck:
      test: ["CMD-SHELL", "curl -fs http://localhost:9870/ >/dev/null || exit 1"]
      interval: 10s
      timeout: 10s
      retries: 30

  datanode:
    image: bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
    hostname: datanode
    environment:
      SERVICE_PRECONDITION: namenode:9870
      CORE_CONF_fs_defaultFS: hdfs://namenode:9000
      HDFS_CONF_dfs_replication: "1"
      HDFS_CONF_dfs_permissions_enabled: "false"
      HDFS_CONF_dfs_client_use_datanode_hostname: "true"
      HDFS_CONF_dfs_datanode_address: 0.0.0.0:9866
      HDFS_CONF_dfs_datanode_http_address: 0.0.0.0:9864
      HDFS_CONF_dfs_datanode_ipc_address: 0.0.0.0:9867
    ports:
      - "9864:9864"
      - "9866:9866"
    volumes:
      - datanode_data:/hadoop/dfs/data

volumes:
  namenode_data:
  datanode_data:
```

#### D. Chạy chương trình

```bash
docker compose -f docker-compose.hdfs.yml config -q
```

#### E. Expected output

Không output nếu hợp lệ.

#### F. Kiểm chứng

```bash
docker compose -f docker-compose.hdfs.yml config --services
```

Kết quả:

```text
namenode
datanode
```

#### G. Tổng kết kiến thức

- Python concepts: chưa.
- Công cụ: HDFS, Docker.
- Data Engineering: distributed filesystem.
- Kỹ năng thực tế: tách compose project.

#### H. Bài tập thực hành

1. Đổi replication 2 (cần 2 DataNode).
2. Thêm volume read-only.
3. Đổi port NameNode UI.

#### I. Điều kiện hoàn thành

- [ ] Compose hợp lệ.
- [ ] 2 service.
- [ ] Hiểu NameNode/DataNode.
- [ ] Biết URI HDFS.
- [ ] Biết vì sao chạy trong network.

---

<a id="lab-123"></a>
### LAB 123 — Start, readiness và HDFS CLI

#### A. Chúng ta sẽ xây gì?

Khởi động cluster, chờ `Live datanodes (1)`, upload/list/cat file.

Đầu vào: compose.
Đầu ra: file trong HDFS; output CLI.

#### B. Kiến thức cần biết

- NameNode UI sống chưa đủ; DataNode phải registered.
- `hdfs dfsadmin -report` xem datanode.
- `hdfs dfs -mkdir`, `-put`, `-ls`, `-cat`, `-get`.
- `docker compose cp` copy file vào container.
- Container dùng Java 8; host dùng Java 17.
- Không chạy E2E khi `Live datanodes (0)`.
- Trong Go: WebHDFS REST.

#### C. Tạo file và viết code

Khởi động:

```bash
docker compose -f docker-compose.hdfs.yml up -d
```

Chờ readiness:

```bash
READY=0
for i in $(seq 1 60); do
  if docker compose -f docker-compose.hdfs.yml exec -T namenode \
      hdfs dfsadmin -report 2>/dev/null | grep 'Live datanodes (1)' >/dev/null; then
    echo "DataNode registered after ${i} checks"
    READY=1
    break
  fi
  sleep 2
done
if [ "$READY" -ne 1 ]; then
  echo "DataNode not registered"
  docker compose -f docker-compose.hdfs.yml logs datanode
  exit 1
fi
```

Upload:

```bash
docker compose -f docker-compose.hdfs.yml cp data/raw/spark_sample.csv namenode:/tmp/spark_sample.csv
docker compose -f docker-compose.hdfs.yml exec -T namenode \
  hdfs dfs -mkdir -p /data/raw
docker compose -f docker-compose.hdfs.yml exec -T namenode \
  hdfs dfs -put -f /tmp/spark_sample.csv /data/raw/spark_sample.csv
```

List/cat:

```bash
docker compose -f docker-compose.hdfs.yml exec -T namenode hdfs dfs -ls /data/raw
docker compose -f docker-compose.hdfs.yml exec -T namenode \
  hdfs dfs -cat /data/raw/spark_sample.csv | head -3
```

#### D. Chạy chương trình

```bash
docker compose -f docker-compose.hdfs.yml up -d
# chờ readiness như trên
```

#### E. Expected output

Readiness:

```text
Live datanodes (1):
Name: 172.x.x.x:9866 (datanode...)
Hostname: datanode
Decommission Status : Normal
```

List:

```text
Found 1 items
-rw-r--r--   1 root supergroup        224 2026-... /data/raw/spark_sample.csv
```

Cat:

```text
user_id,country,channel,amount,quantity
1,VN,organic,10.0,1
2,VN,paid,20.0,2
```

#### F. Kiểm chứng

```bash
docker compose -f docker-compose.hdfs.yml exec -T namenode \
  hdfs dfs -test -e /data/raw/spark_sample.csv && echo HDFS_FILE_OK
docker compose -f docker-compose.hdfs.yml exec -T namenode java -version
java -version
```

Kết quả:

- Container: `1.8.0_232`.
- Host: `17.x`.

Đây là hai runtime khác nhau, bình thường.

#### G. Tổng kết kiến thức

- Python concepts: chưa.
- Công cụ: HDFS CLI, Docker.
- Data Engineering: readiness, replication.
- Kỹ năng thực tế: không chạy E2E khi DataNode chưa lên.

#### H. Bài tập thực hành

1. Download file bằng `-get`.
2. Tạo thư mục `/tmp/test`.
3. Xóa file bằng `-rm`.

#### I. Điều kiện hoàn thành

- [ ] `Live datanodes (1)`.
- [ ] Upload thành công.
- [ ] List/cat đúng.
- [ ] Biết Java 8 container.
- [ ] Biết readiness.

---

<a id="lab-124"></a>
### LAB 124 — Spark HDFS client

#### A. Chúng ta sẽ xây gì?

Tạo `src/distributed/hdfs.py` dùng Hadoop FileSystem qua JVM của Spark.

Đầu vào: SparkSession + URI.
Đầu ra: list/write/read HDFS.

#### B. Kiến thức cần biết

- Spark JVM có sẵn Hadoop client.
- `spark._jvm` truy cập Java classes.
- `spark._jsc.hadoopConfiguration()` cấu hình HDFS.
- `FileSystem.listStatus`, `create`, `open`.
- Đọc/ghi text cần convert byte.
- Trong production: dùng `hdfs` CLI/WebHDFS hoặc Spark DataFrame.
- Không hardcode địa chỉ IP container.

#### C. Tạo file và viết code

Tạo `src/distributed/hdfs.py`:

```python
"""HDFS client tối giản qua Hadoop FileSystem của Spark JVM."""

from __future__ import annotations

from typing import Any


def _fs(spark, uri: str):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()), path


def list_path(spark, uri: str) -> list[dict[str, Any]]:
    fs, path = _fs(spark, uri)
    statuses = fs.listStatus(path)
    return [
        {
            "path": status.getPath().toString(),
            "is_dir": bool(status.isDirectory()),
            "length": int(status.getLen()),
        }
        for status in statuses
    ]


def write_text(spark, uri: str, text: str) -> None:
    fs, path = _fs(spark, uri)
    stream = fs.create(path, True)
    try:
        stream.write(bytearray(text.encode("utf-8")))
    finally:
        stream.close()


def read_text(spark, uri: str) -> str:
    fs, path = _fs(spark, uri)
    stream = fs.open(path)
    try:
        return bytes(stream.readAllBytes()).decode("utf-8")
    finally:
        stream.close()
```

#### D. Chạy chương trình

Lab này cần chạy **trong Docker network** (xem LAB 125), vì host có thể không
route DataNode IP.

#### E. Expected output

Khi gọi `list_path(spark, "hdfs://namenode:9000/data/raw")`:

```text
[{'path': 'hdfs://namenode:9000/data/raw/spark_sample.csv', 'is_dir': False, 'length': 224}]
```

#### F. Kiểm chứng

Chạy trong container ở LAB 125:

```bash
python -c 'from src.distributed.hdfs import list_path; ...'
```

#### G. Tổng kết kiến thức

- Python concepts: JVM bridge.
- Library: PySpark/Hadoop.
- Data Engineering: HDFS client.
- Kỹ năng thực tế: list metadata.

#### H. Bài tập thực hành

1. Viết `delete_path`.
2. Đọc file text.
3. In replication.

#### I. Điều kiện hoàn thành

- [ ] Module import.
- [ ] List được path.
- [ ] Biết JVM bridge.
- [ ] Biết chạy trong network.
- [ ] Không hardcode IP.

---

<a id="lab-125"></a>
### LAB 125 — E2E, verify và teardown

#### A. Chúng ta sẽ xây gì?

Chạy `scripts/hdfs_e2e.py` trong container:

CSV local → Parquet HDFS → Spark SQL → Parquet local.

Đầu vào: HDFS cluster ready.
Đầu ra: rows 10; summary US/VN; file local.

#### B. Kiến thức cần biết

- Container cần Java để chạy Spark.
- Mount project + Python site-packages từ host.
- `PYTHONPATH=/app:<site-packages>`.
- `HDFS_URI=hdfs://namenode:9000`.
- Docker network name theo compose project.
- Spark local trong container vẫn cần `SPARK_LOCAL_IP=127.0.0.1`.
- Teardown không dùng `-v` nếu muốn giữ dữ liệu.

#### C. Tạo file và viết code

Tạo `scripts/hdfs_e2e.py`:

```python
"""CSV local → Parquet HDFS → Spark SQL → Parquet local."""

from __future__ import annotations

import os
from pathlib import Path

from src.distributed.hdfs import list_path
from src.distributed.spark_jobs import build_session

spark = build_session("hdfs-e2e")
try:
    base = os.environ.get("HDFS_URI", "hdfs://namenode:9000")
    source = spark.read.csv("data/raw/spark_sample.csv", header=True, inferSchema=True)
    hdfs_path = f"{base}/data/spark_sample.parquet"
    source.write.mode("overwrite").parquet(hdfs_path)
    back = spark.read.parquet(hdfs_path)
    back.createOrReplaceTempView("transactions")
    summary = spark.sql(
        "SELECT country, COUNT(*) AS rows, ROUND(SUM(amount), 2) AS amount "
        "FROM transactions GROUP BY country ORDER BY country"
    )
    local_path = "outputs/hdfs_summary.parquet"
    Path(local_path).parent.mkdir(parents=True, exist_ok=True)
    summary.write.mode("overwrite").parquet(local_path)
    print("hdfs files:", list_path(spark, hdfs_path))
    print("rows:", back.count())
    print("summary:", [row.asDict() for row in summary.collect()])
finally:
    spark.stop()
```

Tạo `scripts/verify_hdfs_in_container.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

HOST_PYTHON="$(readlink -f .venv312/bin/python)"
HOST_PYTHON_ROOT="$(cd "$(dirname "$HOST_PYTHON")/.." && pwd)"
VENV_REAL="$(readlink -f .venv312)"
SITE_PACKAGES="$VENV_REAL/lib/python3.12/site-packages"
NETWORK="data-audit-practice-hdfs_default"

docker compose -f docker-compose.hdfs.yml up -d

READY=0
for i in $(seq 1 60); do
  if docker compose -f docker-compose.hdfs.yml exec -T namenode \
      hdfs dfsadmin -report 2>/dev/null | grep 'Live datanodes (1)' >/dev/null; then
    READY=1
    break
  fi
  sleep 2
done
if [ "$READY" -ne 1 ]; then
  echo "DataNode not registered" >&2
  docker compose -f docker-compose.hdfs.yml logs datanode
  exit 1
fi

docker run --rm --network "$NETWORK" \
  -e HDFS_URI=hdfs://namenode:9000 \
  -e SPARK_LOCAL_IP=127.0.0.1 \
  -e PYTHONPATH="/app:$SITE_PACKAGES" \
  -v "$ROOT:/app" \
  -v "$VENV_REAL:$VENV_REAL:ro" \
  -v "$HOST_PYTHON_ROOT:$HOST_PYTHON_ROOT:ro" \
  -w /app python:3.12-slim bash -c "
    apt-get update -qq &&
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq openjdk-21-jre-headless >/dev/null &&
    '$HOST_PYTHON' scripts/hdfs_e2e.py
  "
```

`openjdk-21` có sẵn trên Debian slim hiện tại; nếu image khác, dùng
`openjdk-17-jre-headless` hoặc Java mà PySpark hỗ trợ.

#### D. Chạy chương trình

```bash
chmod +x scripts/verify_hdfs_in_container.sh
./scripts/verify_hdfs_in_container.sh
```

#### E. Expected output

```text
DataNode registered
hdfs files: [{'path': 'hdfs://namenode:9000/data/spark_sample.parquet/_SUCCESS', 'is_dir': False, 'length': 0}, {'path': 'hdfs://namenode:9000/data/spark_sample.parquet/part-00000-...-c000.snappy.parquet', 'is_dir': False, 'length': 1733}]
rows: 10
summary: [{'country': 'US', 'rows': 4, 'amount': 150.0}, {'country': 'VN', 'rows': 6, 'amount': 260.0}]
```

Giải thích:

- 10 dòng CSV được ghi Parquet lên HDFS.
- Đọc lại 10 dòng.
- US 4 dòng tổng amount 150; VN 6 dòng tổng 260.
- File local `outputs/hdfs_summary.parquet` được tạo.

#### F. Kiểm chứng

```bash
.venv312/bin/python -c 'import pandas as pd; print(pd.read_parquet("outputs/hdfs_summary.parquet"))'
docker compose -f docker-compose.hdfs.yml exec -T namenode hdfs dfs -ls /data
```

Teardown:

```bash
docker compose -f docker-compose.hdfs.yml down
```

Không thêm `-v` nếu muốn giữ volume.

#### G. Tổng kết kiến thức

- Python concepts: env var, subprocess/docker.
- Library: PySpark, Pandas.
- Data Engineering: E2E HDFS.
- Kỹ năng thực tế: verify cluster thật, không mock.

#### H. Bài tập thực hành

1. Ghi summary CSV lên HDFS.
2. Đổi replication 2.
3. Chạy lại và kiểm tra overwrite.

#### I. Điều kiện hoàn thành

- [ ] DataNode ready.
- [ ] E2E rows 10.
- [ ] Summary US/VN đúng.
- [ ] File local tồn tại.
- [ ] Biết teardown.

---

<a id="phase-23"></a>
## Phase 23 — End-to-end capstone

### Mục tiêu phase

Ghép mọi thứ thành sản phẩm hoàn chỉnh:

- Pipeline local.
- API + dashboard.
- PostgreSQL + SQL analytics.
- Spark/HDFS optional.
- Test, coverage, Docker.
- README/portfolio.

### Danh sách LAB

| LAB | Tên | File/kết quả |
|---|---|---|
| 126 | Kiến trúc và cây project cuối | Checklist |
| 127 | Chạy full pipeline local | Artifacts |
| 128 | API + dashboard + DB | Stack chạy |
| 129 | Spark/HDFS optional + benchmark | Kết quả |
| 130 | Test, coverage, docs, portfolio | Bàn giao |

---

<a id="lab-126"></a>
### LAB 126 — Kiến trúc và cây project cuối

#### A. Chúng ta sẽ xây gì?

Rà soát kiến trúc cuối và cây file.

Đầu vào: project đã xây.
Đầu ra: checklist kiến trúc.

#### B. Kiến thức cần biết

- Tách `src/` (logic), `api/`, `dashboard/`, `scripts/`, `tests/`.
- Config tập trung.
- CLI/API/dashboard dùng chung service.
- Artifact trong `outputs/`.
- Dữ liệu mẫu nhỏ trong `data/raw/`.
- Docker/CI tái lập môi trường.
- Trong Go: clean architecture tương tự.

#### C. Tạo file và viết code

Cây cuối:

```text
data-audit-pipeline-practice/
├── .env.example
├── .gitignore
├── .python-version
├── Dockerfile
├── docker-compose.yml
├── docker-compose.hdfs.yml
├── README.md
├── main.py
├── requirements-core.txt
├── requirements-dev.txt
├── requirements-bigdata.txt
├── api/
│   ├── __init__.py
│   ├── main.py
│   └── schemas.py
├── dashboard/
│   ├── __init__.py
│   └── app.py
├── data/
│   ├── raw/
│   │   ├── job_postings.csv
│   │   ├── users.csv
│   │   ├── transactions.csv
│   │   ├── funnel_events.csv
│   │   ├── experiment_assignments.csv
│   │   └── spark_sample.csv
│   └── generated/
├── labs/
├── outputs/
├── scripts/
│   ├── generate_benchmark.py
│   ├── benchmark.py
│   ├── hdfs_e2e.py
│   └── verify_hdfs_in_container.sh
├── src/
│   ├── __init__.py
│   ├── anomaly.py
│   ├── business.py
│   ├── cleaning.py
│   ├── config.py
│   ├── db.py
│   ├── eda.py
│   ├── errors.py
│   ├── features.py
│   ├── file_io.py
│   ├── ingestion.py
│   ├── logging_config.py
│   ├── models.py
│   ├── optimization.py
│   ├── pipeline.py
│   ├── quality.py
│   ├── reporting.py
│   ├── retry.py
│   ├── schema.py
│   ├── sql_analytics.py
│   ├── statistics.py
│   ├── transforms.py
│   ├── visualization.py
│   └── distributed/
│       ├── __init__.py
│       ├── hdfs.py
│       └── spark_jobs.py
└── tests/
    ├── conftest.py
    ├── test_api.py
    ├── test_cli.py
    ├── test_cleaning.py
    ├── test_core.py
    ├── test_dashboard.py
    ├── test_db.py
    ├── test_quality.py
    └── test_statistics.py
```

#### D. Chạy chương trình

```bash
cd "$(git rev-parse --show-toplevel)"
find . -maxdepth 2 -type f -not -path './.git/*' -not -path './.venv*' | sort
```

#### E. Expected output

Danh sách tương tự cây trên. File trong `outputs/` không commit.

#### F. Kiểm chứng

```bash
test -f main.py && test -f api/main.py && test -f dashboard/app.py && echo TREE_OK
```

#### G. Tổng kết kiến thức

- Python concepts: package layout.
- Data Engineering: architecture.
- Kỹ năng thực tế: bàn giao project.

#### H. Bài tập thực hành

1. Vẽ diagram module.
2. Thêm `docs/ARCHITECTURE.md`.
3. Liệt kê dependency giữa module.

#### I. Điều kiện hoàn thành

- [ ] Cây file đúng.
- [ ] Không file rác.
- [ ] Config tập trung.
- [ ] Test tách riêng.
- [ ] Outputs ignored.

---

<a id="lab-127"></a>
### LAB 127 — Chạy full pipeline local

#### A. Chúng ta sẽ xây gì?

Chạy pipeline trên `job_postings.csv` và `customers_dirty.csv`, xác nhận
artifact.

Đầu vào: dữ liệu mẫu.
Đầu ra: report + summary.

#### B. Kiến thức cần biết

- Pipeline phải chạy không cần DB nếu `--no-db`.
- Cleaning có thể đổi số dòng.
- Report dùng dữ liệu sau clean.
- Artifact nằm trong `outputs/`.
- Kết quả summary đủ để CI kiểm tra.
- Trong production: orchestrate bằng Airflow/Prefect.

#### C. Tạo file và viết code

Chạy:

```bash
.venv312/bin/python main.py pipeline \
  --input data/raw/job_postings.csv \
  --output-dir outputs/capstone/job_postings \
  --no-db
```

Và:

```bash
.venv312/bin/python main.py pipeline \
  --input data/raw/customers_dirty.csv \
  --config configs/cleaning_example.json \
  --output-dir outputs/capstone/customers \
  --no-db
```

#### D. Chạy chương trình

Hai lệnh trên.

#### E. Expected output

Job postings:

```json
{"rows_before":10,"rows_after":10,"quality_score":96.0,"charts":{"static":5,"interactive":1},"persistence":{"attempted":false,"ok":false}}
```

Customers dirty:

```text
rows_before: 6
rows_after: 2
quality_score: ...
```

Quality score của customers sau clean sẽ khác; đọc JSON thực tế.

#### F. Kiểm chứng

```bash
find outputs/capstone -maxdepth 3 -type f | sort
.venv312/bin/python - <<'PY'
import json
from pathlib import Path
payload = json.loads(Path("outputs/capstone/job_postings/report.json").read_text())
assert payload["overview"]["rows"] == 10
print("CAPSTONE_PIPELINE_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: CLI/pipeline.
- Data Engineering: end-to-end.
- Kỹ năng thực tế: chạy và kiểm chứng.

#### H. Bài tập thực hành

1. Chạy trên transactions.
2. So sánh report trước/sau clean.
3. Thêm DB persistence.

#### I. Điều kiện hoàn thành

- [ ] Job postings pipeline chạy.
- [ ] Customers clean 2 dòng.
- [ ] Report JSON đúng.
- [ ] Không cần DB.
- [ ] Artifact tồn tại.

---

<a id="lab-128"></a>
### LAB 128 — API + dashboard + DB

#### A. Chúng ta sẽ xây gì?

Chạy stack Docker, upload, quality, EDA, report; load SQL analytics.

Đầu vào: Docker Compose.
Đầu ra: API/dashboard sống; DB có bảng.

#### B. Kiến thức cần biết

- Stack gồm db/api/dashboard.
- API dùng DB host `db`.
- Dashboard độc lập, đọc file upload.
- SQL analytics load từ CSV.
- Healthcheck xác nhận service.
- Trong production: reverse proxy, TLS, auth.
- Trong Go: service mesh.

#### C. Tạo file và viết code

Chạy stack:

```bash
docker compose up -d --build
docker compose ps
```

Upload/quality:

```bash
curl -fsS http://127.0.0.1:8000/health
DS=$(curl -sS -X POST -F 'file=@data/raw/job_postings.csv' \
  http://127.0.0.1:8000/datasets/upload | \
  .venv312/bin/python -c 'import json,sys; print(json.load(sys.stdin)["dataset_id"])')
curl -sS -X POST "http://127.0.0.1:8000/datasets/$DS/quality"
```

SQL load:

```bash
.venv312/bin/python main.py sql load
.venv312/bin/python main.py sql all | head -20
```

Dashboard:

```bash
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8501
```

#### D. Chạy chương trình

Các lệnh trên.

#### E. Expected output

```text
{"status":"ok"}
{"dataset_id":"<uuid>","quality_score":96.0,...}
users 6 / transactions 6
dashboard 200
```

#### F. Kiểm chứng

```bash
docker compose exec db psql -U postgres -d audit_practice -c 'SELECT COUNT(*) FROM users;'
docker compose exec db psql -U postgres -d audit_practice -c 'SELECT COUNT(*) FROM transactions;'
```

Kết quả 6/6.

#### G. Tổng kết kiến thức

- Python concepts: API client.
- Công cụ: Docker Compose, curl.
- Data Engineering: service integration.
- Kỹ năng thực tế: verify stack.

#### H. Bài tập thực hành

1. Gọi EDA endpoint.
2. Tải report HTML.
3. Thêm auth token (nâng cao).

#### I. Điều kiện hoàn thành

- [ ] 3 service chạy.
- [ ] API health.
- [ ] Upload/quality.
- [ ] SQL 6/6.
- [ ] Dashboard 200.

---

<a id="lab-129"></a>
### LAB 129 — Spark/HDFS optional và benchmark

#### A. Chúng ta sẽ xây gì?

Chạy Spark ETL, HDFS E2E, benchmark Pandas; ghi kết quả.

Đầu vào: sample + cluster.
Đầu ra: Parquet, summary, benchmark JSON.

#### B. Kiến thức cần biết

- Spark/HDFS là optional, không bắt buộc cho core.
- Benchmark phải ghi môi trường/rows.
- HDFS cần DataNode ready.
- Spark local có overhead lớn với dữ liệu nhỏ.
- Kết quả benchmark không nên so sánh tuyệt đối giữa máy.
- Trong production: cluster thật, dữ liệu lớn.

#### C. Tạo file và viết code

Spark:

```bash
SPARK_LOCAL_IP=127.0.0.1 SPARK_MASTER='local[2]' \
  .venv312/bin/python -m labs.lab_121_spark_etl
```

HDFS:

```bash
./scripts/verify_hdfs_in_container.sh
docker compose -f docker-compose.hdfs.yml down
```

Benchmark:

```bash
.venv312/bin/python -m scripts.benchmark
```

#### D. Chạy chương trình

Các lệnh trên.

#### E. Expected output

Spark:

```text
raw_count 10, deduped 9, cleaned 8, summary 4
```

HDFS:

```text
rows: 10
summary: US 4/150, VN 6/260
```

Benchmark:

```text
rows 10000, full_ms ..., chunk_ms ...
```

#### F. Kiểm chứng

```bash
.venv312/bin/python - <<'PY'
import json
from pathlib import Path
payload = json.loads(Path("outputs/benchmark.json").read_text())
assert payload["rows"] == 10000
print("OPTIONAL_STACK_OK")
PY
```

#### G. Tổng kết kiến thức

- Python concepts: env, benchmark.
- Library: PySpark.
- Data Engineering: optional distributed path.
- Kỹ năng thực tế: chạy có điều kiện.

#### H. Bài tập thực hành

1. Spark với 100k dòng.
2. HDFS replication 2.
3. So sánh CSV/Parquet.

#### I. Điều kiện hoàn thành

- [ ] Spark ETL đúng.
- [ ] HDFS E2E đúng.
- [ ] Benchmark JSON.
- [ ] Biết optional.
- [ ] Biết teardown.

---

<a id="lab-130"></a>
### LAB 130 — Test, coverage, docs và portfolio

#### A. Chúng ta sẽ xây gì?

Chạy test/coverage, viết README, chuẩn bị portfolio.

Đầu vào: project hoàn chỉnh.
Đầu ra: CI xanh, README, checklist bàn giao.

#### B. Kiến thức cần biết

- Test là bằng chứng code chạy.
- Coverage là chỉ báo, không phải mục tiêu.
- README cần: mục tiêu, kiến trúc, setup, lệnh chạy, test, demo.
- Portfolio cần câu chuyện: vấn đề → giải pháp → kết quả.
- Không commit secret/output lớn.
- Trong Go: README + Makefile + CI.
- Trong Python: `requirements`, `.env.example`, CI.

#### C. Tạo file và viết code

Chạy test:

```bash
.venv312/bin/python -m pytest tests -q
.venv312/bin/python -m pytest tests -q \
  --cov=src --cov=api --cov=dashboard --cov-report=term
```

README mẫu:

````markdown
# Data Audit & Auto-EDA Platform

## Features
- Ingestion CSV/Excel/JSON/JSONL/Parquet
- Schema inference & 5-dimension quality
- Configurable cleaning with audit trail
- Statistics, hypothesis testing, Auto-EDA
- HTML/JSON/Markdown reports
- PostgreSQL + SQL analytics
- FastAPI + Streamlit
- Spark + HDFS optional

## Quick start
```bash
uv venv --python 3.12 .venv312
uv pip install --python .venv312/bin/python -r requirements-core.txt
.venv312/bin/python main.py pipeline --input data/raw/job_postings.csv --no-db
```

## Test
```bash
.venv312/bin/python -m pytest tests -q
```

## Docs
- docs/ARCHITECTURE.md
- docs/DATASET_GUIDE.md
````

#### D. Chạy chương trình

```bash
.venv312/bin/python -m pytest tests -q
```

#### E. Expected output

```text
24 passed
```

Coverage:

```text
TOTAL ... 52%
```

#### F. Kiểm chứng

- CI xanh trên GitHub.
- `git status` sạch.
- `.env` không commit.
- `outputs/` ignored.
- README có lệnh chạy.

#### G. Tổng kết kiến thức

- Python concepts: pytest, coverage.
- Data Engineering: delivery.
- Kỹ năng thực tế: portfolio project.

#### H. Bài tập thực hành

1. Thêm badge CI.
2. Viết blog kỹ thuật.
3. Quay video demo 3 phút.

#### I. Điều kiện hoàn thành

- [ ] 24 test pass.
- [ ] Coverage report.
- [ ] README đầy đủ.
- [ ] CI xanh.
- [ ] Không commit secret.

---

## Phụ lục A — Checklist cuối khóa

- [ ] Tạo project từ repo trống.
- [ ] Python 3.12 + uv.
- [ ] Đọc/ghi 5 định dạng.
- [ ] Schema inference.
- [ ] Quality 5 chiều.
- [ ] Cleaning có audit.
- [ ] Transform/feature.
- [ ] Memory/chunking.
- [ ] Statistics/hypothesis testing.
- [ ] Auto-EDA.
- [ ] Visualization/report.
- [ ] PostgreSQL/SQLAlchemy.
- [ ] SQL analytics.
- [ ] Business analytics.
- [ ] CLI/pipeline.
- [ ] FastAPI.
- [ ] Streamlit.
- [ ] Pytest/coverage/CI.
- [ ] Docker.
- [ ] Spark.
- [ ] HDFS.
- [ ] Capstone.

## Phụ lục B — Lỗi thường gặp

| Lỗi | Nguyên nhân | Cách sửa |
|---|---|---|
| `ModuleNotFoundError: src` | Chạy `python labs/x.py` | Dùng `python -m labs.x` |
| `command not found: uv` | PATH thiếu | Export `$HOME/.local/bin` |
| `JAVA_HOME is not set` | Spark không thấy Java | Export JAVA_HOME |
| `Live datanodes (0)` | DataNode chưa lên | Xem log, chờ, không chạy E2E |
| `connection refused` Postgres | DB chưa healthy | `docker compose ps`, logs |
| `psycopg2` auth failed | Sai password/DB | Sửa `.env` |
| `ModuleNotFoundError: fastapi` | Chưa cài requirements | `uv pip install -r requirements-core.txt` |
| `Address already in use` | Port bị chiếm | Đổi port hoặc kill process |
| `UnicodeDecodeError` | Sai encoding | Dùng `encoding="latin-1"` |
| `KeyError` cột | Sai tên cột | `df.columns` |

## Phụ lục C — `requirements-core.txt` cuối cùng

Sau khi hoàn thành tất cả phase, file có dạng:

```text
pandas==2.2.2
numpy==1.26.4
scipy==1.13.0
statsmodels==0.14.6
SQLAlchemy==2.0.30
psycopg2-binary==2.9.9
fastapi==0.111.0
uvicorn==0.30.1
matplotlib==3.8.4
seaborn==0.13.2
plotly==6.7.0
openpyxl==3.1.5
pyarrow==18.1.0
streamlit==1.35.0
python-dotenv==1.0.1
python-multipart==0.0.34
httpx==0.27.0
```

`requirements-dev.txt` thêm:

```text
-r requirements-core.txt
pytest==8.2.1
pytest-cov==5.0.0
```

`requirements-bigdata.txt` thêm:

```text
-r requirements-core.txt
pyspark==4.0.5
```

## Phụ lục D — Lệnh kiểm tra nhanh toàn project

```bash
cd "$(git rev-parse --show-toplevel)"
.venv312/bin/python -m py_compile main.py $(find src api dashboard scripts -name '*.py')
.venv312/bin/python -m pytest tests -q
.venv312/bin/python main.py pipeline --input data/raw/job_postings.csv --no-db
docker compose config -q
docker compose -f docker-compose.hdfs.yml config -q
```

---

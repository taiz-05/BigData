# Xử lý và Tổng hợp Dữ liệu Thương mại Điện tử Quy mô lớn với Apache Spark

## 1. Giới thiệu

Đây là đồ án học phần **Nhập môn Dữ liệu lớn (Big Data)**, hiện thực hóa quy trình **Storage → Processing** trong tổng thể quy trình xử lý dữ liệu lớn (Big Data Pipeline).

### Thành viên thực hiện:
| STT | Họ và Tên | Mã sinh viên | Vai trò |
| :---: | :--- | :---: | :--- |
| 1 | **Huỳnh Tuấn Tài** | 3123411261 | Nhóm trưởng / Data Architect & Pipeline Lead |
| 2 | **Hoàng Thái Thanh** | 3123411267 | Data Engineer 1 |
| 3 | **Lê Nguyễn Phú Hải** | 3123411080 | Data Engineer 2 |
| 4 | **Nguyễn Đăng Khoa** | 3123411157 | Spark & Analytics Engineer |

Hệ thống nhận dữ liệu thương mại điện tử đa định dạng từ tầng Storage (Data Lake giả lập), thực hiện kiểm tra chất lượng (Data Profiling), làm sạch và khử trùng lặp (Cleaning & Deduplication), chuẩn hóa kiểu dữ liệu (Normalization & Type Casting), kết hợp làm giàu đa nguồn (Join & Enrichment) và tổng hợp nhiều chiều (Aggregation & Feature Engineering) sử dụng **Apache Spark / PySpark**.

Dự án chứng minh tính ưu việt của kiến trúc xử lý phân tán đối với các đặc trưng của Big Data: **Volume** (hàng triệu bản ghi), **Variety** (kết hợp CSV, JSON Lines, Parquet) và **Veracity** (xử lý dữ liệu bẩn, lỗi nghiệp vụ, thiếu khuyết).

---

## 2. Kiến trúc luồng dữ liệu (Data Pipeline)

```
[ Raw Storage / Data Lake ]
   ├── transactions.csv (giao dịch, lỗi bẩn giả lập)
   ├── products.json (sản phẩm, JSON Lines)
   ├── user_events.csv (hành vi người dùng, kênh truy cập)
   └── reviews.parquet (đánh giá, rating)
               │
               ▼
   [ Bước 1: Data Profiling & Quality Check ] (Thống kê null, trùng lặp, dị thường)
               │
               ▼
   [ Bước 2: Cleaning & Deduplication ] (Lọc giá trị âm, khử trùng lặp theo khóa)
               │
               ▼
   [ Bước 3: Normalization & Type Casting ] (Chuẩn hóa Timestamp, SKU PROD-XXXXX, Category)
               │
               ▼
   [ Bước 4: Join & Enrichment ] (Broadcast Join sản phẩm, rating trung bình, kênh nguồn)
               │
               ▼
   [ Bước 5: Aggregation & Feature Engineering ] (Hồ sơ người dùng, phân tích sản phẩm, doanh thu theo ngày)
               │
               ▼
[ Processed Storage / Parquet Partitioned ]
   ├── enriched_transactions/ (Partition theo month)
   ├── aggregated/
   │     ├── user_profiles/
   │     ├── product_summary/ (Partition theo category)
   │     └── daily_summary/ (Partition theo month)
   └── reports/quality_report.json (Báo cáo chất lượng trước/sau)
```

---

## 3. Yêu cầu hệ thống

| Thành phần | Yêu cầu |
| --- | --- |
| **Hệ điều hành** | Windows 10/11, Linux, hoặc macOS |
| **Python** | Python 3.10 – 3.12+ (hỗ trợ Windows 64-bit) |
| **Java** | OpenJDK 17 LTS (đã cấu hình tự động trong code) |
| **Hadoop Winutils** | Đã tích hợp sẵn trong thư mục `hadoop/bin/` cho Windows |
| **RAM** | Tối thiểu 8 GB RAM |

---

## 4. Cài đặt

1. Cài đặt các thư viện phụ thuộc:
```bash
python -m pip install -r requirements.txt
```

2. Cài đặt Java 17 (nếu máy chưa có Java):
```powershell
# Trên Windows sử dụng winget:
winget install Microsoft.OpenJDK.17 --accept-package-agreements --accept-source-agreements
```

*(Lưu ý: Mã nguồn đã tự động nhận diện OpenJDK 17 và nạp `HADOOP_HOME` từ thư mục `hadoop/` mà không cần cấu hình biến môi trường thủ công).*

---

## 5. Hướng dẫn chạy hệ thống

### Bước 1: Sinh dữ liệu mô phỏng (Data Generation)
Chạy script sinh dữ liệu e-commerce giả lập với các lỗi nghiệp vụ chủ đích:
```bash
# Quy mô thử nghiệm nhỏ (100K giao dịch, 10K sản phẩm, 200K sự kiện, 100K đánh giá):
python scripts/generate_data.py --scale small

# Hoặc quy mô chuẩn (500K giao dịch):
python scripts/generate_data.py --scale medium

# Hoặc quy mô lớn (2M - 5M giao dịch):
python scripts/generate_data.py --scale large
```
Dữ liệu thô sẽ được sinh tại `data/raw/`.

### Bước 2: Chạy toàn bộ pipeline xử lý (Main Pipeline)
Thực thi pipeline biến đổi, làm sạch và tổng hợp dữ liệu với PySpark:
```bash
python -m src.pipeline --skip-generate --scale small
```
*(Nếu muốn tự động sinh dữ liệu mới trước khi chạy, bỏ cờ `--skip-generate`).*

Kết quả đầu ra sẽ được lưu trữ tự động tại `data/processed/`:
- `data/processed/enriched_transactions/`
- `data/processed/aggregated/user_profiles/`
- `data/processed/aggregated/product_summary/`
- `data/processed/aggregated/daily_summary/`
- `data/processed/reports/quality_report.json`

### Bước 3: Đo lường hiệu năng (Benchmark: Pandas vs PySpark)
Chạy script thực nghiệm so sánh hiệu năng giữa Pandas và PySpark ở các mốc dữ liệu:
```bash
python benchmarks/benchmark.py
```
Kết quả đo chi tiết và nhận xét thời gian, bộ nhớ được lưu tại:
`benchmarks/results/benchmark_results.json`.

### Bước 4: Demo trực quan qua Jupyter Notebook
Mở notebook demo để xem minh chứng hoạt động và truy vấn Spark SQL:
```bash
jupyter notebook notebooks/demo_pipeline.ipynb
```

---

## 6. Cấu trúc thư mục dự án

```
D:\BigData\
├── configs/
│   └── spark-defaults.conf        # Cấu hình Spark (local[*], memory, partition)
├── data/
│   ├── raw/                        # Dữ liệu thô (transactions.csv, products.json, ...)
│   ├── sample/                     # Dữ liệu mẫu (transactions_sample.csv)
│   └── processed/                  # Dữ liệu đầu ra Parquet có phân vùng
│       ├── enriched_transactions/
│       ├── aggregated/
│       │   ├── user_profiles/
│       │   ├── product_summary/
│       │   └── daily_summary/
│       └── reports/
│           └── quality_report.json # Báo cáo chất lượng trước và sau xử lý
├── hadoop/
│   └── bin/                        # winutils.exe và hadoop.dll cho môi trường Windows
├── notebooks/
│   └── demo_pipeline.ipynb         # Notebook minh chứng kết quả demo và truy vấn SQL
├── benchmarks/
│   ├── benchmark.py                # Kịch bản thực nghiệm đo lường hiệu năng Pandas vs Spark
│   └── results/
│       └── benchmark_results.json  # Số liệu thực nghiệm lưu trữ dạng JSON
├── scripts/
│   └── generate_data.py            # Script sinh dữ liệu lớn với lỗi dị thường có kiểm soát
├── src/
│   ├── __init__.py
│   ├── config.py                   # Cấu hình đường dẫn, tài nguyên, tham số môi trường
│   ├── data_profiler.py            # Giai đoạn 1: Profiling & kiểm tra dị thường
│   ├── cleaner.py                  # Giai đoạn 2: Khử trùng lặp & lọc bản ghi bẩn
│   ├── normalizer.py               # Giai đoạn 3: Chuẩn hóa kiểu dữ liệu, SKU, Date, Category
│   ├── enricher.py                 # Giai đoạn 4: Broadcast Join làm giàu dữ liệu
│   ├── aggregator.py               # Giai đoạn 5: Tổng hợp đa chiều và Feature Engineering
│   ├── pipeline.py                 # Orchestrator điều phối toàn bộ luồng xử lý
│   └── quality_report.py           # Đánh giá độ cải thiện chất lượng dữ liệu
├── requirements.txt                # Thư viện Python phụ thuộc
└── README.md                       # Hướng dẫn chi tiết dự án
```

---

## 7. Công nghệ sử dụng

| Công nghệ | Phiên bản | Vai trò & Lý do lựa chọn |
| --- | --- | --- |
| **Apache Spark / PySpark** | 3.5+ / 4.x | Engine tính toán phân tán bộ nhớ chính, tối ưu hóa DAG execution và Catalyst Optimizer |
| **Spark SQL** | 3.5+ | Thực thi các phép biến đổi quan hệ, Window function và truy vấn tổng hợp hiệu năng cao |
| **Apache Parquet** | Snappy | Định dạng lưu trữ dạng cột (Columnar format), nén dữ liệu cao và hỗ trợ Partition Pruning |
| **Delta Lake** | 3.x | Quản lý bảng dữ liệu với tính toàn vẹn ACID transactions và Schema enforcement |
| **Pandas & PyArrow** | Latest | Dùng trong kịch bản đối sánh hiệu năng (Benchmark) và xuất nhập dữ liệu phụ trợ |
| **Faker** | 33.x | Sinh lập dữ liệu giả lập thương mại điện tử quy mô lớn có kiểm soát độ bẩn |

---

## 8. Kết quả nghiệm thu thực tế

- **Quy mô xử lý thử nghiệm:** 100,000 giao dịch + 10,000 sản phẩm + 200,000 sự kiện + 100,000 đánh giá.
- **Dữ liệu bất hợp lệ được lọc bỏ:** 1,769 bản ghi giao dịch (giá âm, số lượng âm, ngày tương lai).
- **Tỉ lệ khử trùng lặp:** 100% dòng trùng lặp được loại bỏ chính xác bằng Window Partitioning.
- **Hiệu năng thực thi:** Hoàn thành toàn bộ quy trình 6 bước trong **156.40s** trên máy trạm local.
- **Cải thiện chất lượng dữ liệu:** Tỉ lệ giá trị Null trong bảng sản phẩm giảm từ 810 trường xuống 0 (cải thiện 100%).

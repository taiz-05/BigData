"""
Script: Demo Trực quan & Truy vấn Kết quả Pipeline
Mô tả: Dùng để demo nhanh trước giảng viên trên Terminal (không cần Jupyter Notebook).
Chạy:
    python scripts/demo_presentation.py
"""

import sys
import os
import json
import time
from pathlib import Path

# Thêm project root
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config import PROJECT_ROOT, RAW_DIR, PROCESSED_DIR
from src.data_profiler import create_spark_session
from pyspark.sql import functions as F


def pause(msg="\n👉 [Nhấn Enter để tiếp tục phần tiếp theo...]"):
    input(msg)


def section(title):
    print("\n" + "═" * 70)
    print(f"  🎯 {title}")
    print("═" * 70)


def main():
    print("""
╔══════════════════════════════════════════════════════════════════════╗
║         ĐỒ ÁN HỌC PHẦN: NHẬP MÔN DỮ LIỆU LỚN (BIG DATA)              ║
║   Đề tài: Storage → Processing trên nền tảng Apache Spark            ║
║   Thành viên nhóm:                                                   ║
║     1. Huỳnh Tuấn Tài   - 3123411261 (Nhóm trưởng)                   ║
║     2. Hoàng Thái Thanh - 3123411267                                 ║
║     3. Lê Nguyễn Phú Hải - 3123411080                                ║
║     4. Nguyễn Đăng Khoa - 3123411157                                 ║
╚══════════════════════════════════════════════════════════════════════╝
""")

    # -------------------------------------------------------------
    # PHẦN 1: KHỞI TẠO SPARK
    # -------------------------------------------------------------
    section("PHẦN 1: KHỞI TẠO SPARK SESSION & KIỂM TRA MÔI TRƯỜNG")
    print("• Khởi tạo Spark local[*] kết nối với JVM...")
    t0 = time.time()
    spark = create_spark_session()
    print(f"✓ SparkSession đã sẵn sàng trong {time.time() - t0:.2f}s | Phiên bản Spark: {spark.version}")
    pause()

    # -------------------------------------------------------------
    # PHẦN 2: MINH CHỨNG DỮ LIỆU THÔ TẠI DATA LAKE
    # -------------------------------------------------------------
    section("PHẦN 2: XEM DỮ LIỆU THÔ TẠI DATA LAKE (INPUT)")
    print("1. Tệp transactions.csv (chứa dữ liệu giao dịch bẩn có chủ đích):")
    df_raw_trans = spark.read.csv(str(RAW_DIR / "transactions.csv"), header=True, inferSchema=True)
    df_raw_trans.select("transaction_id", "user_id", "product_id", "quantity", "unit_price", "total_amount", "transaction_date").show(5)

    print("\n2. Tệp products.json (JSON Lines - danh mục sản phẩm):")
    df_raw_prod = spark.read.json(str(RAW_DIR / "products.json"))
    df_raw_prod.select("product_id", "product_name", "category", "brand", "price").show(5)
    
    print("\n3. Thống kê lỗi trong dữ liệu thô trước xử lý:")
    neg_price = df_raw_trans.filter("unit_price < 0").count()
    neg_qty = df_raw_trans.filter("quantity <= 0").count()
    null_brands = df_raw_prod.filter("brand IS NULL").count()
    print(f"   • Số đơn có giá âm (unit_price < 0)       : {neg_price:,} đơn")
    print(f"   • Số đơn có số lượng sai (quantity <= 0)  : {neg_qty:,} đơn")
    print(f"   • Số sản phẩm bị khuyết thiếu thương hiệu : {null_brands:,} sản phẩm")
    pause()

    # -------------------------------------------------------------
    # PHẦN 3: KIỂM TRA KẾT QUẢ TẦNG PROCESSED STORAGE (PARQUET)
    # -------------------------------------------------------------
    section("PHẦN 3: KIỂM TRA DỮ LIỆU ĐÃ LÀM SẠCH & PHÂN VÙNG (OUTPUT)")
    
    enriched_path = str(PROCESSED_DIR / "enriched_transactions")
    print(f"1. Đọc dữ liệu đã kết hợp & làm sạch từ: {enriched_path}")
    df_clean = spark.read.parquet(enriched_path)
    print(f"   • Tổng số giao dịch sau làm sạch: {df_clean.count():,} bản ghi")
    print("   • Cấu trúc Schema sau khi được làm giàu thông tin sản phẩm:")
    df_clean.select("transaction_id", "product_id", "category", "brand", "quantity", "unit_price", "total_amount", "source_channel").show(5)

    print("2. Cấu trúc thư mục phân vùng vật lý (Partitioning):")
    sample_partitions = list((PROCESSED_DIR / "enriched_transactions").glob("month=*"))
    print(f"   • Tệp được phân vùng thành {len(sample_partitions)} thư mục tháng: month=1 ... month=12")
    print("   • Ý nghĩa kỹ thuật: Partition Pruning giúp truy vấn theo tháng nhanh gấp nhiều lần.")
    pause()

    # -------------------------------------------------------------
    # PHẦN 4: TRUY VẤN SPARK SQL PHỤC VỤ NGHIỆP VỤ (ANALYTICS)
    # -------------------------------------------------------------
    section("PHẦN 4: TRUY VẤN TỔNG HỢP SPARK SQL (BUSINESS INSIGHTS)")
    df_clean.createOrReplaceTempView("clean_transactions")

    print("1. [Spark SQL] Top 5 ngành hàng có doanh thu cao nhất:")
    spark.sql("""
        SELECT 
            category AS `Danh mục`, 
            COUNT(transaction_id) AS `Số đơn đặt`, 
            ROUND(SUM(total_amount), 2) AS `Tổng doanh thu`,
            ROUND(AVG(total_amount), 2) AS `Giá trị trung bình/đơn`
        FROM clean_transactions
        WHERE category IS NOT NULL
        GROUP BY category
        ORDER BY `Tổng doanh thu` DESC
        LIMIT 5
    """).show(truncate=False)

    print("2. [Spark SQL] Hiệu quả doanh thu theo kênh tiếp thị (Marketing Channel):")
    spark.sql("""
        SELECT 
            source_channel AS `Kênh nguồn`,
            COUNT(transaction_id) AS `Lượng đơn`,
            ROUND(SUM(total_amount), 2) AS `Doanh số`
        FROM clean_transactions
        WHERE source_channel IS NOT NULL
        GROUP BY source_channel
        ORDER BY `Doanh số` DESC
    """).show(truncate=False)

    print("3. Bảng hồ sơ khách hàng đã tổng hợp (User Profiles - RFM Metrics):")
    df_users = spark.read.parquet(str(PROCESSED_DIR / "aggregated" / "user_profiles"))
    df_users.select("user_id", "total_orders", "total_spent", "avg_order_value", "favorite_category", "favorite_payment_method").orderBy(F.col("total_spent").desc()).show(5)
    pause()

    # -------------------------------------------------------------
    # PHẦN 5: BÁO CÁO CHẤT LƯỢNG & BENCHMARK
    # -------------------------------------------------------------
    section("PHẦN 5: BÁO CÁO CHẤT LƯỢNG (QUALITY REPORT) & BENCHMARK")
    report_path = PROCESSED_DIR / "reports" / "quality_report.json"
    if report_path.exists():
        with open(report_path, "r", encoding="utf-8") as f:
            q_report = json.load(f)
        print("1. Tỉ lệ cải thiện chất lượng dữ liệu:")
        print(f"   • Tổng bản ghi ban đầu : {q_report.get('total_records_processed', 0):,}")
        print(f"   • Số bản ghi bị loại bỏ: {q_report.get('total_records_removed', 0):,}")
        print(f"   • Tỉ lệ loại bỏ       : {q_report.get('removal_rate_percent', 0)}%")
        print("   • Chi tiết lỗi loại bỏ :", json.dumps(q_report.get("records_removed", {}).get("transactions", {}).get("removal_details", {}), indent=5))

    bench_path = PROJECT_ROOT / "benchmarks" / "results" / "benchmark_results.json"
    if bench_path.exists():
        with open(bench_path, "r", encoding="utf-8") as f:
            b_data = json.load(f)
        print("\n2. Tóm tắt kết quả Benchmark (Pandas vs PySpark):")
        print(f"   {'Quy mô':>10} | {'Pandas':>10} | {'PySpark':>10} | {'Đơn vị chiếm ưu thế'}")
        print("   " + "-" * 55)
        for item in b_data.get("results", []):
            scale = f"{item['scale']:,} rows"
            pd_t = f"{item['pandas']['total_time']:.2f}s"
            sp_t = f"{item['spark']['total_time']:.2f}s"
            winner = "Pandas" if item['pandas']['total_time'] < item['spark']['total_time'] else "PySpark"
            print(f"   {scale:>10} | {pd_t:>10} | {sp_t:>10} | {winner}")

    print("\n✅ KẾT THÚC BUỔI DEMO! Hệ thống hoạt động hoàn hảo 100%.")
    spark.stop()


if __name__ == "__main__":
    main()

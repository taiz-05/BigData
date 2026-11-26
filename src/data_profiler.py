"""
Module: Data Profiling & Quality Check
Mô tả: Phân tích chất lượng dữ liệu thô, phát hiện bất thường và tạo báo cáo profiling.
"""

from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Window
from datetime import datetime
import os

from src.config import *


def create_spark_session():
    """
    Tạo và trả về SparkSession được cấu hình cho dự án Big Data E-commerce.

    Returns:
        SparkSession: Phiên Spark đã được cấu hình với chế độ local[*].
    """
    print("[INFO] Đang khởi tạo SparkSession...")
    try:
        spark = (
            SparkSession.builder
            .appName("BigData-Ecommerce-Pipeline")
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.ansi.enabled", "false")
            .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
            .config("spark.driver.memory", "4g")
            .config("spark.sql.warehouse.dir", str(PROJECT_ROOT / "spark-warehouse"))
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        print(f"[INFO] SparkSession đã khởi tạo thành công — master: {spark.sparkContext.master}")
        return spark
    except Exception as e:
        print(f"[ERROR] Không thể khởi tạo SparkSession: {e}")
        raise


def profile_dataframe(df, name):
    """
    Phân tích và trả về thông tin profiling chi tiết cho một DataFrame.

    Args:
        df (DataFrame): DataFrame cần phân tích.
        name (str): Tên mô tả của DataFrame (dùng cho báo cáo).

    Returns:
        dict: Từ điển chứa các chỉ số profiling bao gồm:
            - total_rows: Tổng số dòng
            - total_columns: Tổng số cột
            - null_counts: Số lượng null theo từng cột
            - duplicate_count: Số dòng trùng lặp
            - numeric_stats: Thống kê min, max, mean, stddev cho cột số
            - data_types: Kiểu dữ liệu theo từng cột
    """
    print(f"\n[PROFILING] Đang phân tích DataFrame: '{name}'...")

    try:
        total_rows = df.count()
        total_columns = len(df.columns)

        # Đếm null theo từng cột
        null_counts = {}
        for col_name in df.columns:
            null_count = df.where(F.col(col_name).isNull()).count()
            null_counts[col_name] = null_count

        # Đếm dòng trùng lặp
        distinct_rows = df.distinct().count()
        duplicate_count = total_rows - distinct_rows

        # Thống kê cho cột số
        numeric_stats = {}
        numeric_types = ("int", "bigint", "long", "float", "double", "decimal", "short")
        for field in df.schema.fields:
            if field.dataType.simpleString().lower().startswith(numeric_types):
                col_name = field.name
                stats_row = df.select(
                    F.min(F.col(col_name)).alias("min"),
                    F.max(F.col(col_name)).alias("max"),
                    F.mean(F.col(col_name)).alias("mean"),
                    F.stddev(F.col(col_name)).alias("stddev"),
                ).first()
                numeric_stats[col_name] = {
                    "min": float(stats_row["min"]) if stats_row["min"] is not None else None,
                    "max": float(stats_row["max"]) if stats_row["max"] is not None else None,
                    "mean": round(float(stats_row["mean"]), 4) if stats_row["mean"] is not None else None,
                    "stddev": round(float(stats_row["stddev"]), 4) if stats_row["stddev"] is not None else None,
                }

        # Kiểu dữ liệu theo cột
        data_types = {field.name: field.dataType.simpleString() for field in df.schema.fields}

        profile = {
            "name": name,
            "total_rows": total_rows,
            "total_columns": total_columns,
            "null_counts": null_counts,
            "duplicate_count": duplicate_count,
            "numeric_stats": numeric_stats,
            "data_types": data_types,
        }

        # In báo cáo profiling
        _print_profile_report(profile)

        return profile

    except Exception as e:
        print(f"[ERROR] Lỗi khi phân tích '{name}': {e}")
        raise


def _print_profile_report(profile):
    """
    In báo cáo profiling đã được định dạng ra console.

    Args:
        profile (dict): Từ điển chứa thông tin profiling.
    """
    print("=" * 70)
    print(f"  BÁO CÁO PROFILING: {profile['name']}")
    print("=" * 70)
    print(f"  Tổng số dòng      : {profile['total_rows']:,}")
    print(f"  Tổng số cột       : {profile['total_columns']}")
    print(f"  Số dòng trùng lặp : {profile['duplicate_count']:,}")
    print("-" * 70)

    # Null counts
    print("  [Số lượng NULL theo cột]")
    total_nulls = 0
    for col_name, count in profile["null_counts"].items():
        pct = (count / profile["total_rows"] * 100) if profile["total_rows"] > 0 else 0
        marker = " ⚠️" if pct > 5 else ""
        print(f"    {col_name:30s} : {count:>8,} ({pct:5.1f}%){marker}")
        total_nulls += count
    print(f"    {'TỔNG NULL':30s} : {total_nulls:>8,}")
    print("-" * 70)

    # Numeric stats
    if profile["numeric_stats"]:
        print("  [Thống kê cột số]")
        for col_name, stats in profile["numeric_stats"].items():
            print(f"    {col_name}:")
            print(f"      Min={stats['min']}, Max={stats['max']}, "
                  f"Mean={stats['mean']}, StdDev={stats['stddev']}")
    print("-" * 70)

    # Data types
    print("  [Kiểu dữ liệu]")
    for col_name, dtype in profile["data_types"].items():
        print(f"    {col_name:30s} : {dtype}")
    print("=" * 70)


def detect_anomalies(df, rules):
    """
    Phát hiện các bất thường trong DataFrame dựa trên tập luật đã định nghĩa.

    Args:
        df (DataFrame): DataFrame cần kiểm tra.
        rules (dict): Từ điển ánh xạ tên luật -> biểu thức điều kiện PySpark (chuỗi SQL).
            Ví dụ cho transactions:
                - "negative_price": giá < 0
                - "zero_quantity": số lượng <= 0
                - "future_dates": ngày giao dịch trong tương lai
                - "invalid_product_ids": product_id null hoặc rỗng

    Returns:
        dict: Từ điển ánh xạ tên luật -> số lượng bất thường phát hiện được.
    """
    print("\n[ANOMALY] Đang phát hiện bất thường...")
    anomaly_counts = {}

    try:
        for rule_name, condition in rules.items():
            try:
                count = df.where(condition).count()
                anomaly_counts[rule_name] = count
                status = "⚠️ PHÁT HIỆN" if count > 0 else "✅ OK"
                print(f"  Luật '{rule_name}': {count:,} bản ghi — {status}")
            except Exception as e:
                print(f"  [WARN] Không thể áp dụng luật '{rule_name}': {e}")
                anomaly_counts[rule_name] = -1

        total_anomalies = sum(v for v in anomaly_counts.values() if v > 0)
        print(f"  → Tổng bất thường phát hiện: {total_anomalies:,}")
        return anomaly_counts

    except Exception as e:
        print(f"[ERROR] Lỗi khi phát hiện bất thường: {e}")
        raise


def load_raw_data(spark):
    """
    Tải toàn bộ dữ liệu thô từ thư mục raw và trả về dưới dạng từ điển DataFrame.

    Args:
        spark (SparkSession): Phiên Spark hiện tại.

    Returns:
        dict: Từ điển ánh xạ tên dataset -> DataFrame, bao gồm:
            - "transactions": Dữ liệu giao dịch (CSV)
            - "products": Dữ liệu sản phẩm (JSON)
            - "user_events": Dữ liệu sự kiện người dùng (CSV)
            - "reviews": Dữ liệu đánh giá (Parquet)
    """
    print("\n[LOAD] Đang tải dữ liệu thô từ thư mục raw...")
    dataframes = {}

    try:
        # Transactions — CSV
        transactions_path = os.path.join(RAW_DIR, "transactions.csv")
        print(f"  Đang đọc transactions từ: {transactions_path}")
        dataframes["transactions"] = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .option("multiLine", "true")
            .csv(transactions_path)
        )
        print(f"  ✅ transactions: {dataframes['transactions'].count():,} dòng, "
              f"{len(dataframes['transactions'].columns)} cột")

        # Products — JSON Lines
        products_path = os.path.join(RAW_DIR, "products.json")
        print(f"  Đang đọc products từ: {products_path}")
        dataframes["products"] = (
            spark.read
            .json(products_path)
        )
        print(f"  ✅ products: {dataframes['products'].count():,} dòng, "
              f"{len(dataframes['products'].columns)} cột")

        # User Events — CSV
        user_events_path = os.path.join(RAW_DIR, "user_events.csv")
        print(f"  Đang đọc user_events từ: {user_events_path}")
        dataframes["user_events"] = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .option("multiLine", "true")
            .csv(user_events_path)
        )
        print(f"  ✅ user_events: {dataframes['user_events'].count():,} dòng, "
              f"{len(dataframes['user_events'].columns)} cột")

        # Reviews — Parquet
        reviews_path = os.path.join(RAW_DIR, "reviews.parquet")
        print(f"  Đang đọc reviews từ: {reviews_path}")
        dataframes["reviews"] = spark.read.parquet(reviews_path)
        print(f"  ✅ reviews: {dataframes['reviews'].count():,} dòng, "
              f"{len(dataframes['reviews'].columns)} cột")

        print(f"\n[LOAD] Đã tải thành công {len(dataframes)} datasets.")
        return dataframes

    except Exception as e:
        print(f"[ERROR] Lỗi khi tải dữ liệu thô: {e}")
        raise


def run_profiling(spark=None):
    """
    Thực hiện toàn bộ quy trình profiling: tải dữ liệu, phân tích và phát hiện bất thường.

    Args:
        spark (SparkSession, optional): Phiên Spark. Nếu None sẽ tự tạo mới.

    Returns:
        tuple: (dataframes_dict, profiles_dict, anomalies_dict)
    """
    print("\n" + "=" * 70)
    print("  GIAI ĐOẠN 1: DATA PROFILING & QUALITY CHECK")
    print("=" * 70)

    if spark is None:
        spark = create_spark_session()

    # Tải dữ liệu thô
    dataframes = load_raw_data(spark)

    # Profiling từng DataFrame
    profiles = {}
    for name, df in dataframes.items():
        profiles[name] = profile_dataframe(df, name)

    # Phát hiện bất thường cho transactions
    transaction_rules = {
        "negative_price": "unit_price < 0 OR total_amount < 0",
        "zero_quantity": "quantity <= 0",
        "future_dates": f"transaction_date > '{datetime.now().strftime('%Y-%m-%d')}'",
        "invalid_product_ids": "product_id IS NULL OR TRIM(product_id) = ''",
    }
    anomalies = {}
    if "transactions" in dataframes:
        anomalies["transactions"] = detect_anomalies(
            dataframes["transactions"], transaction_rules
        )

    # Phát hiện bất thường cho products
    product_rules = {
        "negative_price": "price <= 0",
        "missing_category": "category IS NULL OR TRIM(category) = ''",
        "missing_name": "product_name IS NULL OR TRIM(product_name) = ''",
    }
    if "products" in dataframes:
        anomalies["products"] = detect_anomalies(
            dataframes["products"], product_rules
        )

    print("\n[PROFILING] Hoàn tất giai đoạn profiling.")
    return dataframes, profiles, anomalies


if __name__ == "__main__":
    dataframes, profiles, anomalies = run_profiling()

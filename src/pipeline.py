"""
Module: Pipeline Orchestrator
Mô tả: Điều phối toàn bộ pipeline Storage → Processing cho dữ liệu thương mại điện tử.

Sử dụng:
    python -m src.pipeline [--scale small|medium|large|xlarge] [--skip-generate]
"""

import argparse
import time
import json
import sys
import os
from pathlib import Path
from datetime import datetime

# Thêm project root vào path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config import (
    PROJECT_ROOT, RAW_DIR, PROCESSED_DIR, DATA_CONFIG, SCALE_CONFIGS
)
from src.data_profiler import (
    create_spark_session, load_raw_data, profile_dataframe, detect_anomalies
)
from src.cleaner import clean_all
from src.normalizer import normalize_all
from src.enricher import enrich_all
from src.aggregator import aggregate_all
from src.quality_report import generate_report, print_report


def run_pipeline(skip_generate=False, scale="medium"):
    """
    Chạy toàn bộ pipeline Storage → Processing.

    Pipeline gồm 6 bước:
        0. Sinh dữ liệu (nếu chưa có)
        1. Khởi tạo Spark Session
        2. Tải & phân tích chất lượng dữ liệu thô (Profiling)
        3. Làm sạch dữ liệu (Cleaning & Deduplication)
        4. Chuẩn hóa dữ liệu (Normalization & Type Casting)
        5. Kết hợp & làm giàu dữ liệu (Join & Enrichment)
        6. Tổng hợp dữ liệu (Aggregation & Feature Engineering)

    Args:
        skip_generate (bool): Bỏ qua bước sinh dữ liệu nếu True.
        scale (str): Quy mô dữ liệu: "small", "medium", "large", "xlarge".

    Returns:
        dict: Báo cáo chất lượng và thời gian xử lý.
    """
    print("\n" + "=" * 70)
    print("  🚀 PIPELINE XỬ LÝ DỮ LIỆU THƯƠNG MẠI ĐIỆN TỬ")
    print("  Giai đoạn: Storage → Processing")
    print(f"  Quy mô: {scale}")
    print(f"  Thời gian bắt đầu: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 70)

    timings = {}
    total_start = time.time()
    spark = None

    try:
        # ═══════════════════════════════════════════════════════════════
        # BƯỚC 0: Sinh dữ liệu (nếu cần)
        # ═══════════════════════════════════════════════════════════════
        if not skip_generate:
            print("\n" + "─" * 70)
            print("  [0/6] 📊 SINH DỮ LIỆU")
            print("─" * 70)
            t0 = time.time()

            # Kiểm tra xem dữ liệu đã tồn tại chưa
            transactions_path = RAW_DIR / "transactions.csv"
            if transactions_path.exists() and transactions_path.stat().st_size > 0:
                print(f"  ℹ️  Dữ liệu đã tồn tại tại {RAW_DIR}")
                print("  Sử dụng --skip-generate để bỏ qua, hoặc xóa thư mục data/raw để tạo lại.")

                # Vẫn chạy generate để đảm bảo đúng scale
                import subprocess
                generate_script = str(PROJECT_ROOT / "scripts" / "generate_data.py")
                result = subprocess.run(
                    [sys.executable, generate_script, "--scale", scale],
                    cwd=str(PROJECT_ROOT),
                    capture_output=True,
                    text=True,
                    timeout=600,
                )
                if result.returncode != 0:
                    print(f"  ⚠️  Cảnh báo khi sinh dữ liệu: {result.stderr[:500]}")
                    print("  Tiếp tục với dữ liệu hiện có...")
                else:
                    # In 20 dòng cuối của output
                    output_lines = result.stdout.strip().split("\n")
                    for line in output_lines[-20:]:
                        print(f"  {line}")
            else:
                print(f"  Đang sinh dữ liệu với quy mô '{scale}'...")
                import subprocess
                generate_script = str(PROJECT_ROOT / "scripts" / "generate_data.py")
                result = subprocess.run(
                    [sys.executable, generate_script, "--scale", scale],
                    cwd=str(PROJECT_ROOT),
                    capture_output=True,
                    text=True,
                    timeout=600,
                )
                if result.returncode != 0:
                    print(f"  ❌ Lỗi sinh dữ liệu:")
                    print(f"  {result.stderr[:1000]}")
                    return None
                output_lines = result.stdout.strip().split("\n")
                for line in output_lines[-20:]:
                    print(f"  {line}")

            timings["0_data_generation"] = round(time.time() - t0, 2)
            print(f"\n  ⏱️  Thời gian sinh dữ liệu: {timings['0_data_generation']:.2f}s")

        # ═══════════════════════════════════════════════════════════════
        # BƯỚC 1: Khởi tạo Spark Session
        # ═══════════════════════════════════════════════════════════════
        print("\n" + "─" * 70)
        print("  [1/6] ⚡ KHỞI TẠO SPARK SESSION")
        print("─" * 70)
        t1 = time.time()
        spark = create_spark_session()
        timings["1_spark_init"] = round(time.time() - t1, 2)
        print(f"\n  ⏱️  Thời gian khởi tạo Spark: {timings['1_spark_init']:.2f}s")

        # ═══════════════════════════════════════════════════════════════
        # BƯỚC 2: Tải & Profiling dữ liệu thô
        # ═══════════════════════════════════════════════════════════════
        print("\n" + "─" * 70)
        print("  [2/6] 🔍 TẢI & PHÂN TÍCH DỮ LIỆU THÔ")
        print("─" * 70)
        t2 = time.time()

        raw_data = load_raw_data(spark)

        # Profiling từng DataFrame
        before_profiles = {}
        for name, df in raw_data.items():
            before_profiles[name] = profile_dataframe(df, name)

        # Phát hiện bất thường
        anomaly_rules = {
            "negative_price": "unit_price < 0 OR total_amount < 0",
            "zero_quantity": "quantity <= 0",
            "future_dates": f"transaction_date > '{datetime.now().strftime('%Y-%m-%d')}'",
            "null_product_id": "product_id IS NULL",
        }
        before_anomalies = {}
        if "transactions" in raw_data:
            before_anomalies["transactions"] = detect_anomalies(
                raw_data["transactions"], anomaly_rules
            )

        timings["2_profiling"] = round(time.time() - t2, 2)
        print(f"\n  ⏱️  Thời gian profiling: {timings['2_profiling']:.2f}s")

        # ═══════════════════════════════════════════════════════════════
        # BƯỚC 3: Làm sạch dữ liệu
        # ═══════════════════════════════════════════════════════════════
        print("\n" + "─" * 70)
        print("  [3/6] 🧹 LÀM SẠCH DỮ LIỆU")
        print("─" * 70)
        t3 = time.time()
        cleaned_data, cleaning_report = clean_all(raw_data)
        timings["3_cleaning"] = round(time.time() - t3, 2)
        print(f"\n  ⏱️  Thời gian làm sạch: {timings['3_cleaning']:.2f}s")

        # ═══════════════════════════════════════════════════════════════
        # BƯỚC 4: Chuẩn hóa dữ liệu
        # ═══════════════════════════════════════════════════════════════
        print("\n" + "─" * 70)
        print("  [4/6] 📐 CHUẨN HÓA DỮ LIỆU")
        print("─" * 70)
        t4 = time.time()
        normalized_data = normalize_all(cleaned_data)
        timings["4_normalization"] = round(time.time() - t4, 2)
        print(f"\n  ⏱️  Thời gian chuẩn hóa: {timings['4_normalization']:.2f}s")

        # ═══════════════════════════════════════════════════════════════
        # BƯỚC 5: Kết hợp & Làm giàu dữ liệu
        # ═══════════════════════════════════════════════════════════════
        print("\n" + "─" * 70)
        print("  [5/6] 🔗 KẾT HỢP & LÀM GIÀU DỮ LIỆU")
        print("─" * 70)
        t5 = time.time()
        enriched_df, enrichment_report = enrich_all(normalized_data)
        timings["5_enrichment"] = round(time.time() - t5, 2)
        print(f"\n  ⏱️  Thời gian kết hợp: {timings['5_enrichment']:.2f}s")

        # ═══════════════════════════════════════════════════════════════
        # BƯỚC 6: Tổng hợp dữ liệu
        # ═══════════════════════════════════════════════════════════════
        print("\n" + "─" * 70)
        print("  [6/6] 📈 TỔNG HỢP DỮ LIỆU")
        print("─" * 70)
        t6 = time.time()
        products_df = normalized_data.get("products")
        aggregated = aggregate_all(enriched_df, products_df)
        timings["6_aggregation"] = round(time.time() - t6, 2)
        print(f"\n  ⏱️  Thời gian tổng hợp: {timings['6_aggregation']:.2f}s")

        # ═══════════════════════════════════════════════════════════════
        # Lưu enriched transactions
        # ═══════════════════════════════════════════════════════════════
        print("\n  📦 Lưu enriched transactions...")
        enriched_output = str(PROCESSED_DIR / "enriched_transactions")
        # Thêm cột month để partition
        enriched_with_month = enriched_df.withColumn(
            "month", F.month(F.col("transaction_date"))
        ) if "transaction_date" in enriched_df.columns else enriched_df

        try:
            enriched_with_month.write.mode("overwrite").partitionBy("month").parquet(enriched_output)
            print(f"  ✅ enriched_transactions → {enriched_output}")
        except Exception as e:
            # Fallback: lưu không partition
            enriched_df.coalesce(4).write.mode("overwrite").parquet(enriched_output)
            print(f"  ✅ enriched_transactions → {enriched_output} (không partition)")

        # ═══════════════════════════════════════════════════════════════
        # Profile sau xử lý & Sinh báo cáo chất lượng
        # ═══════════════════════════════════════════════════════════════
        print("\n  📋 Sinh báo cáo chất lượng...")
        after_profiles = {}
        for name, clean_df in cleaned_data.items():
            try:
                after_profiles[name] = profile_dataframe(clean_df, name)
            except Exception as e:
                print(f"  ⚠️  Không thể profile '{name}': {e}")

        for name, agg_df in aggregated.items():
            try:
                after_profiles[name] = profile_dataframe(agg_df, f"{name}")
            except Exception as e:
                print(f"  ⚠️  Không thể profile '{name}': {e}")

        total_time = time.time() - total_start
        timings["total"] = round(total_time, 2)

        # Sinh báo cáo
        report_path = generate_report(before_profiles, after_profiles, cleaning_report, timings)

        # Thêm thông tin bổ sung vào báo cáo
        with open(report_path, "r", encoding="utf-8") as f:
            report_data = json.load(f)

        report_data["pipeline_info"] = {
            "scale": scale,
            "start_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "total_time_seconds": round(total_time, 2),
            "spark_master": spark.sparkContext.master,
            "spark_version": spark.version,
        }
        report_data["enrichment_report"] = {
            k: v for k, v in enrichment_report.items()
            if not isinstance(v, (type(None),))
        }
        report_data["anomalies_before"] = before_anomalies

        # Lưu báo cáo cập nhật
        with open(report_path, "w", encoding="utf-8") as f:
            json.dump(report_data, f, indent=2, ensure_ascii=False, default=str)

        root_report_path = str(PROCESSED_DIR / "quality_report.json")
        with open(root_report_path, "w", encoding="utf-8") as f:
            json.dump(report_data, f, indent=2, ensure_ascii=False, default=str)
        print(f"\n  ✅ Báo cáo chất lượng → {report_path}")

        # In báo cáo tóm tắt
        print_report(report_path)

        # ═══════════════════════════════════════════════════════════════
        # Tổng kết cuối cùng
        # ═══════════════════════════════════════════════════════════════
        print("\n" + "=" * 70)
        print("  ✅ PIPELINE HOÀN TẤT THÀNH CÔNG!")
        print("=" * 70)
        print(f"  📊 Quy mô dữ liệu      : {scale}")
        print(f"  ⏱️  Tổng thời gian       : {total_time:.2f}s")
        print(f"  📂 Dữ liệu đầu ra       : {PROCESSED_DIR}")
        print(f"  📋 Báo cáo chất lượng    : {report_path}")
        print()

        # In bảng thời gian theo từng bước
        print("  ┌─────────────────────────────────┬──────────────┐")
        print("  │ Bước                            │ Thời gian    │")
        print("  ├─────────────────────────────────┼──────────────┤")
        for step_name, step_time in sorted(timings.items()):
            if step_name != "total":
                label = step_name.split("_", 1)[1] if "_" in step_name else step_name
                pct = (step_time / total_time * 100) if total_time > 0 else 0
                print(f"  │ {label:31s} │ {step_time:7.2f}s ({pct:4.1f}%) │")
        print("  ├─────────────────────────────────┼──────────────┤")
        print(f"  │ {'TỔNG':31s} │ {total_time:7.2f}s        │")
        print("  └─────────────────────────────────┴──────────────┘")
        print("=" * 70)

        return report_data

    except Exception as e:
        print(f"\n  ❌ PIPELINE THẤT BẠI!")
        print(f"  Lỗi: {e}")
        import traceback
        traceback.print_exc()
        return None

    finally:
        # Dừng Spark Session
        if spark is not None:
            try:
                spark.stop()
                print("\n  [INFO] SparkSession đã dừng.")
            except Exception:
                pass


# Import F ở đây để dùng trong pipeline
try:
    import pyspark.sql.functions as F
except ImportError:
    pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Big Data E-Commerce Processing Pipeline — Storage → Processing"
    )
    parser.add_argument(
        "--scale",
        default="medium",
        choices=["small", "medium", "large", "xlarge"],
        help="Quy mô dữ liệu sinh (default: medium = 500K transactions)"
    )
    parser.add_argument(
        "--skip-generate",
        action="store_true",
        help="Bỏ qua bước sinh dữ liệu (sử dụng dữ liệu đã có)"
    )
    args = parser.parse_args()

    report = run_pipeline(skip_generate=args.skip_generate, scale=args.scale)

    if report:
        print("\n  Pipeline hoàn tất thành công! ✅")
    else:
        print("\n  Pipeline thất bại! ❌")
        sys.exit(1)

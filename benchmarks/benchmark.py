"""
Module: Benchmark — Pandas vs PySpark
Mô tả: So sánh hiệu năng xử lý dữ liệu giữa Pandas và PySpark ở nhiều quy mô khác nhau.

Sử dụng:
    python benchmarks/benchmark.py
"""

import time
import sys
import json
import os
from pathlib import Path
from datetime import datetime

# Thêm project root vào path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config import RAW_DIR, BENCHMARK_DIR, PROJECT_ROOT


def benchmark_pandas(csv_path, num_rows=None):
    """
    Benchmark hiệu năng Pandas: load, dedup, filter, aggregation.

    Args:
        csv_path (str): Đường dẫn file CSV.
        num_rows (int, optional): Số dòng tối đa cần đọc. None = đọc hết.

    Returns:
        dict: Kết quả benchmark bao gồm thời gian từng bước và bộ nhớ.
    """
    import pandas as pd

    results = {"engine": "pandas"}

    try:
        # 1. Load
        t = time.time()
        if num_rows and num_rows > 0:
            df = pd.read_csv(csv_path, nrows=num_rows)
        else:
            df = pd.read_csv(csv_path)
        results["load_time"] = round(time.time() - t, 4)
        results["rows_loaded"] = len(df)

        # 2. Deduplication
        t = time.time()
        df = df.drop_duplicates(subset=["transaction_id"])
        results["dedup_time"] = round(time.time() - t, 4)
        results["rows_after_dedup"] = len(df)

        # 3. Filter (loại bỏ bản ghi không hợp lệ)
        t = time.time()
        df = df[df["unit_price"] > 0]
        df = df[df["quantity"] > 0]
        results["filter_time"] = round(time.time() - t, 4)
        results["rows_after_filter"] = len(df)

        # 4. Type casting & normalization
        t = time.time()
        df["transaction_date"] = pd.to_datetime(df["transaction_date"], errors="coerce")
        if "payment_method" in df.columns:
            df["payment_method"] = df["payment_method"].str.strip().str.lower()
        results["normalize_time"] = round(time.time() - t, 4)

        # 5. Aggregation — tổng hợp theo user
        t = time.time()
        agg = df.groupby("user_id").agg(
            total_orders=("transaction_id", "count"),
            total_spent=("total_amount", "sum"),
            avg_order=("total_amount", "mean"),
            unique_products=("product_id", "nunique"),
        ).reset_index()
        results["agg_time"] = round(time.time() - t, 4)
        results["unique_users"] = len(agg)

        # Tính tổng thời gian
        results["total_time"] = round(
            results["load_time"]
            + results["dedup_time"]
            + results["filter_time"]
            + results["normalize_time"]
            + results["agg_time"],
            4,
        )

        # Bộ nhớ sử dụng
        results["memory_mb"] = round(
            df.memory_usage(deep=True).sum() / 1024 / 1024, 2
        )

        return results

    except MemoryError:
        results["error"] = "MemoryError — Pandas hết bộ nhớ"
        results["total_time"] = -1
        return results
    except Exception as e:
        results["error"] = str(e)
        results["total_time"] = -1
        return results


def benchmark_spark(csv_path, spark, num_rows=None):
    """
    Benchmark hiệu năng PySpark: load, dedup, filter, aggregation.

    Args:
        csv_path (str): Đường dẫn file CSV.
        spark (SparkSession): Phiên Spark hiện tại.
        num_rows (int, optional): Số dòng tối đa. None = đọc hết.

    Returns:
        dict: Kết quả benchmark bao gồm thời gian từng bước.
    """
    from pyspark.sql import functions as F

    results = {"engine": "pyspark"}

    try:
        # 1. Load
        t = time.time()
        df = spark.read.csv(str(csv_path), header=True, inferSchema=True)
        if num_rows and num_rows > 0:
            # Dùng limit thay vì sample để đảm bảo đúng số dòng
            df = df.limit(num_rows)
        df.cache()
        count = df.count()  # Force materialization
        results["load_time"] = round(time.time() - t, 4)
        results["rows_loaded"] = count

        # 2. Deduplication
        t = time.time()
        df = df.dropDuplicates(["transaction_id"])
        dedup_count = df.count()
        results["dedup_time"] = round(time.time() - t, 4)
        results["rows_after_dedup"] = dedup_count

        # 3. Filter
        t = time.time()
        df = df.filter(
            (F.col("unit_price") > 0) & (F.col("quantity") > 0)
        )
        filter_count = df.count()
        results["filter_time"] = round(time.time() - t, 4)
        results["rows_after_filter"] = filter_count

        # 4. Type casting & normalization
        t = time.time()
        ts_fn = getattr(F, "try_to_timestamp", F.to_timestamp)
        df = df.withColumn(
            "transaction_date",
            ts_fn(F.col("transaction_date"))
        )
        if "payment_method" in df.columns:
            df = df.withColumn(
                "payment_method",
                F.lower(F.trim(F.col("payment_method")))
            )
        df.count()  # Force evaluation
        results["normalize_time"] = round(time.time() - t, 4)

        # 5. Aggregation
        t = time.time()
        agg = df.groupBy("user_id").agg(
            F.count("transaction_id").alias("total_orders"),
            F.sum("total_amount").alias("total_spent"),
            F.avg("total_amount").alias("avg_order"),
            F.countDistinct("product_id").alias("unique_products"),
        )
        agg_count = agg.count()
        results["agg_time"] = round(time.time() - t, 4)
        results["unique_users"] = agg_count

        # Tính tổng
        results["total_time"] = round(
            results["load_time"]
            + results["dedup_time"]
            + results["filter_time"]
            + results["normalize_time"]
            + results["agg_time"],
            4,
        )

        # Giải phóng cache
        df.unpersist()

        return results

    except Exception as e:
        results["error"] = str(e)
        results["total_time"] = -1
        return results


def count_csv_rows(csv_path):
    """Đếm số dòng trong file CSV (không tính header)."""
    count = 0
    with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
        for _ in f:
            count += 1
    return count - 1  # Trừ header


def run_benchmarks():
    """
    Chạy toàn bộ benchmark so sánh Pandas vs PySpark ở nhiều quy mô.

    Kết quả được in ra console và lưu vào file JSON.
    """
    print("\n" + "=" * 70)
    print("  📊 BENCHMARK: Pandas vs PySpark")
    print("  So sánh hiệu năng xử lý dữ liệu thương mại điện tử")
    print(f"  Thời gian: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 70)

    csv_path = RAW_DIR / "transactions.csv"
    if not csv_path.exists():
        print(f"\n  ❌ Không tìm thấy file: {csv_path}")
        print("  Hãy chạy 'python scripts/generate_data.py' trước.")
        return

    # Đếm tổng dòng
    print("\n  Đang đếm số dòng trong file CSV...", end=" ", flush=True)
    total_lines = count_csv_rows(csv_path)
    file_size_mb = csv_path.stat().st_size / 1024 / 1024
    print(f"✓ {total_lines:,} dòng ({file_size_mb:.1f} MB)")

    # Khởi tạo Spark
    print("  Đang khởi tạo Spark Session...", end=" ", flush=True)
    from src.data_profiler import create_spark_session
    spark = create_spark_session()
    print("✓")

    # Xác định các quy mô test
    scales = [10_000, 50_000, 100_000]
    if total_lines >= 500_000:
        scales.append(500_000)
    if total_lines >= 1_000_000:
        scales.append(1_000_000)
    # Thêm quy mô toàn bộ dữ liệu
    if total_lines not in scales:
        scales.append(total_lines)
    scales = [s for s in scales if s <= total_lines]

    all_results = []

    for i, n in enumerate(scales):
        is_full = n == total_lines
        label = f"{n:,} rows" + (" (FULL)" if is_full else "")

        print(f"\n  {'─' * 60}")
        print(f"  Test {i + 1}/{len(scales)}: {label}")
        print(f"  {'─' * 60}")

        # ── Pandas ──
        print(f"    🐼 Pandas...", end=" ", flush=True)
        pd_result = benchmark_pandas(csv_path, n if not is_full else None)
        if pd_result.get("total_time", -1) > 0:
            print(
                f"✓ {pd_result['total_time']:.2f}s "
                f"(Memory: {pd_result.get('memory_mb', 0):.1f} MB)"
            )
        else:
            print(f"✗ {pd_result.get('error', 'Unknown error')}")

        # ── PySpark ──
        print(f"    🚀 PySpark...", end=" ", flush=True)
        sp_result = benchmark_spark(csv_path, spark, n if not is_full else None)
        if sp_result.get("total_time", -1) > 0:
            print(f"✓ {sp_result['total_time']:.2f}s")
        else:
            print(f"✗ {sp_result.get('error', 'Unknown error')}")

        # Tính speedup
        speedup = "N/A"
        if (
            pd_result.get("total_time", -1) > 0
            and sp_result.get("total_time", -1) > 0
        ):
            ratio = pd_result["total_time"] / sp_result["total_time"]
            speedup = f"{ratio:.2f}x"
            winner = "PySpark" if ratio > 1 else "Pandas"
            print(f"    📈 Speedup: {speedup} ({winner} nhanh hơn)")

        all_results.append(
            {
                "scale": n,
                "pandas": pd_result,
                "spark": sp_result,
                "speedup": speedup,
            }
        )

    # ═══════════════════════════════════════════════════════════════
    # Bảng tổng kết
    # ═══════════════════════════════════════════════════════════════
    print("\n" + "=" * 70)
    print("  📊 BẢNG TỔNG KẾT BENCHMARK")
    print("=" * 70)

    # Header
    print(
        f"  {'Scale':>15} │ {'Pandas (s)':>12} │ {'Spark (s)':>12} │ "
        f"{'Speedup':>10} │ {'Pandas RAM':>12}"
    )
    print(f"  {'─' * 15}─┼─{'─' * 12}─┼─{'─' * 12}─┼─{'─' * 10}─┼─{'─' * 12}")

    for r in all_results:
        pd_t = (
            f"{r['pandas']['total_time']:.2f}"
            if r["pandas"].get("total_time", -1) > 0
            else "ERROR"
        )
        sp_t = (
            f"{r['spark']['total_time']:.2f}"
            if r["spark"].get("total_time", -1) > 0
            else "ERROR"
        )
        mem = (
            f"{r['pandas'].get('memory_mb', 0):.1f} MB"
            if r["pandas"].get("memory_mb")
            else "N/A"
        )
        print(
            f"  {r['scale']:>15,} │ {pd_t:>12} │ {sp_t:>12} │ "
            f"{r['speedup']:>10} │ {mem:>12}"
        )

    print("=" * 70)

    # ═══════════════════════════════════════════════════════════════
    # Chi tiết theo bước
    # ═══════════════════════════════════════════════════════════════
    print("\n  📋 CHI TIẾT THỜI GIAN THEO BƯỚC (giây)")
    print(f"  {'':>15} │ {'Load':>8} │ {'Dedup':>8} │ {'Filter':>8} │ {'Normalize':>10} │ {'Agg':>8}")
    print(f"  {'─' * 15}─┼─{'─' * 8}─┼─{'─' * 8}─┼─{'─' * 8}─┼─{'─' * 10}─┼─{'─' * 8}")

    # Lấy kết quả ở quy mô lớn nhất
    last = all_results[-1] if all_results else None
    if last:
        for engine_key, label in [("pandas", "Pandas"), ("spark", "PySpark")]:
            r = last[engine_key]
            if r.get("total_time", -1) > 0:
                scale_str = f" ({last['scale']:,})"
                row_label = f"{label}{scale_str}"
                print(
                    f"  {row_label:>15} │ "
                    f"{r.get('load_time', 0):>8.3f} │ "
                    f"{r.get('dedup_time', 0):>8.3f} │ "
                    f"{r.get('filter_time', 0):>8.3f} │ "
                    f"{r.get('normalize_time', 0):>10.3f} │ "
                    f"{r.get('agg_time', 0):>8.3f}"
                )

    print()

    # ═══════════════════════════════════════════════════════════════
    # Phân tích và nhận xét
    # ═══════════════════════════════════════════════════════════════
    print("  💡 NHẬN XÉT:")
    if len(all_results) >= 2:
        first = all_results[0]
        last = all_results[-1]

        if (
            first["pandas"].get("total_time", -1) > 0
            and first["spark"].get("total_time", -1) > 0
        ):
            first_ratio = first["pandas"]["total_time"] / first["spark"]["total_time"]
            if first_ratio < 1:
                print(
                    f"  • Ở quy mô nhỏ ({first['scale']:,} rows): "
                    f"Pandas nhanh hơn {1/first_ratio:.1f}x — overhead khởi tạo Spark."
                )
            else:
                print(
                    f"  • Ở quy mô nhỏ ({first['scale']:,} rows): "
                    f"PySpark nhanh hơn {first_ratio:.1f}x."
                )

        if (
            last["pandas"].get("total_time", -1) > 0
            and last["spark"].get("total_time", -1) > 0
        ):
            last_ratio = last["pandas"]["total_time"] / last["spark"]["total_time"]
            if last_ratio > 1:
                print(
                    f"  • Ở quy mô lớn ({last['scale']:,} rows): "
                    f"PySpark nhanh hơn {last_ratio:.1f}x — xử lý phân tán hiệu quả."
                )

        if last["pandas"].get("memory_mb"):
            print(
                f"  • Pandas sử dụng {last['pandas']['memory_mb']:.1f} MB RAM "
                f"cho {last['scale']:,} rows."
            )
            print(
                "  • PySpark xử lý phân tán, không cần giữ toàn bộ dữ liệu trong RAM."
            )

    print(
        "  • Với dữ liệu > 1M rows, PySpark thể hiện ưu thế rõ rệt về "
        "khả năng mở rộng (scalability)."
    )
    print()

    # Lưu kết quả
    BENCHMARK_DIR.mkdir(parents=True, exist_ok=True)
    result_path = BENCHMARK_DIR / "benchmark_results.json"
    output = {
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "csv_file": str(csv_path),
        "total_rows": total_lines,
        "file_size_mb": round(file_size_mb, 2),
        "results": all_results,
    }
    with open(result_path, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2, ensure_ascii=False, default=str)
    print(f"  📁 Kết quả đã lưu: {result_path}")

    spark.stop()
    print("  [INFO] SparkSession đã dừng.\n")


if __name__ == "__main__":
    run_benchmarks()

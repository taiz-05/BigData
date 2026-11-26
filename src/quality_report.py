"""
Module: Quality Report Generator
Mô tả: Tạo báo cáo chất lượng dữ liệu tổng hợp, so sánh trước/sau xử lý và đo thời gian.
"""

from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Window
import json
import os
from datetime import datetime

from src.config import *


def generate_report(before_profile, after_profile, cleaning_report, timing_info):
    """
    Tạo báo cáo chất lượng dữ liệu tổng hợp và lưu vào file JSON.

    So sánh các chỉ số chất lượng trước và sau khi xử lý, tính tỉ lệ cải thiện
    và ghi nhận thời gian xử lý từng giai đoạn.

    Args:
        before_profile (dict): Từ điển profiling trước khi xử lý.
            Mỗi key là tên dataset, value là dict chứa total_rows, null_counts, duplicate_count, v.v.
        after_profile (dict): Từ điển profiling sau khi xử lý (cùng cấu trúc).
        cleaning_report (dict): Báo cáo quá trình làm sạch từ module cleaner.
            Mỗi key là tên dataset, value chứa rows_before, rows_after, removal_details, v.v.
        timing_info (dict): Thời gian xử lý từng giai đoạn (tính bằng giây).
            Ví dụ: {"profiling": 5.2, "cleaning": 3.1, "normalization": 2.8, ...}

    Returns:
        str: Đường dẫn tuyệt đối đến file báo cáo JSON đã lưu.
    """
    print("\n" + "=" * 70)
    print("  GIAI ĐOẠN 6: TẠO BÁO CÁO CHẤT LƯỢNG")
    print("=" * 70)

    try:
        report = {
            "report_metadata": {
                "generated_at": datetime.now().isoformat(),
                "project": "BigData E-commerce Pipeline",
                "version": "1.0.0",
            },
            "data_quality_before": {},
            "data_quality_after": {},
            "improvement": {},
            "processing_time": timing_info,
            "total_records_processed": 0,
            "records_removed": {},
            "cleaning_details": {},
        }

        # ─── Chỉ số chất lượng TRƯỚC xử lý ───
        print("\n  [BEFORE] Tổng hợp chỉ số chất lượng trước xử lý...")
        total_before = 0
        for name, profile in before_profile.items():
            total_nulls = sum(profile.get("null_counts", {}).values())
            total_rows = profile.get("total_rows", 0)
            total_before += total_rows

            report["data_quality_before"][name] = {
                "total_rows": total_rows,
                "total_columns": profile.get("total_columns", 0),
                "null_counts": profile.get("null_counts", {}),
                "total_nulls": total_nulls,
                "null_percentage": round(
                    (total_nulls / (total_rows * profile.get("total_columns", 1)) * 100), 2
                ) if total_rows > 0 and profile.get("total_columns", 0) > 0 else 0,
                "duplicate_count": profile.get("duplicate_count", 0),
                "duplicate_percentage": round(
                    (profile.get("duplicate_count", 0) / total_rows * 100), 2
                ) if total_rows > 0 else 0,
                "data_types": profile.get("data_types", {}),
            }
            print(f"    {name}: {total_rows:,} dòng, {total_nulls:,} nulls, "
                  f"{profile.get('duplicate_count', 0):,} duplicates")

        # ─── Chỉ số chất lượng SAU xử lý ───
        print("\n  [AFTER] Tổng hợp chỉ số chất lượng sau xử lý...")
        total_after = 0
        for name, profile in after_profile.items():
            total_nulls = sum(profile.get("null_counts", {}).values())
            total_rows = profile.get("total_rows", 0)
            total_after += total_rows

            report["data_quality_after"][name] = {
                "total_rows": total_rows,
                "total_columns": profile.get("total_columns", 0),
                "null_counts": profile.get("null_counts", {}),
                "total_nulls": total_nulls,
                "null_percentage": round(
                    (total_nulls / (total_rows * profile.get("total_columns", 1)) * 100), 2
                ) if total_rows > 0 and profile.get("total_columns", 0) > 0 else 0,
                "duplicate_count": profile.get("duplicate_count", 0),
                "duplicate_percentage": round(
                    (profile.get("duplicate_count", 0) / total_rows * 100), 2
                ) if total_rows > 0 else 0,
                "data_types": profile.get("data_types", {}),
            }
            print(f"    {name}: {total_rows:,} dòng, {total_nulls:,} nulls, "
                  f"{profile.get('duplicate_count', 0):,} duplicates")

        report["total_records_processed"] = total_before

        # ─── Tính tỉ lệ cải thiện ───
        print("\n  [IMPROVEMENT] Tính tỉ lệ cải thiện...")
        for name in before_profile:
            if name in after_profile:
                before_data = report["data_quality_before"].get(name, {})
                after_data = report["data_quality_after"].get(name, {})

                before_nulls = before_data.get("total_nulls", 0)
                after_nulls = after_data.get("total_nulls", 0)
                null_improvement = round(
                    ((before_nulls - after_nulls) / before_nulls * 100), 2
                ) if before_nulls > 0 else 0

                before_dupes = before_data.get("duplicate_count", 0)
                after_dupes = after_data.get("duplicate_count", 0)
                dupe_improvement = round(
                    ((before_dupes - after_dupes) / before_dupes * 100), 2
                ) if before_dupes > 0 else 0

                report["improvement"][name] = {
                    "null_reduction_percent": null_improvement,
                    "duplicate_reduction_percent": dupe_improvement,
                    "rows_removed": before_data.get("total_rows", 0) - after_data.get("total_rows", 0),
                    "rows_removed_percent": round(
                        ((before_data.get("total_rows", 0) - after_data.get("total_rows", 0))
                         / before_data.get("total_rows", 1) * 100), 2
                    ),
                }

                print(f"    {name}: nulls giảm {null_improvement}%, "
                      f"duplicates giảm {dupe_improvement}%")

        # ─── Báo cáo bản ghi bị loại bỏ ───
        print("\n  [REMOVED] Tổng hợp bản ghi bị loại bỏ...")
        total_removed = 0
        for name, clean_info in cleaning_report.items():
            if isinstance(clean_info, dict) and "error" not in clean_info:
                removed = clean_info.get("total_removed", 0)
                total_removed += removed
                report["records_removed"][name] = {
                    "rows_before": clean_info.get("rows_before", 0),
                    "rows_after": clean_info.get("rows_after", 0),
                    "total_removed": removed,
                    "removal_details": clean_info.get("removal_details", {}),
                }
                print(f"    {name}: loại bỏ {removed:,} bản ghi")

                # Chi tiết lý do
                details = clean_info.get("removal_details", {})
                for reason, count in details.items():
                    if count > 0:
                        print(f"      - {reason}: {count:,}")

        report["total_records_removed"] = total_removed
        report["removal_rate_percent"] = round(
            (total_removed / total_before * 100), 2
        ) if total_before > 0 else 0

        # ─── Thời gian xử lý ───
        print("\n  [TIMING] Thời gian xử lý từng giai đoạn:")
        total_time = 0
        for stage, seconds in timing_info.items():
            total_time += seconds
            print(f"    {stage:25s}: {seconds:8.2f}s")
        report["processing_time"]["total"] = round(total_time, 2)
        print(f"    {'TỔNG':25s}: {total_time:8.2f}s")

        # ─── Lưu báo cáo ───
        report_dir = os.path.join(PROCESSED_DIR, "reports")
        os.makedirs(report_dir, exist_ok=True)
        report_path = os.path.join(report_dir, "quality_report.json")

        with open(report_path, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False, default=str)

        print(f"\n  ✅ Báo cáo đã lưu tại: {report_path}")
        return report_path

    except Exception as e:
        print(f"[ERROR] Lỗi khi tạo báo cáo chất lượng: {e}")
        raise


def print_report(report_path):
    """
    Đọc và in báo cáo chất lượng dữ liệu từ file JSON ra console với định dạng đẹp.

    Args:
        report_path (str): Đường dẫn đến file quality_report.json.
    """
    try:
        if not os.path.exists(report_path):
            print(f"[ERROR] Không tìm thấy file báo cáo: {report_path}")
            return

        with open(report_path, "r", encoding="utf-8") as f:
            report = json.load(f)

        print("\n" + "█" * 70)
        print("█" + " " * 20 + "BÁO CÁO CHẤT LƯỢNG DỮ LIỆU" + " " * 20 + "█")
        print("█" * 70)

        # Metadata
        meta = report.get("report_metadata", {})
        print(f"\n  📋 Dự án    : {meta.get('project', 'N/A')}")
        print(f"  📅 Thời gian : {meta.get('generated_at', 'N/A')}")
        print(f"  🔖 Phiên bản : {meta.get('version', 'N/A')}")

        # Tổng quan
        print(f"\n{'─' * 70}")
        print("  📊 TỔNG QUAN")
        print(f"{'─' * 70}")
        print(f"  Tổng bản ghi đầu vào : {report.get('total_records_processed', 0):,}")
        print(f"  Tổng bản ghi loại bỏ : {report.get('total_records_removed', 0):,}")
        print(f"  Tỉ lệ loại bỏ       : {report.get('removal_rate_percent', 0)}%")

        # Chất lượng trước
        print(f"\n{'─' * 70}")
        print("  🔴 CHẤT LƯỢNG TRƯỚC XỬ LÝ")
        print(f"{'─' * 70}")
        for name, data in report.get("data_quality_before", {}).items():
            print(f"\n  [{name}]")
            print(f"    Tổng dòng     : {data.get('total_rows', 0):,}")
            print(f"    Tổng null     : {data.get('total_nulls', 0):,} ({data.get('null_percentage', 0)}%)")
            print(f"    Trùng lặp     : {data.get('duplicate_count', 0):,} ({data.get('duplicate_percentage', 0)}%)")

        # Chất lượng sau
        print(f"\n{'─' * 70}")
        print("  🟢 CHẤT LƯỢNG SAU XỬ LÝ")
        print(f"{'─' * 70}")
        for name, data in report.get("data_quality_after", {}).items():
            print(f"\n  [{name}]")
            print(f"    Tổng dòng     : {data.get('total_rows', 0):,}")
            print(f"    Tổng null     : {data.get('total_nulls', 0):,} ({data.get('null_percentage', 0)}%)")
            print(f"    Trùng lặp     : {data.get('duplicate_count', 0):,} ({data.get('duplicate_percentage', 0)}%)")

        # Cải thiện
        print(f"\n{'─' * 70}")
        print("  📈 MỨC ĐỘ CẢI THIỆN")
        print(f"{'─' * 70}")
        for name, data in report.get("improvement", {}).items():
            print(f"\n  [{name}]")
            print(f"    Giảm null       : {data.get('null_reduction_percent', 0)}%")
            print(f"    Giảm trùng lặp  : {data.get('duplicate_reduction_percent', 0)}%")
            print(f"    Dòng bị loại bỏ : {data.get('rows_removed', 0):,} ({data.get('rows_removed_percent', 0)}%)")

        # Chi tiết loại bỏ
        print(f"\n{'─' * 70}")
        print("  🗑️ CHI TIẾT BẢN GHI BỊ LOẠI BỎ")
        print(f"{'─' * 70}")
        for name, data in report.get("records_removed", {}).items():
            print(f"\n  [{name}]")
            print(f"    Trước: {data.get('rows_before', 0):,} → Sau: {data.get('rows_after', 0):,}")
            details = data.get("removal_details", {})
            for reason, count in details.items():
                if count > 0:
                    print(f"      ❌ {reason}: {count:,}")

        # Thời gian xử lý
        print(f"\n{'─' * 70}")
        print("  ⏱️ THỜI GIAN XỬ LÝ")
        print(f"{'─' * 70}")
        timing = report.get("processing_time", {})
        for stage, seconds in timing.items():
            bar_len = min(int(seconds * 2), 40)
            bar = "█" * bar_len
            print(f"    {stage:25s}: {seconds:8.2f}s  {bar}")

        print(f"\n{'█' * 70}")
        print("█" + " " * 22 + "KẾT THÚC BÁO CÁO" + " " * 25 + "█")
        print("█" * 70 + "\n")

    except FileNotFoundError:
        print(f"[ERROR] Không tìm thấy file báo cáo: {report_path}")
    except json.JSONDecodeError as e:
        print(f"[ERROR] File báo cáo không đúng định dạng JSON: {e}")
    except Exception as e:
        print(f"[ERROR] Lỗi khi in báo cáo: {e}")


if __name__ == "__main__":
    # Ví dụ sử dụng với dữ liệu giả
    sample_before = {
        "transactions": {
            "total_rows": 100000,
            "total_columns": 8,
            "null_counts": {"payment_method": 500, "total_amount": 20},
            "duplicate_count": 150,
        }
    }
    sample_after = {
        "transactions": {
            "total_rows": 99500,
            "total_columns": 8,
            "null_counts": {"payment_method": 0, "total_amount": 0},
            "duplicate_count": 0,
        }
    }
    sample_cleaning = {
        "transactions": {
            "rows_before": 100000,
            "rows_after": 99500,
            "total_removed": 500,
            "removal_details": {"negative_price": 50, "zero_quantity": 100, "duplicates": 150, "nulls": 200},
        }
    }
    sample_timing = {
        "profiling": 5.2,
        "cleaning": 3.1,
        "normalization": 2.8,
        "enrichment": 4.5,
        "aggregation": 6.0,
    }

    report_path = generate_report(sample_before, sample_after, sample_cleaning, sample_timing)
    print_report(report_path)

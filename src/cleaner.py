"""
Module: Cleaning & Deduplication
Mô tả: Làm sạch dữ liệu, loại bỏ trùng lặp, xử lý null và loại bỏ bản ghi không hợp lệ.
"""

from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Window
from datetime import datetime

from src.config import *


def deduplicate(df, key_column):
    """
    Loại bỏ các dòng trùng lặp dựa trên cột khóa, giữ lại bản ghi đầu tiên.

    Args:
        df (DataFrame): DataFrame cần loại bỏ trùng lặp.
        key_column (str): Tên cột khóa dùng để xác định trùng lặp.

    Returns:
        DataFrame: DataFrame đã loại bỏ trùng lặp.
    """
    print(f"  [DEDUP] Đang loại bỏ trùng lặp theo cột '{key_column}'...")

    try:
        rows_before = df.count()

        # Dùng row_number với Window để giữ bản ghi đầu tiên
        window_spec = Window.partitionBy(key_column).orderBy(F.monotonically_increasing_id())
        df_deduped = (
            df.withColumn("_row_num", F.row_number().over(window_spec))
            .where(F.col("_row_num") == 1)
            .drop("_row_num")
        )

        rows_after = df_deduped.count()
        removed = rows_before - rows_after
        print(f"  [DEDUP] Trước: {rows_before:,} → Sau: {rows_after:,} "
              f"(loại bỏ {removed:,} dòng trùng lặp)")

        return df_deduped

    except Exception as e:
        print(f"  [ERROR] Lỗi khi loại bỏ trùng lặp: {e}")
        raise


def handle_nulls(df, strategy_map):
    """
    Xử lý giá trị null theo chiến lược được chỉ định cho từng cột.

    Args:
        df (DataFrame): DataFrame cần xử lý null.
        strategy_map (dict): Từ điển ánh xạ tên cột -> chiến lược xử lý.
            Các chiến lược hỗ trợ:
            - "fill:<value>": Điền giá trị cố định (ví dụ: "fill:Unknown", "fill:0")
            - "fill:median": Điền bằng giá trị median của cột
            - "fill:mean": Điền bằng giá trị trung bình của cột
            - "drop": Xóa các dòng có giá trị null ở cột này

    Returns:
        DataFrame: DataFrame đã xử lý null.
    """
    print(f"  [NULL] Đang xử lý giá trị null...")

    try:
        for col_name, strategy in strategy_map.items():
            if col_name not in df.columns:
                print(f"    [WARN] Cột '{col_name}' không tồn tại, bỏ qua.")
                continue

            null_count = df.where(F.col(col_name).isNull()).count()
            if null_count == 0:
                print(f"    '{col_name}': không có null, bỏ qua.")
                continue

            if strategy == "drop":
                df = df.where(F.col(col_name).isNotNull())
                print(f"    '{col_name}': xóa {null_count:,} dòng null (strategy=drop)")

            elif strategy.startswith("fill:"):
                fill_value = strategy[5:]  # Lấy phần sau "fill:"

                if fill_value == "median":
                    # Tính median
                    median_val = df.approxQuantile(col_name, [0.5], 0.01)
                    if median_val:
                        df = df.withColumn(
                            col_name,
                            F.when(F.col(col_name).isNull(), F.lit(median_val[0]))
                            .otherwise(F.col(col_name))
                        )
                        print(f"    '{col_name}': điền {null_count:,} null bằng median={median_val[0]}")
                    else:
                        print(f"    [WARN] Không thể tính median cho '{col_name}'")

                elif fill_value == "mean":
                    # Tính trung bình
                    mean_row = df.select(F.mean(F.col(col_name))).first()
                    mean_val = mean_row[0]
                    if mean_val is not None:
                        df = df.withColumn(
                            col_name,
                            F.when(F.col(col_name).isNull(), F.lit(mean_val))
                            .otherwise(F.col(col_name))
                        )
                        print(f"    '{col_name}': điền {null_count:,} null bằng mean={round(mean_val, 4)}")
                    else:
                        print(f"    [WARN] Không thể tính mean cho '{col_name}'")

                else:
                    # Điền giá trị cố định
                    # Kiểm tra kiểu dữ liệu để ép kiểu phù hợp
                    col_dtype = dict(df.dtypes).get(col_name, "string")
                    if col_dtype in ("int", "bigint", "long", "short"):
                        fill_val = int(fill_value)
                    elif col_dtype in ("float", "double", "decimal"):
                        fill_val = float(fill_value)
                    else:
                        fill_val = fill_value

                    df = df.fillna({col_name: fill_val})
                    print(f"    '{col_name}': điền {null_count:,} null bằng '{fill_val}' (strategy=fill)")

            else:
                print(f"    [WARN] Chiến lược không hợp lệ cho '{col_name}': {strategy}")

        return df

    except Exception as e:
        print(f"  [ERROR] Lỗi khi xử lý null: {e}")
        raise


def remove_invalid_records(df, name):
    """
    Loại bỏ các bản ghi không hợp lệ dựa trên quy tắc nghiệp vụ theo từng loại dữ liệu.

    Args:
        df (DataFrame): DataFrame cần loại bỏ bản ghi không hợp lệ.
        name (str): Tên dataset ("transactions", "products", v.v.).

    Returns:
        tuple: (DataFrame đã lọc, dict báo cáo số bản ghi bị loại theo từng luật)
    """
    print(f"  [VALIDATE] Đang loại bỏ bản ghi không hợp lệ cho '{name}'...")

    removal_report = {}
    rows_before = df.count()

    try:
        if name == "transactions":
            # Luật 1: Giá < 0
            invalid_price = df.where("unit_price < 0 OR total_amount < 0").count()
            df = df.where("(unit_price >= 0 OR unit_price IS NULL) AND (total_amount >= 0 OR total_amount IS NULL)")
            removal_report["negative_price"] = invalid_price
            print(f"    Giá âm: loại bỏ {invalid_price:,} bản ghi")

            # Luật 2: Số lượng <= 0
            invalid_qty = df.where("quantity <= 0").count()
            df = df.where("quantity > 0 OR quantity IS NULL")
            removal_report["zero_or_negative_quantity"] = invalid_qty
            print(f"    Số lượng <= 0: loại bỏ {invalid_qty:,} bản ghi")

            # Luật 3: Ngày trong tương lai
            current_date_str = datetime.now().strftime("%Y-%m-%d")
            future_count = df.where(f"transaction_date > '{current_date_str}'").count()
            df = df.where(f"transaction_date <= '{current_date_str}' OR transaction_date IS NULL")
            removal_report["future_dates"] = future_count
            print(f"    Ngày tương lai: loại bỏ {future_count:,} bản ghi")

        elif name == "products":
            # Luật: Giá <= 0
            invalid_price = df.where("price <= 0").count()
            df = df.where("price > 0 OR price IS NULL")
            removal_report["non_positive_price"] = invalid_price
            print(f"    Giá <= 0: loại bỏ {invalid_price:,} bản ghi")

        elif name == "user_events":
            # Luật: event_type null hoặc rỗng
            invalid_events = df.where("event_type IS NULL OR TRIM(event_type) = ''").count()
            df = df.where("event_type IS NOT NULL AND TRIM(event_type) != ''")
            removal_report["invalid_event_type"] = invalid_events
            print(f"    Event type không hợp lệ: loại bỏ {invalid_events:,} bản ghi")

        elif name == "reviews":
            # Luật: rating ngoài phạm vi 1-5
            invalid_rating = df.where("rating < 1 OR rating > 5").count()
            df = df.where("(rating >= 1 AND rating <= 5) OR rating IS NULL")
            removal_report["invalid_rating"] = invalid_rating
            print(f"    Rating không hợp lệ: loại bỏ {invalid_rating:,} bản ghi")

        rows_after = df.count()
        total_removed = rows_before - rows_after
        print(f"  [VALIDATE] '{name}': {rows_before:,} → {rows_after:,} "
              f"(tổng loại bỏ {total_removed:,})")

        return df, removal_report

    except Exception as e:
        print(f"  [ERROR] Lỗi khi loại bỏ bản ghi không hợp lệ cho '{name}': {e}")
        raise


def clean_all(dataframes_dict):
    """
    Áp dụng toàn bộ quy trình làm sạch cho tất cả DataFrame trong từ điển.

    Bao gồm:
        1. Loại bỏ trùng lặp
        2. Loại bỏ bản ghi không hợp lệ
        3. Xử lý giá trị null

    Args:
        dataframes_dict (dict): Từ điển ánh xạ tên dataset -> DataFrame.

    Returns:
        tuple: (cleaned_dataframes_dict, cleaning_report)
            - cleaned_dataframes_dict: Từ điển DataFrame đã được làm sạch
            - cleaning_report: Từ điển báo cáo quá trình làm sạch cho từng dataset
    """
    print("\n" + "=" * 70)
    print("  GIAI ĐOẠN 2: CLEANING & DEDUPLICATION")
    print("=" * 70)

    cleaned = {}
    cleaning_report = {}

    # Cấu hình khóa chính cho dedup
    key_columns = {
        "transactions": "transaction_id",
        "products": "product_id",
        "user_events": "event_id",
        "reviews": "review_id",
    }

    # Cấu hình chiến lược xử lý null
    null_strategies = {
        "transactions": {
            "payment_method": "fill:Unknown",
            "total_amount": "drop",
        },
        "products": {
            "brand": "fill:Unknown",
            "weight_kg": "fill:median",
            "category": "fill:Unknown",
        },
        "user_events": {
            "source_channel": "fill:Unknown",
            "device": "fill:Unknown",
            "device_type": "fill:Unknown",
        },
        "reviews": {
            "review_text": "fill:",
        },
    }

    for name, df in dataframes_dict.items():
        print(f"\n{'─' * 50}")
        print(f"  Đang làm sạch: '{name}'")
        print(f"{'─' * 50}")

        report = {"rows_before": df.count()}

        try:
            # Bước 1: Loại bỏ trùng lặp
            key_col = key_columns.get(name)
            if key_col and key_col in df.columns:
                df = deduplicate(df, key_col)
                report["rows_after_dedup"] = df.count()
            else:
                report["rows_after_dedup"] = report["rows_before"]
                print(f"  [DEDUP] Không tìm thấy cột khóa cho '{name}', bỏ qua dedup.")

            # Bước 2: Loại bỏ bản ghi không hợp lệ
            df, removal_details = remove_invalid_records(df, name)
            report["removal_details"] = removal_details
            report["rows_after_validation"] = df.count()

            # Bước 3: Xử lý null
            strategies = null_strategies.get(name, {})
            if strategies:
                df = handle_nulls(df, strategies)
            report["rows_after_null_handling"] = df.count()

            report["rows_after"] = df.count()
            report["total_removed"] = report["rows_before"] - report["rows_after"]

            cleaned[name] = df
            cleaning_report[name] = report

            print(f"  ✅ '{name}' hoàn tất: {report['rows_before']:,} → {report['rows_after']:,} "
                  f"(loại bỏ {report['total_removed']:,})")

        except Exception as e:
            print(f"  [ERROR] Lỗi khi làm sạch '{name}': {e}")
            cleaned[name] = dataframes_dict[name]  # Giữ nguyên nếu lỗi
            cleaning_report[name] = {"error": str(e)}

    # Tổng kết
    print(f"\n{'=' * 70}")
    print("  TỔNG KẾT LÀM SẠCH")
    print(f"{'=' * 70}")
    for name, report in cleaning_report.items():
        if "error" not in report:
            print(f"  {name:20s}: {report['rows_before']:>10,} → {report['rows_after']:>10,} "
                  f"(loại bỏ {report['total_removed']:>6,})")
    print(f"{'=' * 70}")

    return cleaned, cleaning_report


if __name__ == "__main__":
    from src.data_profiler import create_spark_session, load_raw_data

    spark = create_spark_session()
    dataframes = load_raw_data(spark)
    cleaned, report = clean_all(dataframes)

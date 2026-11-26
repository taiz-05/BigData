"""
Module: Normalization & Type Casting
Mô tả: Chuẩn hóa định dạng ngày tháng, văn bản, kiểu dữ liệu và danh mục sản phẩm.
"""

from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Window

from src.config import *


def normalize_dates(df, date_columns, format=None):
    """
    Phân tích và chuẩn hóa các cột ngày tháng sang kiểu timestamp.

    Args:
        df (DataFrame): DataFrame cần chuẩn hóa.
        date_columns (list): Danh sách tên các cột ngày tháng cần chuẩn hóa.
        format (str, optional): Định dạng ngày tháng nguồn (ví dụ: "yyyy-MM-dd").
            Nếu None, sẽ thử nhiều định dạng phổ biến.

    Returns:
        DataFrame: DataFrame với các cột ngày đã được chuẩn hóa sang timestamp.
    """
    print(f"  [DATE] Đang chuẩn hóa cột ngày: {date_columns}")

    try:
        for col_name in date_columns:
            if col_name not in df.columns:
                print(f"    [WARN] Cột '{col_name}' không tồn tại, bỏ qua.")
                continue

            col_dtype = dict(df.dtypes).get(col_name, "string")

            if col_dtype in ("timestamp", "date"):
                print(f"    '{col_name}': đã là kiểu {col_dtype}, bỏ qua.")
                continue

            # Chọn hàm parse timestamp an toàn
            ts_fn = getattr(F, "try_to_timestamp", F.to_timestamp)

            if format:
                # Dùng định dạng được chỉ định
                df = df.withColumn(
                    col_name,
                    ts_fn(F.col(col_name), F.lit(format))
                )
                print(f"    '{col_name}': chuẩn hóa với format='{format}'")
            else:
                # Thử nhiều định dạng phổ biến
                df = df.withColumn(
                    col_name,
                    F.coalesce(
                        ts_fn(F.col(col_name), F.lit("yyyy-MM-dd HH:mm:ss")),
                        ts_fn(F.col(col_name), F.lit("yyyy-MM-dd'T'HH:mm:ss")),
                        ts_fn(F.col(col_name), F.lit("yyyy-MM-dd")),
                        ts_fn(F.col(col_name), F.lit("dd/MM/yyyy HH:mm:ss")),
                        ts_fn(F.col(col_name), F.lit("dd/MM/yyyy")),
                        ts_fn(F.col(col_name), F.lit("MM/dd/yyyy")),
                        ts_fn(F.col(col_name)),
                    )
                )
                print(f"    '{col_name}': chuẩn hóa với auto-detect format")

            # Kiểm tra kết quả
            null_after = df.where(F.col(col_name).isNull()).count()
            total = df.count()
            if null_after > 0:
                print(f"    [WARN] '{col_name}': {null_after}/{total} giá trị không parse được")

        return df

    except Exception as e:
        print(f"  [ERROR] Lỗi khi chuẩn hóa ngày: {e}")
        raise


def normalize_text(df, text_columns):
    """
    Chuẩn hóa các cột văn bản: trim khoảng trắng, chuyển thường, loại bỏ khoảng trắng thừa.

    Args:
        df (DataFrame): DataFrame cần chuẩn hóa.
        text_columns (list): Danh sách tên các cột văn bản cần chuẩn hóa.

    Returns:
        DataFrame: DataFrame với các cột văn bản đã được chuẩn hóa.
    """
    print(f"  [TEXT] Đang chuẩn hóa cột văn bản: {text_columns}")

    try:
        for col_name in text_columns:
            if col_name not in df.columns:
                print(f"    [WARN] Cột '{col_name}' không tồn tại, bỏ qua.")
                continue

            # Trim → lowercase → loại bỏ khoảng trắng thừa (nhiều space thành 1)
            df = df.withColumn(
                col_name,
                F.when(
                    F.col(col_name).isNotNull(),
                    F.regexp_replace(F.lower(F.trim(F.col(col_name))), r"\s+", " ")
                ).otherwise(F.col(col_name))
            )
            print(f"    '{col_name}': trim + lowercase + remove extra spaces")

        return df

    except Exception as e:
        print(f"  [ERROR] Lỗi khi chuẩn hóa văn bản: {e}")
        raise


def cast_types(df, type_map):
    """
    Ép kiểu các cột theo bản đồ kiểu dữ liệu được chỉ định.

    Args:
        df (DataFrame): DataFrame cần ép kiểu.
        type_map (dict): Từ điển ánh xạ tên cột -> kiểu dữ liệu đích.
            Ví dụ: {"unit_price": "decimal(10,2)", "quantity": "integer"}
            Các kiểu hỗ trợ: string, integer, long, float, double, decimal(p,s),
                             boolean, date, timestamp

    Returns:
        DataFrame: DataFrame với các cột đã được ép kiểu.
    """
    print(f"  [CAST] Đang ép kiểu dữ liệu...")

    try:
        for col_name, target_type in type_map.items():
            if col_name not in df.columns:
                print(f"    [WARN] Cột '{col_name}' không tồn tại, bỏ qua.")
                continue

            current_type = dict(df.dtypes).get(col_name, "unknown")
            if current_type == target_type:
                print(f"    '{col_name}': đã là kiểu {target_type}, bỏ qua.")
                continue

            df = df.withColumn(col_name, F.col(col_name).cast(target_type))
            print(f"    '{col_name}': {current_type} → {target_type}")

        return df

    except Exception as e:
        print(f"  [ERROR] Lỗi khi ép kiểu: {e}")
        raise


def normalize_categories(df, column, mapping=None):
    """
    Chuẩn hóa tên danh mục sản phẩm cho nhất quán.

    Ánh xạ các tên không nhất quán (khác hoa thường, khoảng trắng thừa) về dạng chuẩn.

    Args:
        df (DataFrame): DataFrame cần chuẩn hóa danh mục.
        column (str): Tên cột chứa danh mục cần chuẩn hóa.
        mapping (dict, optional): Từ điển ánh xạ tên cũ (lowercase) -> tên chuẩn.
            Nếu None, sẽ dùng bộ ánh xạ mặc định.

    Returns:
        DataFrame: DataFrame với cột danh mục đã được chuẩn hóa.
    """
    print(f"  [CATEGORY] Đang chuẩn hóa danh mục trong cột '{column}'...")

    try:
        if column not in df.columns:
            print(f"    [WARN] Cột '{column}' không tồn tại, bỏ qua.")
            return df

        # Bộ ánh xạ mặc định
        default_mapping = {
            "electronics": "Electronics",
            "electronic": "Electronics",
            "điện tử": "Electronics",
            "fashion": "Fashion",
            "thời trang": "Fashion",
            "home & garden": "Home & Garden",
            "home and garden": "Home & Garden",
            "home": "Home & Garden",
            "nhà cửa": "Home & Garden",
            "books": "Books",
            "book": "Books",
            "sách": "Books",
            "sports": "Sports",
            "sport": "Sports",
            "thể thao": "Sports",
            "beauty": "Beauty",
            "mỹ phẩm": "Beauty",
            "food": "Food & Beverages",
            "food & beverages": "Food & Beverages",
            "thực phẩm": "Food & Beverages",
            "toys": "Toys",
            "toy": "Toys",
            "đồ chơi": "Toys",
            "automotive": "Automotive",
            "auto": "Automotive",
            "ô tô": "Automotive",
            "health": "Health",
            "sức khỏe": "Health",
        }

        category_mapping = mapping if mapping is not None else default_mapping

        # Trước tiên: trim và lowercase
        df = df.withColumn(
            column,
            F.when(
                F.col(column).isNotNull(),
                F.regexp_replace(F.lower(F.trim(F.col(column))), r"\s+", " ")
            ).otherwise(F.col(column))
        )

        # Áp dụng mapping bằng cách xây dựng biểu thức CASE WHEN
        case_expr = F.col(column)  # Giá trị mặc định nếu không match
        # Khởi tạo với initcap để capitalize chữ cái đầu
        result_expr = None
        for old_val, new_val in category_mapping.items():
            condition = F.col(column) == F.lit(old_val)
            if result_expr is None:
                result_expr = F.when(condition, F.lit(new_val))
            else:
                result_expr = result_expr.when(condition, F.lit(new_val))

        if result_expr is not None:
            # Nếu không match mapping nào, dùng initcap
            result_expr = result_expr.otherwise(F.initcap(F.col(column)))
            df = df.withColumn(column, result_expr)

        # Thống kê danh mục sau chuẩn hóa
        categories = df.select(column).distinct().collect()
        cat_list = [row[0] for row in categories if row[0] is not None]
        print(f"    Danh mục sau chuẩn hóa ({len(cat_list)}): {sorted(cat_list)[:10]}...")

        return df

    except Exception as e:
        print(f"  [ERROR] Lỗi khi chuẩn hóa danh mục: {e}")
        raise


def normalize_sku(df, column):
    """
    Chuẩn hóa mã sản phẩm (SKU/product_id) về định dạng chuẩn.

    Định dạng chuẩn: "PROD-XXXXX" (chữ hoa, viền 0 đủ 5 chữ số nếu là số).

    Args:
        df (DataFrame): DataFrame cần chuẩn hóa SKU.
        column (str): Tên cột chứa mã sản phẩm.

    Returns:
        DataFrame: DataFrame với cột SKU đã được chuẩn hóa.
    """
    print(f"  [SKU] Đang chuẩn hóa mã sản phẩm trong cột '{column}'...")

    try:
        if column not in df.columns:
            print(f"    [WARN] Cột '{column}' không tồn tại, bỏ qua.")
            return df

        # Ép kiểu sang string trước (product_id có thể là int/bigint từ inferSchema)
        df = df.withColumn(column, F.col(column).cast("string"))

        # Trim và chuyển uppercase
        df = df.withColumn(
            column,
            F.when(
                F.col(column).isNotNull(),
                F.upper(F.trim(F.col(column)))
            ).otherwise(F.lit(None).cast("string"))
        )

        # Nếu giá trị chỉ chứa số → thêm prefix "PROD-" và pad 0
        df = df.withColumn(
            column,
            F.when(
                F.col(column).rlike(r"^\d+$"),
                F.concat(F.lit("PROD-"), F.lpad(F.col(column), 5, "0"))
            ).otherwise(F.col(column))
        )

        # Nếu đã có prefix PROD- nhưng thiếu pad → re-pad
        df = df.withColumn(
            column,
            F.when(
                F.col(column).rlike(r"^PROD-\d+$"),
                F.concat(
                    F.lit("PROD-"),
                    F.lpad(F.regexp_extract(F.col(column), r"PROD-(\d+)", 1), 5, "0")
                )
            ).otherwise(F.col(column))
        )

        sample = df.select(column).where(F.col(column).isNotNull()).limit(5).collect()
        print(f"    Mẫu SKU sau chuẩn hóa: {[row[0] for row in sample]}")

        return df

    except Exception as e:
        print(f"  [ERROR] Lỗi khi chuẩn hóa SKU: {e}")
        raise


def normalize_all(dataframes_dict):
    """
    Áp dụng toàn bộ quy trình chuẩn hóa cho tất cả DataFrame trong từ điển.

    Bao gồm:
        1. Chuẩn hóa ngày tháng
        2. Chuẩn hóa văn bản
        3. Ép kiểu dữ liệu
        4. Chuẩn hóa danh mục
        5. Chuẩn hóa mã sản phẩm (SKU)

    Args:
        dataframes_dict (dict): Từ điển ánh xạ tên dataset -> DataFrame.

    Returns:
        dict: Từ điển DataFrame đã được chuẩn hóa.
    """
    print("\n" + "=" * 70)
    print("  GIAI ĐOẠN 3: NORMALIZATION & TYPE CASTING")
    print("=" * 70)

    normalized = {}

    try:
        # ─── Transactions ───
        if "transactions" in dataframes_dict:
            print(f"\n{'─' * 50}")
            print("  Đang chuẩn hóa: 'transactions'")
            print(f"{'─' * 50}")

            df = dataframes_dict["transactions"]

            # Chuẩn hóa ngày
            df = normalize_dates(df, ["transaction_date"])

            # Ép kiểu
            df = cast_types(df, {
                "unit_price": "decimal(10,2)",
                "quantity": "integer",
                "total_amount": "decimal(12,2)",
            })

            # Chuẩn hóa text
            text_cols = [c for c in ["payment_method", "status"] if c in df.columns]
            if text_cols:
                df = normalize_text(df, text_cols)

            # Chuẩn hóa SKU
            df = normalize_sku(df, "product_id")

            normalized["transactions"] = df
            print("  ✅ 'transactions' chuẩn hóa xong")

        # ─── Products ───
        if "products" in dataframes_dict:
            print(f"\n{'─' * 50}")
            print("  Đang chuẩn hóa: 'products'")
            print(f"{'─' * 50}")

            df = dataframes_dict["products"]

            # Ép kiểu
            df = cast_types(df, {
                "price": "decimal(10,2)",
                "weight_kg": "decimal(8,3)",
            })

            # Chuẩn hóa text
            text_cols = [c for c in ["product_name", "brand"] if c in df.columns]
            if text_cols:
                df = normalize_text(df, text_cols)

            # Chuẩn hóa danh mục
            if "category" in df.columns:
                df = normalize_categories(df, "category")

            # Chuẩn hóa SKU
            df = normalize_sku(df, "product_id")

            normalized["products"] = df
            print("  ✅ 'products' chuẩn hóa xong")

        # ─── User Events ───
        if "user_events" in dataframes_dict:
            print(f"\n{'─' * 50}")
            print("  Đang chuẩn hóa: 'user_events'")
            print(f"{'─' * 50}")

            df = dataframes_dict["user_events"]

            # Chuẩn hóa ngày
            date_cols = [c for c in ["event_timestamp", "event_date"] if c in df.columns]
            if date_cols:
                df = normalize_dates(df, date_cols)

            # Chuẩn hóa text
            text_cols = [c for c in ["event_type", "source_channel", "device_type", "device"] if c in df.columns]
            if text_cols:
                df = normalize_text(df, text_cols)

            if "product_id" in df.columns:
                df = normalize_sku(df, "product_id")

            normalized["user_events"] = df
            print("  ✅ 'user_events' chuẩn hóa xong")

        # ─── Reviews ───
        if "reviews" in dataframes_dict:
            print(f"\n{'─' * 50}")
            print("  Đang chuẩn hóa: 'reviews'")
            print(f"{'─' * 50}")

            df = dataframes_dict["reviews"]

            # Chuẩn hóa ngày
            date_cols = [c for c in ["review_date", "created_at"] if c in df.columns]
            if date_cols:
                df = normalize_dates(df, date_cols)

            # Ép kiểu
            if "rating" in df.columns:
                df = cast_types(df, {"rating": "integer"})

            # Chuẩn hóa SKU
            df = normalize_sku(df, "product_id")

            normalized["reviews"] = df
            print("  ✅ 'reviews' chuẩn hóa xong")

        print(f"\n[NORMALIZE] Hoàn tất chuẩn hóa {len(normalized)} datasets.")
        return normalized

    except Exception as e:
        print(f"[ERROR] Lỗi trong quá trình chuẩn hóa: {e}")
        raise


if __name__ == "__main__":
    from src.data_profiler import create_spark_session, load_raw_data
    from src.cleaner import clean_all

    spark = create_spark_session()
    dataframes = load_raw_data(spark)
    cleaned, _ = clean_all(dataframes)
    normalized = normalize_all(cleaned)

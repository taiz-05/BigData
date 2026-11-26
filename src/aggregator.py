"""
Module: Aggregation & Feature Engineering
Mô tả: Tổng hợp dữ liệu theo người dùng, sản phẩm và thời gian; tạo các đặc trưng phân tích.
"""

from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Window
import os

from src.config import *


def aggregate_by_user(enriched_df):
    """
    Tổng hợp dữ liệu theo người dùng, tạo hồ sơ khách hàng toàn diện.

    Args:
        enriched_df (DataFrame): DataFrame giao dịch đã được làm giàu.

    Returns:
        DataFrame: DataFrame hồ sơ người dùng với các cột:
            - user_id: Mã người dùng
            - total_orders: Tổng số đơn hàng
            - total_spent: Tổng chi tiêu
            - avg_order_value: Giá trị đơn hàng trung bình
            - first_order_date: Ngày đặt hàng đầu tiên
            - last_order_date: Ngày đặt hàng gần nhất
            - days_since_last_order: Số ngày kể từ đơn hàng cuối
            - favorite_category: Danh mục yêu thích nhất
            - favorite_payment_method: Phương thức thanh toán ưa thích
            - unique_products_bought: Số sản phẩm khác nhau đã mua
    """
    print("\n  [AGG] Đang tổng hợp theo người dùng (user profiles)...")

    try:
        if "user_id" not in enriched_df.columns:
            raise ValueError("Cột 'user_id' không tồn tại trong DataFrame!")

        # Xác định cột tổng tiền
        amount_col = "total_amount" if "total_amount" in enriched_df.columns else "unit_price"
        date_col = "transaction_date" if "transaction_date" in enriched_df.columns else None

        # Tổng hợp cơ bản
        agg_exprs = [
            F.countDistinct("transaction_id").alias("total_orders") if "transaction_id" in enriched_df.columns
            else F.count("*").alias("total_orders"),
            F.sum(F.col(amount_col)).alias("total_spent"),
            F.round(F.avg(F.col(amount_col)), 2).alias("avg_order_value"),
            F.countDistinct("product_id").alias("unique_products_bought"),
        ]

        if date_col:
            agg_exprs.extend([
                F.min(F.col(date_col)).alias("first_order_date"),
                F.max(F.col(date_col)).alias("last_order_date"),
            ])

        user_basic = enriched_df.groupBy("user_id").agg(*agg_exprs)

        # Tính days_since_last_order
        if date_col:
            user_basic = user_basic.withColumn(
                "days_since_last_order",
                F.datediff(F.current_date(), F.col("last_order_date"))
            )

        # Danh mục yêu thích (category mua nhiều nhất)
        if "category" in enriched_df.columns:
            cat_counts = (
                enriched_df
                .where(F.col("category").isNotNull())
                .groupBy("user_id", "category")
                .agg(F.count("*").alias("cat_count"))
            )
            cat_window = Window.partitionBy("user_id").orderBy(F.col("cat_count").desc())
            favorite_cat = (
                cat_counts
                .withColumn("rank", F.row_number().over(cat_window))
                .where(F.col("rank") == 1)
                .select(
                    F.col("user_id").alias("cat_user_id"),
                    F.col("category").alias("favorite_category")
                )
            )
            user_basic = user_basic.join(
                favorite_cat,
                user_basic["user_id"] == favorite_cat["cat_user_id"],
                how="left"
            ).drop("cat_user_id")

        # Phương thức thanh toán ưa thích
        if "payment_method" in enriched_df.columns:
            pay_counts = (
                enriched_df
                .where(F.col("payment_method").isNotNull())
                .groupBy("user_id", "payment_method")
                .agg(F.count("*").alias("pay_count"))
            )
            pay_window = Window.partitionBy("user_id").orderBy(F.col("pay_count").desc())
            favorite_pay = (
                pay_counts
                .withColumn("rank", F.row_number().over(pay_window))
                .where(F.col("rank") == 1)
                .select(
                    F.col("user_id").alias("pay_user_id"),
                    F.col("payment_method").alias("favorite_payment_method")
                )
            )
            user_basic = user_basic.join(
                favorite_pay,
                user_basic["user_id"] == favorite_pay["pay_user_id"],
                how="left"
            ).drop("pay_user_id")

        user_count = user_basic.count()
        print(f"    ✅ Tạo hồ sơ cho {user_count:,} người dùng")
        print(f"    Các cột: {user_basic.columns}")

        return user_basic

    except Exception as e:
        print(f"  [ERROR] Lỗi khi tổng hợp theo người dùng: {e}")
        raise


def aggregate_by_product(enriched_df):
    """
    Tổng hợp dữ liệu theo sản phẩm, tạo báo cáo hiệu suất sản phẩm.

    Args:
        enriched_df (DataFrame): DataFrame giao dịch đã được làm giàu.

    Returns:
        DataFrame: DataFrame tổng hợp sản phẩm với các cột:
            - product_id: Mã sản phẩm
            - product_name: Tên sản phẩm
            - category: Danh mục
            - brand: Thương hiệu
            - total_sold: Tổng số lượng bán
            - total_revenue: Tổng doanh thu
            - avg_unit_price: Giá trung bình
            - unique_buyers: Số người mua khác nhau
            - avg_rating: Xếp hạng trung bình
            - order_count: Số đơn hàng
    """
    print("\n  [AGG] Đang tổng hợp theo sản phẩm (product summary)...")

    try:
        if "product_id" not in enriched_df.columns:
            raise ValueError("Cột 'product_id' không tồn tại trong DataFrame!")

        # Xác định các cột group by
        group_cols = ["product_id"]
        if "product_name" in enriched_df.columns:
            group_cols.append("product_name")
        if "category" in enriched_df.columns:
            group_cols.append("category")
        if "brand" in enriched_df.columns:
            group_cols.append("brand")

        # Xác định cột tính toán
        amount_col = "total_amount" if "total_amount" in enriched_df.columns else "unit_price"
        qty_col = "quantity" if "quantity" in enriched_df.columns else None

        agg_exprs = [
            F.count("*").alias("order_count"),
            F.sum(F.col(amount_col)).alias("total_revenue"),
            F.round(F.avg(F.col("unit_price")), 2).alias("avg_unit_price") if "unit_price" in enriched_df.columns
            else F.round(F.avg(F.col(amount_col)), 2).alias("avg_unit_price"),
        ]

        if qty_col:
            agg_exprs.append(F.sum(F.col(qty_col)).alias("total_sold"))
        else:
            agg_exprs.append(F.count("*").alias("total_sold"))

        if "user_id" in enriched_df.columns:
            agg_exprs.append(F.countDistinct("user_id").alias("unique_buyers"))

        if "avg_rating" in enriched_df.columns:
            agg_exprs.append(F.round(F.first("avg_rating"), 2).alias("avg_rating"))

        product_summary = enriched_df.groupBy(*group_cols).agg(*agg_exprs)

        product_count = product_summary.count()
        print(f"    ✅ Tổng hợp cho {product_count:,} sản phẩm")
        print(f"    Các cột: {product_summary.columns}")

        return product_summary

    except Exception as e:
        print(f"  [ERROR] Lỗi khi tổng hợp theo sản phẩm: {e}")
        raise


def aggregate_by_time(enriched_df):
    """
    Tổng hợp dữ liệu theo thời gian, tạo báo cáo xu hướng theo ngày.

    Args:
        enriched_df (DataFrame): DataFrame giao dịch đã được làm giàu.

    Returns:
        DataFrame: DataFrame tổng hợp thời gian với các cột:
            - date: Ngày giao dịch
            - hour: Giờ trong ngày
            - day_of_week: Ngày trong tuần (1=CN, 7=T7)
            - month: Tháng
            - order_count: Số đơn hàng
            - total_revenue: Tổng doanh thu
            - avg_order_value: Giá trị đơn hàng trung bình
            - unique_users: Số người dùng khác nhau
            - unique_products: Số sản phẩm khác nhau
    """
    print("\n  [AGG] Đang tổng hợp theo thời gian (daily summary)...")

    try:
        date_col = "transaction_date" if "transaction_date" in enriched_df.columns else None
        if date_col is None:
            raise ValueError("Cột 'transaction_date' không tồn tại trong DataFrame!")

        amount_col = "total_amount" if "total_amount" in enriched_df.columns else "unit_price"

        # Trích xuất các thành phần thời gian
        time_df = enriched_df.withColumn(
            "date", F.to_date(F.col(date_col))
        ).withColumn(
            "hour", F.hour(F.col(date_col))
        ).withColumn(
            "day_of_week", F.dayofweek(F.col(date_col))
        ).withColumn(
            "month", F.month(F.col(date_col))
        )

        # Tổng hợp theo ngày
        agg_exprs = [
            F.first("hour").alias("peak_hour"),
            F.first("day_of_week").alias("day_of_week"),
            F.first("month").alias("month"),
            F.count("*").alias("order_count"),
            F.sum(F.col(amount_col)).alias("total_revenue"),
            F.round(F.avg(F.col(amount_col)), 2).alias("avg_order_value"),
        ]

        if "user_id" in enriched_df.columns:
            agg_exprs.append(F.countDistinct("user_id").alias("unique_users"))

        if "product_id" in enriched_df.columns:
            agg_exprs.append(F.countDistinct("product_id").alias("unique_products"))

        daily_summary = (
            time_df
            .groupBy("date")
            .agg(*agg_exprs)
            .orderBy("date")
        )

        # Thêm lại cột month để phục vụ partitioning
        daily_summary = daily_summary.withColumn(
            "month", F.month(F.col("date"))
        )

        day_count = daily_summary.count()
        print(f"    ✅ Tổng hợp cho {day_count:,} ngày")
        print(f"    Các cột: {daily_summary.columns}")

        return daily_summary

    except Exception as e:
        print(f"  [ERROR] Lỗi khi tổng hợp theo thời gian: {e}")
        raise


def aggregate_all(enriched_df, products_df):
    """
    Thực hiện toàn bộ tổng hợp và lưu kết quả dưới dạng Parquet có phân vùng.

    Args:
        enriched_df (DataFrame): DataFrame giao dịch đã được làm giàu.
        products_df (DataFrame): DataFrame sản phẩm (dùng cho tham chiếu).

    Returns:
        dict: Từ điển ánh xạ tên aggregation -> DataFrame kết quả, bao gồm:
            - "user_profiles": Hồ sơ người dùng
            - "product_summary": Tổng hợp sản phẩm
            - "daily_summary": Tổng hợp theo ngày
    """
    print("\n" + "=" * 70)
    print("  GIAI ĐOẠN 5: AGGREGATION & FEATURE ENGINEERING")
    print("=" * 70)

    aggregated = {}

    try:
        # 1. Tổng hợp theo người dùng
        user_profiles = aggregate_by_user(enriched_df)
        aggregated["user_profiles"] = user_profiles

        # 2. Tổng hợp theo sản phẩm
        product_summary = aggregate_by_product(enriched_df)
        aggregated["product_summary"] = product_summary

        # 3. Tổng hợp theo thời gian
        daily_summary = aggregate_by_time(enriched_df)
        aggregated["daily_summary"] = daily_summary

        # Lưu kết quả
        _save_aggregated(aggregated)

        # Tổng kết
        print(f"\n{'=' * 70}")
        print("  TỔNG KẾT AGGREGATION")
        print(f"{'=' * 70}")
        for name, df in aggregated.items():
            count = df.count()
            cols = len(df.columns)
            print(f"  {name:25s}: {count:>10,} dòng, {cols:>3} cột")
        print(f"{'=' * 70}")

        return aggregated

    except Exception as e:
        print(f"[ERROR] Lỗi trong quá trình tổng hợp: {e}")
        raise


def _save_aggregated(aggregated):
    """
    Lưu tất cả DataFrame tổng hợp ra file Parquet với phân vùng phù hợp.

    Args:
        aggregated (dict): Từ điển ánh xạ tên -> DataFrame tổng hợp.
    """
    print("\n  [SAVE] Đang lưu kết quả tổng hợp...")

    try:
        output_base = os.path.join(PROCESSED_DIR, "aggregated")
        os.makedirs(output_base, exist_ok=True)

        # User Profiles — single partition (coalesce to 1)
        if "user_profiles" in aggregated:
            path = os.path.join(output_base, "user_profiles")
            (
                aggregated["user_profiles"]
                .coalesce(1)
                .write
                .mode("overwrite")
                .parquet(path)
            )
            print(f"    ✅ user_profiles → {path}")

        # Product Summary — partitioned by category
        if "product_summary" in aggregated:
            path = os.path.join(output_base, "product_summary")
            df = aggregated["product_summary"]
            if "category" in df.columns:
                (
                    df.write
                    .mode("overwrite")
                    .partitionBy("category")
                    .parquet(path)
                )
                print(f"    ✅ product_summary → {path} (partitioned by category)")
            else:
                df.write.mode("overwrite").parquet(path)
                print(f"    ✅ product_summary → {path}")

        # Daily Summary — partitioned by month
        if "daily_summary" in aggregated:
            path = os.path.join(output_base, "daily_summary")
            df = aggregated["daily_summary"]
            if "month" in df.columns:
                (
                    df.write
                    .mode("overwrite")
                    .partitionBy("month")
                    .parquet(path)
                )
                print(f"    ✅ daily_summary → {path} (partitioned by month)")
            else:
                df.write.mode("overwrite").parquet(path)
                print(f"    ✅ daily_summary → {path}")

        print("  [SAVE] Lưu kết quả tổng hợp hoàn tất.")

    except Exception as e:
        print(f"  [ERROR] Lỗi khi lưu kết quả tổng hợp: {e}")
        raise


if __name__ == "__main__":
    from src.data_profiler import create_spark_session, load_raw_data
    from src.cleaner import clean_all
    from src.normalizer import normalize_all
    from src.enricher import enrich_all

    spark = create_spark_session()
    dataframes = load_raw_data(spark)
    cleaned, _ = clean_all(dataframes)
    normalized = normalize_all(cleaned)
    enriched_df, _ = enrich_all(normalized)
    products_df = normalized.get("products")
    aggregated = aggregate_all(enriched_df, products_df)

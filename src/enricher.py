"""
Module: Join & Enrichment
Mô tả: Kết hợp dữ liệu từ nhiều nguồn, bổ sung thông tin sản phẩm, kênh nguồn và xếp hạng.
"""

from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Window

from src.config import *


def join_transactions_products(transactions_df, products_df):
    """
    Kết hợp bảng giao dịch với bảng sản phẩm bằng LEFT JOIN trên product_id.

    Sử dụng broadcast join cho bảng sản phẩm (bảng nhỏ) để tối ưu hiệu suất.
    Thêm các cột: category, brand, weight_kg từ bảng sản phẩm.

    Args:
        transactions_df (DataFrame): DataFrame giao dịch.
        products_df (DataFrame): DataFrame sản phẩm (bảng nhỏ, sẽ broadcast).

    Returns:
        DataFrame: DataFrame giao dịch đã được bổ sung thông tin sản phẩm.
    """
    print("\n  [JOIN] Đang kết hợp transactions ← products (broadcast left join)...")

    try:
        rows_before = transactions_df.count()
        products_count = products_df.count()
        print(f"    Transactions: {rows_before:,} dòng")
        print(f"    Products: {products_count:,} dòng (broadcast)")

        # Chọn các cột cần thiết từ products để tránh trùng tên
        product_cols = ["product_id"]
        enrichment_cols = {
            "category": "product_category",
            "brand": "product_brand",
            "weight_kg": "product_weight_kg",
            "product_name": "product_name",
        }

        # Rename cột products để tránh xung đột
        products_selected = products_df.select("product_id", *[
            F.col(old).alias(new) for old, new in enrichment_cols.items()
            if old in products_df.columns
        ])

        # Broadcast join
        enriched = transactions_df.join(
            F.broadcast(products_selected),
            on="product_id",
            how="left"
        )

        # Đổi tên lại cho dễ dùng
        rename_map = {
            "product_category": "category",
            "product_brand": "brand",
            "product_weight_kg": "weight_kg",
        }
        for old_name, new_name in rename_map.items():
            if old_name in enriched.columns:
                enriched = enriched.withColumnRenamed(old_name, new_name)

        rows_after = enriched.count()
        # Kiểm tra tỉ lệ match
        matched = enriched.where(F.col("category").isNotNull()).count()
        match_rate = (matched / rows_after * 100) if rows_after > 0 else 0

        print(f"    Kết quả: {rows_after:,} dòng")
        print(f"    Tỉ lệ match sản phẩm: {matched:,}/{rows_after:,} ({match_rate:.1f}%)")

        return enriched

    except Exception as e:
        print(f"  [ERROR] Lỗi khi join transactions-products: {e}")
        raise


def join_transactions_events(transactions_df, events_df):
    """
    Bổ sung kênh nguồn (source_channel) cho giao dịch từ dữ liệu sự kiện người dùng.

    Phiên bản đơn giản: lấy kênh nguồn phổ biến nhất (mode) cho mỗi user_id,
    sau đó join vào bảng giao dịch.

    Args:
        transactions_df (DataFrame): DataFrame giao dịch.
        events_df (DataFrame): DataFrame sự kiện người dùng.

    Returns:
        DataFrame: DataFrame giao dịch đã được bổ sung cột source_channel.
    """
    print("\n  [JOIN] Đang bổ sung source_channel từ user_events...")

    try:
        # Kiểm tra cột cần thiết
        required_cols = ["user_id", "source_channel"]
        for col in required_cols:
            if col not in events_df.columns:
                print(f"    [WARN] Cột '{col}' không có trong events, bỏ qua.")
                return transactions_df

        # Lấy source_channel phổ biến nhất cho mỗi user
        channel_counts = (
            events_df
            .where(F.col("source_channel").isNotNull())
            .groupBy("user_id", "source_channel")
            .agg(F.count("*").alias("channel_count"))
        )

        # Window để lấy channel có count cao nhất
        window_spec = Window.partitionBy("user_id").orderBy(F.col("channel_count").desc())
        most_common_channel = (
            channel_counts
            .withColumn("rank", F.row_number().over(window_spec))
            .where(F.col("rank") == 1)
            .select(
                F.col("user_id").alias("event_user_id"),
                F.col("source_channel").alias("user_source_channel")
            )
        )

        channel_count = most_common_channel.count()
        print(f"    Tìm thấy kênh nguồn cho {channel_count:,} users")

        # Join vào transactions
        if "user_id" in transactions_df.columns:
            enriched = transactions_df.join(
                most_common_channel,
                transactions_df["user_id"] == most_common_channel["event_user_id"],
                how="left"
            ).drop("event_user_id")

            # Rename
            if "user_source_channel" in enriched.columns:
                enriched = enriched.withColumnRenamed("user_source_channel", "source_channel")

            matched = enriched.where(F.col("source_channel").isNotNull()).count()
            total = enriched.count()
            rate = (matched / total * 100) if total > 0 else 0
            print(f"    Tỉ lệ match kênh nguồn: {matched:,}/{total:,} ({rate:.1f}%)")

            return enriched
        else:
            print("    [WARN] Cột 'user_id' không có trong transactions, bỏ qua.")
            return transactions_df

    except Exception as e:
        print(f"  [ERROR] Lỗi khi join transactions-events: {e}")
        raise


def add_product_ratings(transactions_df, reviews_df):
    """
    Tính xếp hạng trung bình (avg_rating) cho mỗi sản phẩm từ dữ liệu reviews
    và join vào bảng giao dịch.

    Args:
        transactions_df (DataFrame): DataFrame giao dịch.
        reviews_df (DataFrame): DataFrame đánh giá sản phẩm.

    Returns:
        DataFrame: DataFrame giao dịch đã được bổ sung cột avg_rating.
    """
    print("\n  [RATING] Đang tính và bổ sung avg_rating từ reviews...")

    try:
        # Kiểm tra cột cần thiết
        if "product_id" not in reviews_df.columns or "rating" not in reviews_df.columns:
            print("    [WARN] Thiếu cột product_id hoặc rating trong reviews, bỏ qua.")
            return transactions_df.withColumn("avg_rating", F.lit(None).cast("double"))

        # Tính avg rating per product
        product_ratings = (
            reviews_df
            .where(F.col("rating").isNotNull())
            .groupBy("product_id")
            .agg(
                F.round(F.avg("rating"), 2).alias("avg_rating"),
                F.count("rating").alias("review_count"),
            )
        )

        ratings_count = product_ratings.count()
        print(f"    Tính avg_rating cho {ratings_count:,} sản phẩm")

        # Rename để tránh xung đột cột product_id
        product_ratings_renamed = product_ratings.select(
            F.col("product_id").alias("review_product_id"),
            F.col("avg_rating"),
            F.col("review_count"),
        )

        # Join vào transactions
        enriched = transactions_df.join(
            product_ratings_renamed,
            transactions_df["product_id"] == product_ratings_renamed["review_product_id"],
            how="left"
        ).drop("review_product_id")

        # Thống kê
        with_rating = enriched.where(F.col("avg_rating").isNotNull()).count()
        total = enriched.count()
        rate = (with_rating / total * 100) if total > 0 else 0
        print(f"    Tỉ lệ có avg_rating: {with_rating:,}/{total:,} ({rate:.1f}%)")

        return enriched

    except Exception as e:
        print(f"  [ERROR] Lỗi khi bổ sung product ratings: {e}")
        raise


def enrich_all(dataframes_dict):
    """
    Thực hiện toàn bộ quy trình làm giàu dữ liệu: join sản phẩm, kênh nguồn và xếp hạng.

    Args:
        dataframes_dict (dict): Từ điển ánh xạ tên dataset -> DataFrame.
            Cần có: "transactions", "products", "user_events", "reviews"

    Returns:
        tuple: (enriched_transactions_df, enrichment_report)
            - enriched_transactions_df: DataFrame giao dịch đã được làm giàu đầy đủ
            - enrichment_report: Từ điển báo cáo quá trình làm giàu
    """
    print("\n" + "=" * 70)
    print("  GIAI ĐOẠN 4: JOIN & ENRICHMENT")
    print("=" * 70)

    enrichment_report = {}

    try:
        transactions_df = dataframes_dict.get("transactions")
        products_df = dataframes_dict.get("products")
        user_events_df = dataframes_dict.get("user_events")
        reviews_df = dataframes_dict.get("reviews")

        if transactions_df is None:
            raise ValueError("DataFrame 'transactions' không tồn tại trong dữ liệu đầu vào!")

        enrichment_report["transactions_before"] = transactions_df.count()
        enrichment_report["columns_before"] = len(transactions_df.columns)

        # Bước 1: Join với Products
        if products_df is not None:
            transactions_df = join_transactions_products(transactions_df, products_df)
            enrichment_report["products_joined"] = True
            enrichment_report["products_match_rate"] = (
                transactions_df.where(F.col("category").isNotNull()).count()
                / transactions_df.count() * 100
            ) if transactions_df.count() > 0 else 0
        else:
            print("  [WARN] Không có dữ liệu products, bỏ qua join products.")
            enrichment_report["products_joined"] = False

        # Bước 2: Join với User Events
        if user_events_df is not None:
            transactions_df = join_transactions_events(transactions_df, user_events_df)
            enrichment_report["events_joined"] = True
        else:
            print("  [WARN] Không có dữ liệu user_events, bỏ qua join events.")
            enrichment_report["events_joined"] = False

        # Bước 3: Bổ sung Product Ratings
        if reviews_df is not None:
            transactions_df = add_product_ratings(transactions_df, reviews_df)
            enrichment_report["ratings_joined"] = True
        else:
            print("  [WARN] Không có dữ liệu reviews, bỏ qua join ratings.")
            enrichment_report["ratings_joined"] = False

        enrichment_report["transactions_after"] = transactions_df.count()
        enrichment_report["columns_after"] = len(transactions_df.columns)
        enrichment_report["new_columns"] = (
            enrichment_report["columns_after"] - enrichment_report["columns_before"]
        )

        # Tổng kết
        print(f"\n{'=' * 70}")
        print("  TỔNG KẾT LÀM GIÀU DỮ LIỆU")
        print(f"{'=' * 70}")
        print(f"  Dòng: {enrichment_report['transactions_before']:,} → "
              f"{enrichment_report['transactions_after']:,}")
        print(f"  Cột : {enrichment_report['columns_before']} → "
              f"{enrichment_report['columns_after']} (+{enrichment_report['new_columns']} cột mới)")
        print(f"  Products joined  : {'✅' if enrichment_report.get('products_joined') else '❌'}")
        print(f"  Events joined    : {'✅' if enrichment_report.get('events_joined') else '❌'}")
        print(f"  Ratings joined   : {'✅' if enrichment_report.get('ratings_joined') else '❌'}")
        print(f"{'=' * 70}")

        return transactions_df, enrichment_report

    except Exception as e:
        print(f"[ERROR] Lỗi trong quá trình làm giàu dữ liệu: {e}")
        raise


if __name__ == "__main__":
    from src.data_profiler import create_spark_session, load_raw_data
    from src.cleaner import clean_all
    from src.normalizer import normalize_all

    spark = create_spark_session()
    dataframes = load_raw_data(spark)
    cleaned, _ = clean_all(dataframes)
    normalized = normalize_all(cleaned)
    enriched_df, report = enrich_all(normalized)
    enriched_df.show(10)

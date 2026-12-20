"""Silver → Gold: mô hình hóa dữ liệu phục vụ phân tích (star schema + bảng tổng hợp).

Gold được dựng lại TOÀN BỘ mỗi lần chạy (full refresh): dữ liệu nhỏ nên đơn giản và luôn đúng.
Chạy:  python -m src.transform.gold_jobs
"""
import logging

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.utils.spark_session import get_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gold")

SILVER = "silver.careerviet_jobs"


def company_key(c):
    """Khóa thay thế (surrogate key) ổn định: băm tên công ty đã chuẩn hóa."""
    return F.when(c.isNotNull(), F.xxhash64(F.lower(F.trim(c))))


def build_gold(silver: DataFrame) -> dict[str, DataFrame]:
    # Bản ghi MỚI NHẤT của mỗi tin + ngày thấy lần đầu / lần cuối
    newest = Window.partitionBy("job_id").orderBy(F.col("ingest_date").desc(), F.col("crawled_at").desc())
    latest = silver.withColumn("_rn", F.row_number().over(newest)).filter("_rn = 1").drop("_rn")
    seen = silver.groupBy("job_id").agg(
        F.min("ingest_date").alias("first_seen_date"),
        F.max("ingest_date").alias("last_seen_date"),
        F.countDistinct("ingest_date").alias("days_seen"),
    )

    fact = (
        latest.join(seen, "job_id")
        .select(
            "job_id",
            company_key(F.col("company")).alias("company_key"),
            "title",
            "url",
            "salary_type",
            "salary_min",
            "salary_max",
            # điểm giữa khoảng lương; nếu chỉ có 1 đầu thì lấy đầu đó
            ((F.coalesce("salary_min", "salary_max") + F.coalesce("salary_max", "salary_min")) / 2)
                .cast("bigint").alias("salary_mid"),
            "salary_currency",
            F.size("locations").alias("n_locations"),
            "first_seen_date",
            "last_seen_date",
            "days_seen",
        )
    )

    dim_company = (
        latest.filter(F.col("company").isNotNull())
        .groupBy(company_key(F.col("company")).alias("company_key"))
        .agg(
            F.first("company").alias("company_name"),
            F.count("*").alias("n_jobs"),
        )
    )

    bridge_job_location = latest.select("job_id", F.explode("locations").alias("location"))

    vnd = F.col("salary_currency") == "VND"
    mid = (F.coalesce("salary_min", "salary_max") + F.coalesce("salary_max", "salary_min")) / 2
    agg_location_daily = (
        silver.select("ingest_date", "job_id", F.explode("locations").alias("location"),
                      F.when(vnd, mid / 1e6).alias("mid_million_vnd"))
        .groupBy("ingest_date", "location")
        .agg(
            F.countDistinct("job_id").alias("n_jobs"),
            F.count("mid_million_vnd").alias("n_jobs_with_salary"),
            F.round(F.avg("mid_million_vnd"), 1).alias("avg_salary_mid_million_vnd"),
        )
    )

    return {
        "gold.fact_job_posting": fact,
        "gold.dim_company": dim_company,
        "gold.bridge_job_location": bridge_job_location,
        "gold.agg_location_daily": agg_location_daily,
    }


def main() -> None:
    spark = get_spark("gold-careerviet")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS gold")
        for table, df in build_gold(spark.table(SILVER)).items():
            df.writeTo(table).createOrReplace()            # full refresh, vẫn giữ lịch sử snapshot
            log.info("Đã dựng %s: %d dòng", table, spark.table(table).count())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
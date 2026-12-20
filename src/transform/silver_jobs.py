"""Bronze → Silver: làm sạch, chuẩn hóa kiểu dữ liệu, khử trùng lặp.

Chạy:  python -m src.transform.silver_jobs 2026-12-16
"""
import logging
import sys

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.transform.cleaning import clean_text, parse_locations, parse_salary
from src.utils.spark_session import get_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("silver")

BRONZE = "bronze.careerviet_jobs"
SILVER = "silver.careerviet_jobs"

DDL = f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
    job_id           STRING    NOT NULL,
    source           STRING,
    url              STRING,
    title            STRING,
    company          STRING,
    salary_raw       STRING    COMMENT 'giữ lại để đối chiếu',
    salary_type      STRING    COMMENT 'range | up_to | from | negotiable | unknown | missing',
    salary_min       BIGINT    COMMENT 'theo đơn vị salary_currency',
    salary_max       BIGINT,
    salary_currency  STRING    COMMENT 'VND | USD',
    locations        ARRAY<STRING>,
    crawled_at       TIMESTAMP,
    ingest_date      DATE,
    _processed_at    TIMESTAMP
)
USING iceberg
PARTITIONED BY (ingest_date)
"""


def build_silver(bronze: DataFrame) -> DataFrame:
    """Hàm thuần biến đổi (không đọc/ghi): dễ test, dễ tái sử dụng."""
    latest_first = Window.partitionBy("job_id").orderBy(F.col("crawled_at").desc(), F.col("_ingested_at").desc())
    salary = parse_salary(F.col("salary_raw"))
    return (
        bronze
        .filter(F.col("job_id").isNotNull() & F.col("title").isNotNull())
        .withColumn("_rn", F.row_number().over(latest_first))
        .filter(F.col("_rn") == 1)                                   # khử trùng: 1 job_id / 1 ngày
        .select(
            "job_id",
            "source",
            "url",
            clean_text(F.col("title")).alias("title"),
            clean_text(F.col("company")).alias("company"),
            "salary_raw",
            salary["salary_type"].alias("salary_type"),
            salary["salary_min"].alias("salary_min"),
            salary["salary_max"].alias("salary_max"),
            salary["salary_currency"].alias("salary_currency"),
            parse_locations(F.col("location_raw")).alias("locations"),
            F.col("crawled_at").try_cast("timestamp").alias("crawled_at"),
            "ingest_date",
            F.current_timestamp().alias("_processed_at"),
        )
    )


def check_quality(df: DataFrame) -> None:
    """Kiểm tra chất lượng dữ liệu: lỗi nghiêm trọng thì DỪNG, lỗi nhẹ thì CẢNH BÁO."""
    stats = df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("job_id").alias("ids"),
        F.count_if(F.col("crawled_at").isNull()).alias("bad_time"),
        F.count_if(F.col("salary_type") == "unknown").alias("bad_salary"),
        F.count_if(F.size("locations") == 0).alias("no_location"),
    ).first()
    log.info("DQ: %s", stats.asDict())
    if stats.rows == 0:
        raise ValueError("Silver rỗng")
    if stats.rows != stats.ids:
        raise ValueError("Trùng job_id trong cùng một ngày")
    if stats.bad_time > 0:
        raise ValueError(f"{stats.bad_time} dòng có crawled_at không hợp lệ")
    if stats.bad_salary > 0:
        log.warning("%d dòng có định dạng lương chưa nhận diện được (salary_type=unknown)", stats.bad_salary)
    if stats.no_location > 0:
        log.warning("%d dòng không có địa điểm", stats.no_location)


def main(ingest_date: str) -> None:
    spark = get_spark("silver-careerviet")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS silver")
        spark.sql(DDL)
        bronze = spark.table(BRONZE).where(F.col("ingest_date") == F.lit(ingest_date).cast("date"))
        silver = build_silver(bronze).cache()
        check_quality(silver)
        silver.writeTo(SILVER).overwritePartitions()
        log.info("Đã ghi %d dòng vào %s (ingest_date=%s)", silver.count(), SILVER, ingest_date)
    finally:
        spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Cách dùng: python -m src.transform.silver_jobs YYYY-MM-DD")
    main(sys.argv[1])
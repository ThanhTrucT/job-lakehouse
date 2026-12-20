"""Landing (JSONL trên S3) → Bronze (bảng Iceberg).

Chạy:  python -m src.transform.bronze_jobs 2026-12-16
"""
import logging
import os
import sys

from pyspark.sql import functions as F

from src.utils.spark_session import get_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bronze")

TABLE = "bronze.careerviet_jobs"

# Schema cố định cho dữ liệu thô: mọi trường là STRING, chưa ép kiểu (việc của Silver)
RAW_SCHEMA = (
    "source STRING, job_id STRING, url STRING, title STRING, company STRING, "
    "salary_raw STRING, location_raw STRING, crawled_at STRING"
)

DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    source        STRING,
    job_id        STRING,
    url           STRING,
    title         STRING,
    company       STRING,
    salary_raw    STRING,
    location_raw  STRING,
    crawled_at    STRING,
    ingest_date   DATE      COMMENT 'ngày dữ liệu được đưa vào landing',
    _source_file  STRING    COMMENT 'file landing nguồn',
    _ingested_at  TIMESTAMP COMMENT 'thời điểm nạp vào Bronze'
)
USING iceberg
PARTITIONED BY (ingest_date)
"""


def main(ingest_date: str) -> None:
    spark = get_spark("bronze-careerviet")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS bronze")
        spark.sql(DDL)

        path = f"s3a://{os.environ['S3_BUCKET']}/landing/careerviet/ingest_date={ingest_date}/"
        df = (
            spark.read.schema(RAW_SCHEMA).json(path)
            .withColumn("ingest_date", F.lit(ingest_date).cast("date"))
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        n = df.count()
        if n == 0:
            raise ValueError(f"Không có dữ liệu ở {path}")

        # Ghi đè ĐÚNG partition ngày này → chạy lại bao nhiêu lần cũng không trùng
        df.writeTo(TABLE).overwritePartitions()
        log.info("Đã ghi %d dòng vào %s (ingest_date=%s)", n, TABLE, ingest_date)
    finally:
        spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Cách dùng: python -m src.transform.bronze_jobs YYYY-MM-DD")
    main(sys.argv[1])
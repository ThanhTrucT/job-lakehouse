"""Gold (Iceberg) → PostgreSQL (database phục vụ dashboard).

Chạy:  python -m src.serve.export_gold_to_postgres
"""
import logging
import os

from src.utils.spark_session import get_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("export")

TABLES = ["fact_job_posting", "dim_company", "bridge_job_location", "agg_location_daily"]
TARGET_SCHEMA = os.environ.get("ANALYTICS_SCHEMA", "gold")


def jdbc_url() -> str:
    return f"jdbc:postgresql://postgres:5432/{os.environ.get('ANALYTICS_DB', 'analytics')}"


def run_sql(spark, sql: str) -> None:
    """Chạy 1 câu SQL trực tiếp trên Postgres qua JDBC (dùng driver Java đã có sẵn trong Spark)."""
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", os.environ["POSTGRES_USER"])
    props.setProperty("password", os.environ["POSTGRES_PASSWORD"])
    # Gọi thẳng driver: jar do Spark nạp động nên DriverManager của Java không tự thấy
    conn = jvm.org.postgresql.Driver().connect(jdbc_url(), props)
    try:
        conn.createStatement().execute(sql)
    finally:
        conn.close()


def main() -> None:
    spark = get_spark("export-gold-postgres")
    try:
        run_sql(spark, f"CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA}")
        for name in TABLES:
            df = spark.table(f"gold.{name}")
            (df.write.format("jdbc")
               .option("url", jdbc_url())
               .option("dbtable", f"{TARGET_SCHEMA}.{name}")
               .option("user", os.environ["POSTGRES_USER"])
               .option("password", os.environ["POSTGRES_PASSWORD"])
               .option("driver", "org.postgresql.Driver")
               .option("truncate", "true")          # overwrite = xóa dữ liệu cũ, GIỮ cấu trúc bảng
               .mode("overwrite")
               .save())
            log.info("Đã xuất gold.%s → %s.%s (%d dòng)", name, TARGET_SCHEMA, name, df.count())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
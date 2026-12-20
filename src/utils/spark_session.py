"""SparkSession dùng chung: đọc/ghi S3 (s3a) + Iceberg catalog (JDBC trên PostgreSQL)."""
import glob
import os
import re

from pyspark.sql import SparkSession

ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"   # PHẢI khớp Spark 4.1 / Scala 2.13
POSTGRES_JDBC = "org.postgresql:postgresql:42.7.15"
CATALOG = "lakehouse"


def _hadoop_version() -> str:
    """Tự đọc phiên bản Hadoop đi kèm Spark (từ tên file jar), để hadoop-aws luôn khớp."""
    spark_home = os.environ.get("SPARK_HOME", "/usr/local/spark")
    jars = glob.glob(os.path.join(spark_home, "jars", "hadoop-client-api-*.jar"))
    if not jars:
        raise RuntimeError(f"Không tìm thấy hadoop-client-api trong {spark_home}/jars")
    return re.search(r"hadoop-client-api-(.+)\.jar$", jars[0]).group(1)


def get_spark(app_name: str = "job-lakehouse") -> SparkSession:
    packages = ",".join([f"org.apache.hadoop:hadoop-aws:{_hadoop_version()}", ICEBERG, POSTGRES_JDBC])
    cat = f"spark.sql.catalog.{CATALOG}"
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", packages)
        .config("spark.jars.ivy", "/home/jovyan/.ivy2")
        # --- Kho S3 (RustFS) ---
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        # --- Iceberg ---
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{cat}.type", "jdbc")
        .config(f"{cat}.uri", os.environ["CATALOG_JDBC_URI"])
        .config(f"{cat}.jdbc.user", os.environ["POSTGRES_USER"])
        .config(f"{cat}.jdbc.password", os.environ["POSTGRES_PASSWORD"])
        .config(f"{cat}.warehouse", f"s3a://{os.environ['S3_BUCKET']}/warehouse")
        .config(f"{cat}.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")   # đọc/ghi file qua s3a
        .config("spark.sql.defaultCatalog", CATALOG)
        .getOrCreate()
    )
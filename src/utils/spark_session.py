"""Tạo SparkSession có cấu hình đọc/ghi kho S3 (RustFS) qua s3a://."""
import os

from pyspark.sql import SparkSession

HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.5.0"   # PHẢI khớp phiên bản Hadoop của Spark


def get_spark(app_name: str = "job-lakehouse") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # Tự tải hadoop-aws + AWS SDK bundle (lần đầu ~700 MB), lưu vào Ivy cache
        .config("spark.jars.packages", HADOOP_AWS)
        .config("spark.jars.ivy", "/home/jovyan/.ivy2")
        # Kết nối kho S3
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
        # Cài đặt cho kho S3 không phải AWS (theo tài liệu Hadoop "third party stores")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")        # bucket nằm trong đường dẫn
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")     # bắt buộc có, giá trị gì cũng được
        .config("spark.hadoop.fs.s3a.create.conditional.enabled", "false")
        .getOrCreate()
    )
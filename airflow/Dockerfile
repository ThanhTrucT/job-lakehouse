FROM apache/airflow:3.4.1-python3.12

# Thư viện mà các task crawl/upload/spark_exec cần.
# Giữ nguyên apache-airflow đúng phiên bản của image (khuyến nghị trong tài liệu Airflow).
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    requests beautifulsoup4 lxml jsonschema boto3 python-dotenv docker
"""Pipeline hằng ngày: crawl CareerViet → upload landing → Bronze → Silver → Gold → Postgres (dashboard)."""
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="careerviet_daily",
    schedule="0 8 * * *",                                           # 08:00 mỗi ngày
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Ho_Chi_Minh"),  # tính theo giờ Việt Nam
    catchup=False,                                                  # không chạy bù các ngày đã qua
    max_active_runs=1,                                              # không cho 2 lần chạy chồng nhau
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["careerviet", "lakehouse"],
    doc_md=__doc__,
)
def careerviet_daily():
    # Import BÊN TRONG task: dag-processor đọc file DAG thường xuyên, import nặng ở đầu file sẽ làm chậm

    @task
    def crawl() -> str:
        from src.extract.crawler import main
        return main()                       # trả về ingest_date → XCom

    @task
    def upload(ingest_date: str) -> str:
        from src.load.upload_landing import main
        main()
        return ingest_date

    @task
    def bronze(ingest_date: str) -> str:
        from src.orchestration.spark_exec import run_in_spark
        run_in_spark("src.transform.bronze_jobs", ingest_date)
        return ingest_date

    @task
    def silver(ingest_date: str) -> str:
        from src.orchestration.spark_exec import run_in_spark
        run_in_spark("src.transform.silver_jobs", ingest_date)
        return ingest_date

    @task
    def gold(ingest_date: str) -> str:
        from src.orchestration.spark_exec import run_in_spark
        run_in_spark("src.transform.gold_jobs")
        return ingest_date

    @task
    def export_postgres(ingest_date: str) -> None:
        from src.orchestration.spark_exec import run_in_spark
        run_in_spark("src.serve.export_gold_to_postgres")

    # Nối thứ tự: đầu ra của task trước là đầu vào của task sau
    export_postgres(gold(silver(bronze(upload(crawl())))))


careerviet_daily()

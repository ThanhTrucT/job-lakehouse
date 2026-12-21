"""Chạy một job PySpark bên trong container "spark" qua Docker API (dùng từ Airflow)."""
import logging

import docker

log = logging.getLogger(__name__)

SPARK_CONTAINER = "spark"
PROJECT_DIR = "/home/jovyan/work/job-lakehouse"
SPARK_ENV = "source /usr/local/bin/before-notebook.d/10spark-config.sh"


def run_in_spark(module: str, *args: str) -> None:
    cmd = ["bash", "-c", f"{SPARK_ENV} && python -m {module} {' '.join(args)}"]
    api = docker.from_env().api
    exec_id = api.exec_create(SPARK_CONTAINER, cmd, workdir=PROJECT_DIR)["Id"]

    # Đẩy log của Spark vào log của task Airflow, từng dòng
    buffer = ""
    for chunk in api.exec_start(exec_id, stream=True):
        buffer += chunk.decode("utf-8", errors="replace")
        *lines, buffer = buffer.split("\n")
        for line in lines:
            log.info(line)
    if buffer:
        log.info(buffer)

    exit_code = api.exec_inspect(exec_id)["ExitCode"]
    if exit_code != 0:
        raise RuntimeError(f"{module} {' '.join(args)} thất bại (exit code {exit_code})")
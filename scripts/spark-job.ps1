# Chạy một job PySpark bên trong container "spark".
# Ví dụ:  .\scripts\spark-job.ps1 src.transform.silver_jobs 2026-12-16
param(
    [Parameter(Mandatory = $true)][string]$Module,
    [Parameter(ValueFromRemainingArguments = $true)][string[]]$JobArgs
)
$cmd = "source /usr/local/bin/before-notebook.d/10spark-config.sh && python -m $Module $($JobArgs -join ' ')"
docker exec -w /home/jovyan/work/job-lakehouse spark bash -c $cmd
exit $LASTEXITCODE
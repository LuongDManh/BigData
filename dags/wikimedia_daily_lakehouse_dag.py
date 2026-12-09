"""
Airflow DAG: Wikimedia Daily Lakehouse Pipeline (aligned with implementation_plan.md v5).
Executes Spark batch jobs cleanly inside `deploy/spark-batch-runner` (which has Spark 3.5.3,
/opt/bdsp mounted, PYTHONPATH=/opt/bdsp, S3_* & Lakekeeper REST Catalog env vars, and 1.28Gi RAM).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "bdsp-team",
    "depends_on_past": True,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

SPARK_EXEC = (
    "kubectl -n bdsp exec deploy/spark-batch-runner -- /opt/spark/bin/spark-submit "
    "--master spark://spark-master.bdsp.svc.cluster.local:7077 "
    "--conf spark.driver.host=spark-master.bdsp.svc.cluster.local "
    "--conf spark.driver.bindAddress=0.0.0.0 "
    "--driver-memory 1024m --executor-memory 5g --executor-cores 2"
)

# Historical dates use `airflow dags backfill -s 2024-08-16 -e 2024-09-15 wikimedia_daily_lakehouse_pipeline`
with DAG(
    dag_id="wikimedia_daily_lakehouse_pipeline",
    default_args=DEFAULT_ARGS,
    description="Daily Bronze -> Silver -> EC -> Gold -> Idempotent ClickHouse cutoff_T orchestration",
    schedule="@daily",
    start_date=datetime(2024, 6, 17),
    end_date=datetime(2024, 9, 15),
    catchup=False,
    max_active_runs=1,
    tags=["bdsp", "lakehouse", "wikimedia"],
) as dag:

    download_bronze_day = BashOperator(
        task_id="download_bronze_day",
        bash_command=(
            "python3 /opt/bdsp/src/ingestion/wikimedia_downloader.py "
            "--start-date {{ ds }} --end-date {{ ds }} --workers 4"
        ),
    )

    etl_bronze_to_silver_day = BashOperator(
        task_id="etl_bronze_to_silver_day",
        bash_command=(
            f"{SPARK_EXEC} /opt/bdsp/src/processing/batch_bronze_to_silver_daily.py "
            "--start-date {{ ds }} --end-date {{ ds }}"
        ),
    )

    seal_bronze_ec_and_verify = BashOperator(
        task_id="seal_bronze_ec_and_verify",
        bash_command=(
            "kubectl -n bdsp exec -i deploy/seaweedfs-filer -- weed shell "
            "-master=seaweedfs-master-0.bdsp.svc.cluster.local:9333 "
            "<<< $'lock\\nec.encode -collection=bronze -fullPercent=95 -quietFor=1h\\nec.balance -collection=bronze\\nunlock' "
            "&& python3 /opt/bdsp/src/ingestion/verify_ec_md5.py "
            "--prefix pageviews/year={{ ds[:4] }}/month={{ ds[5:7] }}/day={{ ds[8:10] }}/"
        ),
    )

    gold_and_clickhouse_sync = BashOperator(
        task_id="gold_and_clickhouse_sync",
        bash_command=(
            f"{SPARK_EXEC} /opt/bdsp/src/processing/batch_silver_to_gold.py "
            "--export-start-ts '{{ ds }} 00:00:00' "
            "--cutoff-ts '{{ var.value.get(\"lambda_cutoff_ts\", next_ds + \" 00:00:00\") }}'"
        ),
    )

    iceberg_maintenance = BashOperator(
        task_id="iceberg_compaction_and_expire",
        bash_command=(
            f"{SPARK_EXEC} /opt/bdsp/src/processing/iceberg_maintenance.py "
            "--table silver.pageviews_hourly --retain-last 3"
        ),
    )

    download_bronze_day >> etl_bronze_to_silver_day >> seal_bronze_ec_and_verify >> gold_and_clickhouse_sync >> iceberg_maintenance

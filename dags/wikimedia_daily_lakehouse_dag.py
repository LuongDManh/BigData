"""
Airflow DAGs: Wikimedia 1-Year Lakehouse Pipeline (aligned with implementation_plan.md v7).
1. `wikimedia_daily_lakehouse_pipeline`: Daily incremental Bronze (--workers 2, <=3/IP) -> Silver -> EC -> Compaction.
   Decoupled from full-year Gold ACF computation so historical backfills never recompute 1-year ACF per day!
2. `wikimedia_full_gold_and_serving_sync`: Triggered once after backfill (or on-demand) to compute 1-year
   Gold Z-scores, dense ACF (>=240 active hours), attention profiles, and idempotently sync ClickHouse (< cutoff_T).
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
    "--driver-memory 2g --executor-memory 10g --executor-cores 2 "
    "--conf spark.sql.shuffle.partitions=16"
)

with DAG(
    dag_id="wikimedia_daily_lakehouse_pipeline",
    default_args=DEFAULT_ARGS,
    description="Daily incremental Bronze (--workers 2) -> Silver -> SeaweedFS EC 10+4 -> Iceberg maintenance",
    schedule="@daily",
    start_date=datetime(2023, 9, 16),
    end_date=datetime(2024, 9, 15),
    catchup=False,
    max_active_runs=1,
    tags=["bdsp", "lakehouse", "wikimedia", "daily"],
) as daily_dag:

    download_bronze_day = BashOperator(
        task_id="download_bronze_day",
        bash_command=(
            "python3 /opt/bdsp/src/ingestion/wikimedia_downloader.py "
            "--start-date {{ ds }} --end-date {{ ds }} --workers 2"
        ),
    )

    etl_bronze_to_silver_day = BashOperator(
        task_id="etl_bronze_to_silver_day",
        bash_command=(
            f"{SPARK_EXEC} /opt/bdsp/src/processing/batch_bronze_to_silver_daily.py "
            "--start-date {{ ds }} --end-date {{ ds }} --batch-days 1"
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

    iceberg_maintenance = BashOperator(
        task_id="iceberg_compaction_and_expire",
        bash_command=(
            f"{SPARK_EXEC} /opt/bdsp/src/processing/iceberg_maintenance.py "
            "--table silver.pageviews_hourly --retain-last 3"
        ),
    )

    download_bronze_day >> etl_bronze_to_silver_day >> seal_bronze_ec_and_verify >> iceberg_maintenance


with DAG(
    dag_id="wikimedia_full_gold_and_serving_sync",
    default_args={**DEFAULT_ARGS, "depends_on_past": False},
    description="Full-year Gold Analytics (Z_diurnal, Z_daily, Dense ACF) & Idempotent ClickHouse Serving Export (< cutoff_T)",
    schedule=None,
    start_date=datetime(2024, 9, 15),
    catchup=False,
    max_active_runs=1,
    tags=["bdsp", "lakehouse", "gold", "clickhouse"],
) as gold_dag:

    gold_and_clickhouse_sync = BashOperator(
        task_id="gold_and_clickhouse_sync",
        bash_command=(
            f"{SPARK_EXEC} /opt/bdsp/src/processing/batch_silver_to_gold.py "
            "--cutoff-ts '{{ var.value.get(\"lambda_cutoff_ts\", \"2024-09-07 00:00:00\") }}'"
        ),
    )

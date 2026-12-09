"""
Airflow DAG: Wikimedia Daily Lakehouse Pipeline (aligned with implementation_plan.md v5).
Orchestrates scheduled batch tasks only (never processes individual streaming events):
  1. Download daily 24 hourly `.gz` dumps into isolated `s3://bronze` with MD5 check
  2. Incremental Daily Bronze -> Silver Iceberg `overwritePartitions` (shuffle < 1.5 GB)
  3. SeaweedFS `ec.encode -collection=bronze` + `ec.balance` + post-EC MD5 verification
  4. Silver -> Gold Attention Analytics + ClickHouse Batch Serving Export + advance `cutoff_T`
  5. Weekly Iceberg compaction (`rewrite_data_files`) & `expire_snapshots`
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

with DAG(
    dag_id="wikimedia_daily_lakehouse_pipeline",
    default_args=DEFAULT_ARGS,
    description="Daily Bronze -> Silver -> EC -> Gold -> ClickHouse cutoff_T orchestration",
    schedule="@daily",
    start_date=datetime(2024, 8, 16),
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
            "/opt/spark/bin/spark-submit "
            "--master spark://spark-master.bdsp.svc.cluster.local:7077 "
            "--driver-memory 1024m --executor-memory 5g --executor-cores 2 "
            "/opt/bdsp/src/processing/batch_bronze_to_silver_daily.py "
            "--start-date {{ ds }} --end-date {{ ds }}"
        ),
    )

    seal_bronze_ec_and_verify = BashOperator(
        task_id="seal_bronze_ec_and_verify",
        bash_command=(
            "kubectl -n bdsp exec deploy/seaweedfs-filer -- weed shell "
            "-master=seaweedfs-master-0.seaweedfs-master-hl.bdsp.svc.cluster.local:9333 "
            "<<< $'ec.encode -collection=bronze -fullPercent=95 -quietFor=1h\\nec.balance -collection=bronze' "
            "&& python3 /opt/bdsp/src/ingestion/verify_ec_md5.py "
            "--prefix pageviews/year={{ ds[:4] }}/month={{ ds[5:7] }}/day={{ ds[8:10] }}/"
        ),
    )

    gold_and_clickhouse_sync = BashOperator(
        task_id="gold_and_clickhouse_sync",
        bash_command=(
            "/opt/spark/bin/spark-submit "
            "--master spark://spark-master.bdsp.svc.cluster.local:7077 "
            "--driver-memory 1024m --executor-memory 5g --executor-cores 2 "
            "/opt/bdsp/src/processing/batch_silver_to_gold.py "
            "--cutoff-ts '{{ next_ds }} 00:00:00'"
        ),
    )

    iceberg_maintenance = BashOperator(
        task_id="iceberg_compaction_and_expire",
        bash_command=(
            "/opt/spark/bin/spark-sql "
            "--master spark://spark-master.bdsp.svc.cluster.local:7077 "
            "--driver-memory 1024m --executor-memory 4g "
            "-e \"CALL lakehouse.system.rewrite_data_files(table => 'silver.pageviews_hourly'); "
            "CALL lakehouse.system.expire_snapshots(table => 'silver.pageviews_hourly', retain_last => 3);\""
        ),
    )

    download_bronze_day >> etl_bronze_to_silver_day >> seal_bronze_ec_and_verify >> gold_and_clickhouse_sync >> iceberg_maintenance

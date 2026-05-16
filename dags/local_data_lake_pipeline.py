"""Airflow DAG template for the local data lake pipeline."""

from __future__ import annotations

from datetime import datetime

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:  # Airflow is optional for this scaffold.
    DAG = None
    BashOperator = None


if DAG is not None and BashOperator is not None:
    with DAG(
        dag_id="local_data_lake_pipeline",
        start_date=datetime(2024, 1, 1),
        schedule=None,
        catchup=False,
        tags=["local", "data-lake"],
    ) as dag:
        generate_events = BashOperator(
            task_id="generate_events",
            bash_command=(
                "python -m cloud_data_lake_pipeline.data.generate_events "
                "--output data/lake/bronze/events.jsonl "
                "--days 7 "
                "--devices 20 "
                "--random-state 42"
            ),
        )

        bronze_to_silver = BashOperator(
            task_id="bronze_to_silver",
            bash_command=(
                "python -m cloud_data_lake_pipeline.pipeline.bronze_to_silver "
                "--input data/lake/bronze/events.jsonl "
                "--silver-output data/lake/silver/events.parquet "
                "--rejected-output data/lake/silver/rejected_events.parquet"
            ),
        )

        silver_to_gold = BashOperator(
            task_id="silver_to_gold",
            bash_command=(
                "python -m cloud_data_lake_pipeline.pipeline.silver_to_gold "
                "--input data/lake/silver/events.parquet "
                "--output data/lake/gold/daily_device_summary.parquet"
            ),
        )

        quality_report = BashOperator(
            task_id="quality_report",
            bash_command=(
                "python -m cloud_data_lake_pipeline.quality.run_quality_report "
                "--lake-root data/lake "
                "--reports-dir reports/metrics"
            ),
        )

        generate_events >> bronze_to_silver >> silver_to_gold >> quality_report
else:
    dag = None

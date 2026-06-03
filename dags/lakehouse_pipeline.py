from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    "owner": "mani",
    "start_date": datetime(2026, 1, 1)
}

with DAG(
    dag_id="lakehouse_pipeline",
    default_args=default_args,
    schedule=None,
    catchup=False
) as dag:

    bronze_task = BashOperator(
        task_id="bronze_ingestion",
        bash_command="""
        docker exec spark /opt/spark/bin/spark-submit \
        --packages io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4 \
        /jobs/bronze_ingestion_framework.py
        """
    )

    silver_task = BashOperator(
        task_id="silver_transformation",
        bash_command="""
        docker exec spark /opt/spark/bin/spark-submit \
        --packages io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4 \
        /jobs/silver_transformation_framework.py
        """
    )

    gold_task = BashOperator(
        task_id="gold_transformation",
        bash_command="""
        docker exec spark /opt/spark/bin/spark-submit \
        --packages io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4 \
        /jobs/gold_transformation_framework.py
        """
    )

    bronze_task >> silver_task >> gold_task
"""DAG Airflow de recalcul retail : sonde, Spark, validation, cohérence."""
from __future__ import annotations
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

def _raw_available() -> bool:
    from lambda_arch.batch_layer.validate import raw_available
    return raw_available()

def _validate() -> None:
    from lambda_arch.batch_layer.validate import validate_batch_views
    validate_batch_views()

def _dependencies():
    default_args = {"owner": "lambda", "retries": 1, "retry_delay": timedelta(minutes=1)}
    with DAG(dag_id="lambda_batch_layer", description="Recalcul retail depuis le master Avro", start_date=datetime(2024, 1, 1), schedule="*/10 * * * *", catchup=False, max_active_runs=1, default_args=default_args, tags=["lambda", "retail"]) as dag:
        start = EmptyOperator(task_id="start")
        wait_raw = PythonSensor(task_id="wait_master_dataset", python_callable=_raw_available, poke_interval=30, timeout=600, mode="reschedule")
        run_batch = BashOperator(task_id="spark_batch", bash_command="python -m lambda_arch.batch_layer.batch_job", execution_timeout=timedelta(minutes=20))
        validate = PythonOperator(task_id="validate_views", python_callable=_validate)
        consistency = BashOperator(task_id="measure_consistency", bash_command="python -m lambda_arch.serving_layer.consistency")
        done = EmptyOperator(task_id="done")
        start >> wait_raw >> run_batch >> validate >> consistency >> done
    return dag

dag = _dependencies()

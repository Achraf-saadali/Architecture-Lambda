"""DAG Airflow : automatisation de la batch layer.

    attendre le master dataset -> recalcul Spark -> validation -> mesure de cohérence

Airflow ne traite aucune donnée lui-même : il orchestre. Chaque tâche appelle le
même code que celui qu'on lancerait à la main (python -m lambda_arch...), ce qui
rend le pipeline facile à tester hors Airflow.

Cadence : toutes les 10 minutes. Le batch est volontairement plus lent que la
speed layer : c'est la contrepartie de son exactitude.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

from lambda_arch.datasets import DATASETS


def _raw_available(dataset: str) -> bool:
    """Import the Parquet validation module only inside the sensor call."""
    from lambda_arch.batch_layer.validate import raw_available

    return raw_available(dataset)


def _validate_batch_views(dataset: str) -> None:
    """Import validation dependencies only when the validation task runs."""
    from lambda_arch.batch_layer.validate import validate_batch_views

    validate_batch_views(dataset)

default_args = {
    "owner": "lambda",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="lambda_batch_layer",
    description="Recalcul batch des vues Parquet depuis le master dataset Avro",
    start_date=datetime(2024, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,          # on recalcule toujours depuis le master dataset : rien à rattraper
    max_active_runs=1,      # jamais deux recalculs simultanés sur les mêmes dossiers
    default_args=default_args,
    tags=["lambda", "batch"],
) as dag:
    start = EmptyOperator(task_id="start")
    done = EmptyOperator(task_id="done")

    for name in DATASETS:
        # 1) Le master dataset contient-il des fichiers Avro ? Sinon on attend.
        wait_raw = PythonSensor(
            task_id=f"wait_master_dataset_{name}",
            python_callable=_raw_available,
            op_kwargs={"dataset": name},
            poke_interval=30,
            timeout=600,
            mode="reschedule",  # libère le worker entre deux vérifications
        )
        # 2) Recalcul complet des vues avec Spark (code partagé avec la speed layer).
        run_batch = BashOperator(
            task_id=f"spark_batch_{name}",
            bash_command=f"python -m lambda_arch.batch_layer.batch_job --dataset {name}",
            execution_timeout=timedelta(minutes=20),
        )
        # 3) Contrôles : vue non vide, clés uniques, aucune fenêtre au-delà du cutoff.
        validate = PythonOperator(
            task_id=f"validate_views_{name}",
            python_callable=_validate_batch_views,
            op_kwargs={"dataset": name},
        )
        # 4) Compare batch et speed, et historise l'écart pour le tableau de bord.
        consistency = BashOperator(
            task_id=f"measure_consistency_{name}",
            bash_command=f"python -m lambda_arch.serving_layer.consistency --dataset {name}",
        )
        start >> wait_raw >> run_batch >> validate >> consistency >> done

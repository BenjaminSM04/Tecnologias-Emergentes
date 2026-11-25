"""
DAG de orquestacion del pipeline del catalogo de streaming.

Flujo:  etl_pandas  ->  eda  ->  train_model  ->  validate_model
TODO (Persona 3):
  - Ajustar PROJECT_DIR a la ruta donde se monta el repositorio en el contenedor de Airflow.
  - Agregar la tarea de Spark (Persona 2) cuando este lista: python spark/etl_spark.py
  - (Opcional) tarea que recargue la API o construya la imagen Docker.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_DIR = "/opt/project"  # TODO: ruta del repo montado en el contenedor
MIN_F1_MACRO = 0.60           # umbral minimo de calidad del modelo


def validate_model() -> None:
    metrics = json.loads(Path(PROJECT_DIR, "models", "metrics.json").read_text())
    f1 = metrics["best_metrics"]["f1_macro"]
    if f1 < MIN_F1_MACRO:
        raise ValueError(f"Modelo rechazado: F1-macro {f1} < {MIN_F1_MACRO}")
    print(f"Modelo aprobado: {metrics['best_model']} F1-macro={f1}")


default_args = {"owner": "equipo", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="streaming_catalog_pipeline",
    description="ETL + EDA + entrenamiento y validacion del modelo de audiencia",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    tags=["streaming", "etl", "ml"],
) as dag:
    etl = BashOperator(task_id="etl_pandas", bash_command=f"cd {PROJECT_DIR} && python src/etl/etl_pandas.py")
    eda = BashOperator(task_id="eda", bash_command=f"cd {PROJECT_DIR} && python src/eda/eda.py")
    train = BashOperator(task_id="train_model", bash_command=f"cd {PROJECT_DIR} && python src/ml/train.py")
    validate = PythonOperator(task_id="validate_model", python_callable=validate_model)

    etl >> eda >> train >> validate

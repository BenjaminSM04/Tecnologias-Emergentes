"""
DAG de orquestacion del pipeline del catalogo de streaming.

Flujo:  check_raw_data  ->  etl_pandas  ->  eda  ->  train_model  ->  validate_model

- El repositorio se monta en el contenedor de Airflow en PROJECT_DIR (ver airflow/docker-compose.yaml).
- train_model registra cada experimento en MLflow (MLFLOW_TRACKING_URI=http://mlflow:5000).
- validate_model actua como "quality gate": falla si el mejor modelo no alcanza MIN_F1_MACRO.

Pendiente (Persona 2): cuando exista spark/etl_spark.py y la imagen de Airflow tenga PySpark + Java,
agregar  spark_etl = BashOperator(task_id="etl_spark", bash_command=f"cd {PROJECT_DIR} && python spark/etl_spark.py")
y encadenarla despues de etl_pandas.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/project")  # ruta del repo montado en el contenedor
MIN_F1_MACRO = 0.60                                       # umbral minimo de calidad del modelo


def check_raw_data() -> None:
    raw = Path(PROJECT_DIR, "data", "raw", "netflix_titles.csv")
    if not raw.exists():
        raise FileNotFoundError(f"Dataset crudo no encontrado: {raw}")
    print(f"Dataset crudo OK: {raw} ({raw.stat().st_size / 1024:.0f} KB)")


def validate_model() -> None:
    metrics = json.loads(Path(PROJECT_DIR, "models", "metrics.json").read_text())
    f1 = metrics["best_metrics"]["f1_macro"]
    if f1 < MIN_F1_MACRO:
        raise ValueError(f"Modelo rechazado: F1-macro {f1} < {MIN_F1_MACRO}")
    print(f"Modelo aprobado: {metrics['best_model']} F1-macro={f1}")


default_args = {"owner": "equipo", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="streaming_catalog_pipeline",
    description="ETL + EDA + entrenamiento (MLflow) y validacion del modelo de audiencia",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    tags=["streaming", "etl", "ml", "mlops"],
) as dag:
    check = PythonOperator(task_id="check_raw_data", python_callable=check_raw_data)
    etl = BashOperator(task_id="etl_pandas", bash_command=f"cd {PROJECT_DIR} && python src/etl/etl_pandas.py")
    eda = BashOperator(task_id="eda", bash_command=f"cd {PROJECT_DIR} && python src/eda/eda.py")
    train = BashOperator(task_id="train_model", bash_command=f"cd {PROJECT_DIR} && python src/ml/train.py")
    validate = PythonOperator(task_id="validate_model", python_callable=validate_model)

    check >> etl >> eda >> train >> validate

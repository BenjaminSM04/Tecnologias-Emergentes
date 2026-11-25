# Persona 3 — Orquestación con Apache Airflow + MLOps

**Objetivo:** automatizar el pipeline ETL → entrenamiento → validación del modelo.

## Pasos

1. Levantar Airflow con Docker (guía oficial):
   https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html
   - Descargar el `docker-compose.yaml` oficial en `airflow/`
   - Montar el repo en el contenedor (en `volumes`): `../:/opt/project`
   - Agregar dependencias con `_PIP_ADDITIONAL_REQUIREMENTS: "scikit-learn==1.9.1 pyarrow seaborn tabulate"`
2. Completar el DAG `dags/streaming_pipeline_dag.py` (ya tiene la estructura, revisar los `TODO`).
3. Abrir http://localhost:8080 (usuario/clave `airflow`), activar el DAG y ejecutarlo.

## MLOps con MLflow
1. `pip install mlflow`
2. En `src/ml/train.py`, dentro del bucle de modelos:
   ```python
   import mlflow
   mlflow.set_experiment("streaming-audience")
   with mlflow.start_run(run_name=name):
       mlflow.log_params(clf.get_params())
       mlflow.log_metrics(results[name])
       mlflow.sklearn.log_model(pipe, "model")
   ```
3. Ver los experimentos: `mlflow ui` → http://localhost:5000

## Evidencias
Capturas del DAG ejecutado (todas las tareas en verde) y de la UI de MLflow en `evidencias/`.

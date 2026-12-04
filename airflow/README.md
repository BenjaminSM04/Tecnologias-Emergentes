# Persona 3 — Orquestación con Apache Airflow + MLOps

**Objetivo:** automatizar el pipeline ETL → entrenamiento → validación del modelo y registrar los experimentos con MLflow.

## Archivos

| Archivo | Descripción |
|---|---|
| `docker-compose.yaml` | Compose oficial de Airflow 3.4.0 adaptado: repo montado en `/opt/project`, ejemplos desactivados y servidor **MLflow** agregado |
| `Dockerfile` | Imagen extendida de Airflow con scikit-learn, pyarrow, seaborn, tabulate y el cliente de MLflow (recomendación oficial en lugar de `_PIP_ADDITIONAL_REQUIREMENTS`, que reinstala en cada arranque) |
| `dags/streaming_pipeline_dag.py` | DAG `streaming_catalog_pipeline`: `check_raw_data → etl_pandas → eda → train_model → validate_model` |

## Levantar Airflow

```bash
cd airflow
docker compose build            # imagen streaming-airflow:3.4.0
docker compose up airflow-init  # migra la base de datos y crea el usuario airflow/airflow
docker compose up -d
```

- Airflow: http://localhost:8080 (usuario/clave `airflow`). Activar el DAG `streaming_catalog_pipeline` y ejecutarlo (▶).
- MLflow: http://localhost:5000 → experimento `streaming-audience`.
- El puerto 8080 también lo usa el `docker-compose.yml` de la raíz (dashboard): no levantar ambos a la vez.
- Apagar: `docker compose down` (agregar `-v` para borrar la base de datos de Airflow y los runs de MLflow).

## MLOps con MLflow

`src/ml/train.py` registra cada modelo candidato como un *run* en el experimento `streaming-audience`:
parámetros del clasificador, tamaño de train/test, métricas (`accuracy`, `f1_macro`, `f1_weighted`,
`train_seconds`) y el pipeline entrenado como artefacto (`mlflow.sklearn.log_model`).

- Dentro de Airflow usa el servidor `MLFLOW_TRACKING_URI=http://mlflow:5000`.
- Fuera de Airflow (`python src/ml/train.py`) guarda los runs localmente; si MLflow no está instalado, el
  entrenamiento funciona igual y omite el registro.

## Evidencias
Capturas del DAG ejecutado (todas las tareas en verde) y de la UI de MLflow en `evidencias/`.

# Plan de trabajo — División en 3 personas

La **Persona 1** construye la base funcional de la aplicación (ya está en el repositorio).
Las **Personas 2 y 3** completan el proyecto con partes independientes y acotadas, que se apoyan
en lo que ya funciona. Cada parte tiene una carpeta propia con un `README.md` de instrucciones paso a paso.

| | Persona 1 — Base de la aplicación ✅ | Persona 2 — Big Data | Persona 3 — Cloud y MLOps |
|---|---|---|---|
| Tema | Datos, ML, API, Dashboard | Spark, HDFS, Hive | Kubernetes, Airflow, MLflow |
| Carpetas | `src/`, `api/`, `frontend/`, `models/`, `tests/` | `spark/`, `hadoop/` | `k8s/`, `airflow/` |
| Requisito del docente | Dataset ≥3000, EDA, modelo ML, dashboard, Docker | Pipeline ETL con Spark, almacenamiento distribuido HDFS/Hive | Kubernetes/Minikube, orquestación Airflow, MLOps |

---

## Persona 1 — Base de la aplicación (TERMINADO)

- [x] Dataset de 7.787 títulos en `data/raw/`
- [x] EDA / análisis preliminar: `src/eda/eda.py` → `docs/eda/EDA_REPORTE.md` + 8 gráficos
- [x] ETL con Pandas → Parquet: `src/etl/etl_pandas.py`
- [x] Modelo ML entrenado y evaluado: `src/ml/train.py` → `models/`
- [x] API REST FastAPI: `api/app/main.py` (estadísticas, catálogo, predicción)
- [x] Dashboard interactivo: `frontend/`
- [x] Dockerfiles + `docker-compose.yml`
- [x] Pruebas automáticas: `tests/test_api.py`

## Persona 2 — Big Data (Spark + HDFS + Hive)

Instrucciones detalladas: [`spark/README.md`](../spark/README.md) y [`hadoop/README.md`](../hadoop/README.md)

1. [ ] `spark/etl_spark.py`: replicar el ETL de `src/etl/etl_pandas.py` con **PySpark** y guardar en Parquet.
2. [ ] Medir y comparar tiempos Pandas vs Spark (guardar en `spark/spark_report.json`).
3. [ ] `hadoop/docker-compose.hadoop.yml`: levantar NameNode, DataNode y Hive.
4. [ ] Subir el Parquet a **HDFS** y crear una tabla externa en **Hive**.
5. [ ] `hadoop/consultas.sql`: 5 consultas analíticas (HiveQL / Spark SQL).
6. [ ] Capturas en `evidencias/` (HDFS UI, consultas Hive, ejecución Spark).

## Persona 3 — Cloud y MLOps (Kubernetes + Airflow + MLflow)

Instrucciones detalladas: [`k8s/README.md`](../k8s/README.md) y [`airflow/README.md`](../airflow/README.md)

1. [x] Manifiestos en `k8s/`: namespace, deployments y services (NodePort) de API y frontend.
2. [x] Desplegar en **Minikube** y verificar el dashboard.
3. [x] Completar el DAG `airflow/dags/streaming_pipeline_dag.py` (ETL → entrenamiento → validación).
4. [x] Levantar Airflow con Docker y ejecutar el DAG.
5. [x] Agregar registro de experimentos con **MLflow** en `src/ml/train.py` (MLOps).
6. [ ] Capturas en `evidencias/` (pods, servicios, DAG en verde, MLflow UI).

## Todos — Documento y defensa

- Diagramas **C4** (contexto, contenedores, componentes) en `docs/c4/`.
- Informe técnico (PDF): Cap. 1–2 → **30/11/2026**, Cap. 3–4 → **07/12/2026**.
- Presentación: máximo 15 min, demostración funcional, participan los 3 integrantes.

## Reglas de trabajo con Git

```bash
git checkout -b persona2-bigdata     # o persona3-cloud
git add . && git commit -m "feat: ..."
git push -u origin persona2-bigdata  # y abrir un Pull Request hacia main
```

- No subir archivos > 50 MB (logs, `mlruns/`, datos de HDFS).
- No modificar las carpetas de otra persona sin avisar.

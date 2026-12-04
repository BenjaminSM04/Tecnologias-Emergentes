# Evidencias de ejecución

| Archivo | Descripción | Persona |
|---|---|---|
| `dashboard_kpis.png` | Dashboard con KPIs y evolución por año | 1 |
| `dashboard_graficos.png` | Gráficos de tipo, audiencia, géneros y países | 1 |
| `prediccion_ml.png` | Predicción de audiencia con probabilidades y métricas del modelo | 1 |
| [`spark_ejecucion.png`](spark_ejecucion.png) | Salida de consola del ETL y comparación con Pandas | 2 |
| [`spark_ui.png`](spark_ui.png) | Trabajos completados en Spark UI | 2 |
| [`hdfs_catalogo.png`](hdfs_catalogo.png) | Explorador de HDFS con los fragmentos Parquet de Spark | 2 |
| [`hive_consultas_1_3.png`](hive_consultas_1_3.png) | Resultados de Beeline por tipo, país y año | 2 |
| [`hive_consultas_4_5.png`](hive_consultas_4_5.png) | Resultados de Beeline por audiencia y género | 2 |
| [`k8s_pods_svc.png`](k8s_pods_svc.png) | `kubectl get pods,svc -n streaming`: 2 réplicas de la API y el frontend en Running, Services NodePort 30800/30080 | 3 |
| [`k8s_dashboard.png`](k8s_dashboard.png) | Dashboard servido desde el clúster Minikube (`port-forward svc/frontend`) | 3 |
| [`airflow_dag_exito.png`](airflow_dag_exito.png) | DAG `streaming_catalog_pipeline` en Airflow: las 5 tareas en verde, 0 tareas y 0 runs fallidos | 3 |
| [`mlflow_experimentos.png`](mlflow_experimentos.png) | Experimento `streaming-audience` en MLflow: runs de `random_forest` y `logistic_regression` con `accuracy`, `f1_macro`, `f1_weighted` | 3 |

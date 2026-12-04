# Diagramas C4

Diagramas de arquitectura del Sistema de Analítica de Streaming según el modelo C4. Las fuentes son
PlantUML (`.puml`, librería estándar `C4`) y cada una tiene su imagen `.png` para el informe.

| Nivel | Fuente | Imagen | Contenido |
|---|---|---|---|
| 1 — Contexto | `01_contexto.puml` | `01_contexto.png` | Actores (administrador, analista), el sistema y el dataset externo |
| 2 — Contenedores | `02_contenedores.puml` | `02_contenedores.png` | Dashboard y API en Kubernetes; Airflow, ETL Pandas/Spark, entrenamiento y MLflow; almacenamiento Parquet, modelo y HDFS/Hive |
| 3 — Componentes (API) | `03_componentes_api.puml` | `03_componentes_api.png` | Rutas de salud, estadísticas, catálogo, predicción y métricas, y su acceso a datos/modelo |
| 3 — Componentes (pipeline) | `04_componentes_pipeline.puml` | `04_componentes_pipeline.png` | Tareas del DAG de Airflow y funciones extract/transform/load del ETL |

Los elementos de Spark y HDFS/Hive corresponden a la Persona 2 y reflejan el diseño planificado.

## Regenerar las imágenes

```bash
cd docs/c4
docker run --rm -v "$(pwd):/data" plantuml/plantuml -tpng /data/*.puml
```

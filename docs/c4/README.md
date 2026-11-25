# Diagramas C4

Colocar aquí los diagramas (PNG o PlantUML/Structurizr) para el informe:

1. **Contexto:** Administrador de catálogo / Analista → Sistema de Analítica de Streaming ← Dataset del catálogo.
2. **Contenedores:** Dashboard (Nginx) → API FastAPI → Parquet / HDFS-Hive; Spark ETL; Airflow; Modelo ML.
3. **Componentes:** dentro de la API (rutas de estadísticas, catálogo, predicción) y del pipeline ETL (extract, transform, load).

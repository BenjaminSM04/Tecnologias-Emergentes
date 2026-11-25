# Persona 2 — ETL distribuido con PySpark

**Objetivo:** replicar el ETL de `src/etl/etl_pandas.py` usando Apache Spark y comparar rendimiento.

## Pasos

1. Instalar PySpark (requiere Java 17):
   ```bash
   pip install pyspark==3.5.*
   ```
2. Crear `spark/etl_spark.py` con esta estructura:
   - `SparkSession.builder.appName("streaming-etl").getOrCreate()`
   - **Extract:** `spark.read.csv("data/raw/netflix_titles.csv", header=True, multiLine=True, escape='"')`
   - **Transform** (mismas reglas que la versión Pandas):
     - `dropDuplicates(["show_id"])`
     - `director`, `cast`, `country` nulos → `"Desconocido"` (`fillna`)
     - `date_added` → fecha con `to_date(trim(col), "MMMM d, yyyy")`, luego `year_added`, `month_added`
     - `duration` → `duration_value` y `duration_unit` con `regexp_extract`
     - `main_genre` y `main_country` con `split(col, ",")[0]`
     - `audience` con `when(...)` usando el mismo mapeo `AUDIENCE_MAP` de `etl_pandas.py`
   - **Load:** `df.write.mode("overwrite").parquet("data/processed/spark/catalog_clean")`
3. Medir el tiempo con `time.perf_counter()` y guardar `spark/spark_report.json`
   (`rows_in`, `rows_out`, `elapsed_seconds`) para comparar con `data/processed/etl_report.json`.
4. (Opcional) Agregar 3 consultas con Spark SQL: `df.createOrReplaceTempView("catalog")`.

## Evidencias
Captura de la consola con la ejecución y de la Spark UI (http://localhost:4040) en `evidencias/`.

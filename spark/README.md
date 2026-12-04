# Persona 2 — ETL distribuido con PySpark

El ETL lee `data/raw/netflix_titles.csv` y escribe Parquet Snappy en
`data/processed/spark/catalog_clean/`. Replica las dos reglas de deduplicación,
la imputación de ratings, la limpieza de nulos y las columnas derivadas de
`src/etl/etl_pandas.py`. Conserva el primer registro del CSV en cada deduplicación.

## Ejecutar con Docker

Desde la raíz del repositorio, con Docker Desktop en modo Linux:

```bash
docker build -t streaming-spark:local spark
docker run --rm -p 127.0.0.1:4040:4040 --mount "type=bind,source=$PWD,target=/proyecto" streaming-spark:local spark-submit --master "local[2]" --conf spark.sql.shuffle.partitions=4 spark/etl_spark.py --benchmark --ui-seconds 120
```

Durante la espera indicada por `--ui-seconds`, se puede inspeccionar la ejecución en
[Spark UI](http://localhost:4040). El valor predeterminado es cero.

Con Java 17 y Python en un entorno compatible también se puede ejecutar
`pip install pyspark==3.5.10 pandas==3.0.5 pyarrow==26.0.1` y usar el mismo
comando `spark-submit` fuera de Docker.

## Medición

`--benchmark` mide una ejecución de cada motor en el mismo entorno con
`time.perf_counter()`. Ambos tiempos cubren lectura del CSV, transformación y
escritura Parquet Snappy. El arranque de Spark se reporta aparte. La exportación a
CSV y la verificación posterior quedan fuera del cronómetro.

La verificación compara todas las columnas de los Parquet, ordenadas por
`show_id`, normalizando la representación de `date_added`. Spark almacena esa
columna como `DATE`. El [reporte](spark_report.json) registra los conteos, los
tiempos y el resultado de la comparación.

Con 7.787 registros de entrada, los dos motores generaron 7.786 filas y 24
columnas con los mismos valores. En esta ejecución local, Pandas tardó 0,290 s
y Spark 5,903 s de ETL, más 1,013 s de arranque. El ETL de Spark tardó 20,32
veces lo que tardó Pandas en este conjunto de datos.

Para publicar el Parquet en el clúster local y consultarlo, sigue
[las instrucciones de HDFS y Hive](../hadoop/README.md).

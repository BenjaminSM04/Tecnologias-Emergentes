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

## Benchmark de escalabilidad (Pandas vs PySpark)

`benchmark_escalabilidad.py` replica el catálogo (factores 1 a 200, hasta
1.557.400 registros) en 8 CSV, ejecuta cada ETL 3 veces en un proceso aislado y
registra la mediana del tiempo y el pico de RAM (incluida la JVM). Con el mayor
volumen repite Spark con 1, 2 y 4 núcleos, y con `--solo-memoria 400` compara
ambos motores con memoria limitada (Pandas con 4 GB, Spark con driver de 1 GB).

```bash
python spark/benchmark_escalabilidad.py                 # escala y núcleos
python spark/benchmark_escalabilidad.py --solo-memoria 400 --limite-gb 4
```

Resultados en [`benchmark_escalabilidad.json`](benchmark_escalabilidad.json) y
los gráficos `benchmark_tiempo.png`, `benchmark_memoria.png` y
`benchmark_nucleos.png`:

| Registros | Pandas (s) | Spark local[4] (s) | RAM Pandas (MB) | RAM Spark (MB) |
|---:|---:|---:|---:|---:|
| 7.787 | 0,23 | 8,95 | 183 | 758 |
| 389.350 | 5,36 | 19,30 | 995 | 1.964 |
| 1.557.400 | 22,00 | 39,95 | 2.809 | 5.433 |

- Spark con 1.557.400 registros: 79,4 s (1 núcleo), 55,0 s (2) y 38,3 s (4).
- 3.114.800 registros (1,15 GB de CSV): Pandas necesita 6,0 GB; con 4 GB falla
  por falta de memoria, mientras Spark con 1 GB de driver termina en 100 s.

Pandas es más rápido en un solo equipo con el volumen actual; Spark escala con
los núcleos y procesa datos que no caben en memoria. Por eso el DAG diario usa
Pandas y Spark queda como ruta de crecimiento hacia HDFS/Hive.

Para publicar el Parquet en el clúster local y consultarlo, sigue
[las instrucciones de HDFS y Hive](../hadoop/README.md).

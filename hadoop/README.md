# Persona 2 — Almacenamiento distribuido (HDFS + Hive)

El Compose levanta un NameNode, un DataNode, un metastore Hive con PostgreSQL y
HiveServer2. Usa las imágenes de [Big Data Europe](https://github.com/big-data-europe/docker-hive).
Los volúmenes de datos persisten al detener el clúster.

## Arrancar y cargar el catálogo

Desde la raíz del repositorio, genera primero el
[Parquet de Spark](../spark/README.md). Luego ejecuta:

```bash
docker compose -f hadoop/docker-compose.hadoop.yml up -d
docker compose -f hadoop/docker-compose.hadoop.yml exec -T namenode hdfs dfsadmin -safemode wait
docker compose -f hadoop/docker-compose.hadoop.yml exec -T namenode hdfs dfsadmin -report
docker compose -f hadoop/docker-compose.hadoop.yml cp data/processed/spark/catalog_clean namenode:/tmp/spark-catalog
docker compose -f hadoop/docker-compose.hadoop.yml exec -T namenode hdfs dfs -mkdir -p /data/streaming/catalog
docker compose -f hadoop/docker-compose.hadoop.yml exec -T namenode sh -c 'hdfs dfs -put -f /tmp/spark-catalog/part-*.parquet /data/streaming/catalog/ && rm -r /tmp/spark-catalog'
docker compose -f hadoop/docker-compose.hadoop.yml exec -T namenode hdfs dfs -ls /data/streaming/catalog
```

La carga requiere un DataNode activo. La
[UI de HDFS](http://localhost:9870/explorer.html#/data/streaming/catalog)
muestra los archivos cargados. El puerto 9870 del equipo apunta al 50070 del
NameNode incluido en esta imagen.

Si vuelves a generar el Parquet, elimina los fragmentos anteriores de este
catálogo antes de repetir la carga. Spark usa nuevos nombres al reescribirlos.

```bash
docker compose -f hadoop/docker-compose.hadoop.yml exec -T namenode hdfs dfs -rm -f '/data/streaming/catalog/part-*.parquet'
```

## Crear la tabla y ejecutar HiveQL

```bash
docker compose -f hadoop/docker-compose.hadoop.yml cp hadoop/consultas.sql hive-server:/consultas.sql
docker compose -f hadoop/docker-compose.hadoop.yml exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /consultas.sql
```

HiveServer2 puede tardar en aceptar conexiones. Si Beeline indica que la
conexión se rechazó, revisa su inicio con
`docker compose -f hadoop/docker-compose.hadoop.yml logs hive-server` y
vuelve a ejecutar Beeline cuando el servicio esté listo.

El script `consultas.sql` registra `catalog` como tabla externa sobre
`/data/streaming/catalog`. Las cinco consultas muestran títulos por tipo,
países principales, altas por año, duración de películas por audiencia y
géneros principales. Beeline se puede ejecutar de nuevo sobre la misma tabla.

Para detener los servicios y conservar los datos:

```bash
docker compose -f hadoop/docker-compose.hadoop.yml stop
```

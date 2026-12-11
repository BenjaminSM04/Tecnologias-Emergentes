# Pruebas de carga y estrés de la API

`prueba_carga.py` genera tráfico concurrente contra la API y mide tiempo de respuesta,
rendimiento, errores y (con `psutil`) el consumo de CPU y memoria del servidor. Solo usa la
librería estándar, por eso también se ejecuta dentro de Kubernetes (ver `k8s/pruebas/`).

## Escenario

Cada usuario virtual es un hilo con una conexión HTTP persistente que envía peticiones sin
pausa, con esta mezcla: 35 % `/api/stats/summary`, 15 % `/api/stats/by-year`,
15 % `/api/stats/top-genres`, 15 % `/api/titles?q=...`, 10 % `POST /api/predict` y 10 % `/health`.

| Fase | Qué hace |
|---|---|
| Carga | Niveles fijos de 1, 10, 25, 50 y 100 usuarios (20–30 s cada uno) |
| Estrés | 150, 200, 300, 400 y 600 usuarios; se detiene al superar 5 % de errores o p95 > 2 s |
| Pico | 1 usuario → máximo de la fase de carga → 1 usuario, para ver si el servicio se recupera |

## Ejecución

```bash
# 1. Servidor (en otra terminal). Con 1 worker, como en el contenedor:
uvicorn api.app.main:app --port 8000 --workers 1

# 2. Prueba completa (PID del servidor para medir CPU/RAM)
python tests/carga/prueba_carga.py --url http://localhost:8000 --server-pid <PID> \
    --duracion 20 --etiqueta "1 worker" --salida tests/carga/resultados/carga_1worker.json

# 3. Gráficos
python tests/carga/graficos_carga.py tests/carga/resultados/*.json --salida tests/carga/resultados
```

En Linux se puede separar cliente y servidor en núcleos distintos con `taskset`
(`taskset -c 0,1 uvicorn ...` y `taskset -c 2,3 python tests/carga/prueba_carga.py ...`)
para que el generador de carga no le quite CPU a la API.

## Resultados

`resultados/` contiene los JSON de cada corrida (métricas por nivel, por endpoint y línea de
tiempo por segundo) y los gráficos. El análisis está en la sección 4.1.3 del informe.

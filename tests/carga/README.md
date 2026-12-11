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

Equipo Linux de 4 CPU: servidor en las CPU 0–1 y cliente en las 2–3 (`taskset`), 20 s por nivel.

| Config. | Usuarios | Pet./s | p50 (ms) | p95 (ms) | Error % | CPU % | RAM (MB) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 proceso | 1 | 111,3 | 9 | 11 | 0,00 | 92 | 299 |
| 1 proceso | 10 | 82,6 | 99 | 290 | 0,00 | 114 | 433 |
| 1 proceso | 25 | 81,5 | 254 | 677 | 0,00 | 116 | 600 |
| 1 proceso | 50 | 80,3 | 559 | 1176 | 0,00 | 117 | 724 |
| 1 proceso | 100 | 74,9 | 1256 | 1940 | 0,00 | 117 | 723 |
| 1 proceso | 150 | 74,9 | 1856 | 2952 | 0,00 | 117 | 695 |
| 2 procesos | 1 | 18,6 | 52 | 60 | 0,00 | 20 | 584 |
| 2 procesos | 10 | 124,2 | 68 | 164 | 0,00 | 130 | 735 |
| 2 procesos | 25 | 132,5 | 148 | 447 | 0,00 | 151 | 923 |
| 2 procesos | 50 | 138,8 | 265 | 897 | 0,00 | 163 | 1233 |
| 2 procesos | 100 | 186,8 | 524 | 806 | 0,00 | 194 | 1529 |
| 2 procesos | 150 | 183,3 | 785 | 1278 | 0,00 | 193 | 1563 |
| 2 procesos | 200 | 170,9 | 1100 | 1740 | 0,00 | 192 | 1540 |
| 2 procesos | 300 | 169,7 | 1665 | 2734 | 0,00 | 193 | 1526 |

- Con 1 usuario: p50 de 8,7 ms. RNF2 (p95 < 1 s) se cumple hasta 25 usuarios con 1 proceso y
  hasta 100 con 2 procesos. No hubo errores en ninguna fase: al saturarse, la API encola.
- Un proceso satura con ~80 pet./s (≈1 núcleo, por el GIL); 2 procesos llegan a ~187 pet./s.
- Con 2 procesos y 1 usuario la latencia sube a ~52 ms por la interacción entre Nagle y el ACK
  retardado en el socket compartido de Uvicorn (con ACK inmediato en el cliente baja a 7,6 ms).
  En Kubernetes se escala con réplicas de un proceso.
- Defecto encontrado: peticiones de predicción simultáneas a un proceso recién iniciado causaban
  un bloqueo al importar scikit-learn. Se corrigió cargando dataset y modelo al iniciar la API.

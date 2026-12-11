# Persona 3 — Despliegue en Kubernetes (Minikube)

**Objetivo:** desplegar la API y el dashboard (ya dockerizados) en un clúster Minikube.

## Manifiestos

| Archivo | Recurso |
|---|---|
| `00-namespace.yaml` | Namespace `streaming` (prefijo `00-` para que se cree antes que el resto con `kubectl apply -f k8s/`) |
| `01-configmap.yaml` | ConfigMap `api-config` con `DATA_PATH`, `MODEL_PATH` y `METRICS_PATH` |
| `api-deployment.yaml` | Deployment `api`: 2 réplicas, imagen `streaming-analytics-api:1.0`, `imagePullPolicy: Never`, puerto 8000, `readinessProbe` y `livenessProbe` HTTP en `/health`, requests/limits |
| `api-service.yaml` | Service **`api`** (el Nginx del frontend hace proxy a `http://api:8000`), NodePort `30800` |
| `frontend-deployment.yaml` | Deployment `frontend`: imagen `streaming-analytics-frontend:1.0`, puerto 80 |
| `frontend-service.yaml` | Service `frontend`, NodePort `30080` |
| `api-hpa.yaml` | HorizontalPodAutoscaler: 2 a 6 réplicas de la API al 60 % de CPU (requiere `metrics-server`) |
| `api-pdb.yaml` | PodDisruptionBudget: al menos 1 réplica de la API disponible durante interrupciones voluntarias |

El Deployment de la API usa `RollingUpdate` con `maxUnavailable: 0` y un `preStop` de 5 s, para que
las actualizaciones y reinicios no corten peticiones en curso. El límite de memoria del pod es 1 GiB
porque en la prueba de estrés (`tests/carga/`) un proceso llegó a ~725 MB, y la API carga el dataset y
el modelo al iniciar, así que el pod solo pasa a *Ready* cuando ya puede responder predicciones.

## Pasos

1. Iniciar Minikube:
   ```bash
   minikube start --driver=docker
   ```
2. Construir las imágenes y cargarlas en el clúster.
   Minikube ≥ 1.39 usa el runtime **containerd**, por lo que `minikube docker-env` no funciona en Windows;
   se construye con Docker Desktop y se cargan las imágenes:
   ```bash
   docker compose build                               # crea streaming-analytics-api:1.0 y streaming-analytics-frontend:1.0
   minikube image load streaming-analytics-api:1.0
   minikube image load streaming-analytics-frontend:1.0
   ```
3. Aplicar y verificar:
   ```bash
   kubectl config use-context minikube
   kubectl apply -f k8s/
   kubectl get pods,svc -n streaming
   minikube service frontend -n streaming             # abre el dashboard en el navegador
   ```
   Alternativa sin túnel: `kubectl -n streaming port-forward svc/frontend 18080:80` → http://localhost:18080

4. Panel de Kubernetes: `minikube dashboard`

## Pruebas de escalabilidad y recuperación ante fallos

`pruebas/prueba_k8s.py` ejecuta seis pruebas sobre el clúster y genera carga **dentro** del clúster con
un Job que usa la imagen de la API y `tests/carga/prueba_carga.py` (montado como ConfigMap):

| # | Prueba | Qué mide |
|---|---|---|
| 1 | Línea base (2 réplicas) | Peticiones/s, latencia p50/p95/p99 y errores |
| 2 | Escalado manual 2 → 4 → 2 | Tiempo hasta tener las réplicas listas y cambio en rendimiento |
| 3 | Eliminación de un pod en plena carga | Tiempo de recuperación y peticiones perdidas |
| 4 | Caída del proceso uvicorn (`kill 1`) | Reinicio por el kubelet y peticiones perdidas |
| 5 | `rollout restart` en plena carga | Actualización progresiva sin caída |
| 6 | Autoescalado HPA con 150 usuarios | Réplicas y CPU en el tiempo, subida y bajada |

Todo el proceso (Minikube, metrics-server, imágenes, despliegue y pruebas) en un solo comando:

```powershell
powershell -ExecutionPolicy Bypass -File k8s\pruebas\ejecutar_pruebas.ps1   # Windows
```
```bash
bash k8s/pruebas/ejecutar_pruebas.sh                                       # Linux/macOS
```

Con el clúster ya desplegado basta `python k8s/pruebas/prueba_k8s.py` (opcional `--solo 3 4`).
Los resultados (`resultados_k8s.json`, `registro_k8s.txt` y gráficos) quedan en `evidencias/k8s_pruebas/`.

### Resultados (Minikube, 4 CPU y 6 GB)

| # | Usuarios | Pet./s | p95 (ms) | Errores | Recuperación / escalado |
|---|---:|---:|---:|---:|---|
| 1 | 50 | 34,4 | 2.911 | 0,25 % | — |
| 2 | 50 | 65,2 | 1.920 | 0,00 % | 2 → 4 réplicas listas en 6,8 s |
| 3 | 20 | 23,3 | 2.276 | 0,63 % | Pod de reemplazo listo en 11,9 s |
| 4 | 20 | 22,5 | 2.186 | 1,80 % | Contenedor reiniciado y listo en 13,8 s |
| 5 | 20 | 36,9 | 1.464 | 0,77 % | Rollout completo en 22,9 s |
| 6 | 150 | 76,6 | 3.891 | 2,98 % | 2 → 6 réplicas en menos de 30 s; luego baja a 3 |

En la primera ejecución la prueba 6 tuvo 75 % de errores: con el timeout por defecto (1 s), la
*liveness probe* reiniciaba pods saturados pero sanos y el resto recibía más carga (fallo en
cascada). Se corrigió con `/health` asíncrono, sondas más tolerantes (timeout 5 s, 6 fallos) y
Minikube con 4 CPU. Tras borrar un pod, el rendimiento queda en la mitad porque el Service balancea
conexiones, no peticiones: los clientes con conexiones persistentes siguen en el pod que sobrevivió.

## Evidencias
Capturas de `kubectl get pods,svc -n streaming`, `minikube dashboard` y del dashboard funcionando en `evidencias/`.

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

## Evidencias
Capturas de `kubectl get pods,svc -n streaming`, `minikube dashboard` y del dashboard funcionando en `evidencias/`.

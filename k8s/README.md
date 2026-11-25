# Persona 3 — Despliegue en Kubernetes (Minikube)

**Objetivo:** desplegar la API y el dashboard (ya dockerizados) en un clúster Minikube.

## Pasos

1. Iniciar Minikube y construir las imágenes dentro de él:
   ```bash
   minikube start
   eval $(minikube docker-env)          # Windows PowerShell: minikube docker-env | Invoke-Expression
   docker compose build                 # crea streaming-analytics-api:1.0 y streaming-analytics-frontend:1.0
   ```
2. Crear los manifiestos en esta carpeta:
   - `namespace.yaml` → namespace `streaming`
   - `api-deployment.yaml` → Deployment (2 réplicas, imagen `streaming-analytics-api:1.0`,
     `imagePullPolicy: Never`, puerto 8000, `readinessProbe` HTTP en `/health`)
   - `api-service.yaml` → Service **llamado `api`** (¡el frontend busca ese nombre!), puerto 8000, tipo NodePort
   - `frontend-deployment.yaml` → Deployment (imagen `streaming-analytics-frontend:1.0`, puerto 80)
   - `frontend-service.yaml` → Service NodePort (`nodePort: 30080`)
   - (Opcional) `configmap.yaml` con `DATA_PATH` y `MODEL_PATH`
3. Aplicar y verificar:
   ```bash
   kubectl apply -f k8s/
   kubectl get pods,svc -n streaming
   minikube service frontend -n streaming
   ```

## Evidencias
Capturas de `kubectl get pods,svc`, `minikube dashboard` y del dashboard funcionando en `evidencias/`.

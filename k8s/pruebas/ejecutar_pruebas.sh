#!/usr/bin/env bash
# Versión Linux/macOS de ejecutar_pruebas.ps1. Ejecutar desde la raíz del repositorio:
#   bash k8s/pruebas/ejecutar_pruebas.sh
set -euo pipefail

echo "== 1/5 Iniciando Minikube (2 CPU, 4 GB) =="
minikube start --driver=docker --cpus=4 --memory=6144
minikube addons enable metrics-server

echo "== 2/5 Construyendo y cargando imágenes =="
docker compose build
minikube image load streaming-analytics-api:1.0
minikube image load streaming-analytics-frontend:1.0

echo "== 3/5 Desplegando manifiestos =="
kubectl config use-context minikube
kubectl apply -f k8s/
kubectl -n streaming rollout status deploy/api --timeout=180s
kubectl -n streaming rollout status deploy/frontend --timeout=180s

echo "== 4/5 Esperando métricas de metrics-server =="
for _ in $(seq 1 24); do
  kubectl top pods -n streaming >/dev/null 2>&1 && break
  sleep 5
done

echo "== 5/5 Ejecutando pruebas (aprox. 15 minutos) =="
python3 k8s/pruebas/prueba_k8s.py
kubectl get pods,svc,hpa -n streaming
echo "Listo. Resultados en evidencias/k8s_pruebas/"

# Prepara Minikube, despliega la aplicación y ejecuta las pruebas de escalabilidad
# y recuperación ante fallos. Ejecutar desde la raíz del repositorio en PowerShell:
#
#   powershell -ExecutionPolicy Bypass -File k8s\pruebas\ejecutar_pruebas.ps1
#
# Requisitos: Docker Desktop en ejecución, minikube, kubectl y Python (con matplotlib
# para los gráficos: pip install matplotlib).
# Los resultados quedan en evidencias\k8s_pruebas\.

function Paso($titulo) { Write-Host "== $titulo ==" -ForegroundColor Cyan }
function Ejecutar {
    param([string]$exe, [string[]]$argumentos)
    & $exe @argumentos
    if ($LASTEXITCODE -ne 0) { throw "Falló: $exe $($argumentos -join ' ')" }
}

Paso "1/5 Iniciando Minikube (2 CPU, 4 GB)"
Ejecutar minikube @("start", "--driver=docker", "--cpus=2", "--memory=4096")
Ejecutar minikube @("addons", "enable", "metrics-server")

Paso "2/5 Construyendo y cargando imágenes"
Ejecutar docker @("compose", "build")
Ejecutar minikube @("image", "load", "streaming-analytics-api:1.0")
Ejecutar minikube @("image", "load", "streaming-analytics-frontend:1.0")

Paso "3/5 Desplegando manifiestos"
Ejecutar kubectl @("config", "use-context", "minikube")
Ejecutar kubectl @("apply", "-f", "k8s/")
Ejecutar kubectl @("-n", "streaming", "rollout", "status", "deploy/api", "--timeout=180s")
Ejecutar kubectl @("-n", "streaming", "rollout", "status", "deploy/frontend", "--timeout=180s")

Paso "4/5 Esperando métricas de metrics-server"
for ($i = 0; $i -lt 24; $i++) {
    $null = cmd /c "kubectl top pods -n streaming 2>nul"
    if ($LASTEXITCODE -eq 0) { Write-Host "metrics-server listo"; break }
    Start-Sleep -Seconds 5
}

Paso "5/5 Ejecutando pruebas (aprox. 15 minutos)"
Ejecutar python @("k8s/pruebas/prueba_k8s.py")
kubectl get pods,svc,hpa -n streaming

Write-Host "Listo. Resultados en evidencias\k8s_pruebas\" -ForegroundColor Green
Write-Host "Para liberar espacio: minikube delete --all --purge ; docker system prune -a --volumes -f"

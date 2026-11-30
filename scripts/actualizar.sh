#!/usr/bin/env bash
# Actualización semanal completa en un solo paso: descarga, ETL, publicación, despliegue y commit.
#   bash scripts/actualizar.sh                 # ciclo completo
#   bash scripts/actualizar.sh --sin-desplegar # hasta publish.py (sin Cloud Run ni commit)
# La fecha de fin se calcula sola: el último día laborable anterior a hoy (normalmente el viernes).
# Si un festivo no hay sesión, el ETL usa la última disponible. Requiere Docker Desktop y, para
# desplegar, gcloud con sesión iniciada. Si algo falla, se detiene y la API conserva la publicación anterior.
set -euo pipefail
export MSYS_NO_PATHCONV=1 PYTHONUTF8=1 PYTHONIOENCODING=utf-8
cd "$(dirname "$0")/.."

DESPLEGAR=1
[ "${1:-}" = "--sin-desplegar" ] && DESPLEGAR=0

FIN=$(date -d yesterday +%F)
while [ "$(date -d "$FIN" +%u)" -gt 5 ]; do FIN=$(date -d "$FIN - 1 day" +%F); done
echo "== Actualización $(date -u +%FT%TZ) · fecha de fin $FIN"

if ! docker info > /dev/null 2>&1; then
  echo "-- Iniciando Docker Desktop"
  "/c/Program Files/Docker/Docker/Docker Desktop.exe" > /dev/null 2>&1 &
  for _ in $(seq 1 36); do docker info > /dev/null 2>&1 && break; sleep 5; done
  docker info > /dev/null 2>&1 || { echo "Docker no responde"; exit 1; }
fi

echo "-- 1/5 Descarga Yahoo Finance";  uv run python download.py --start 2024-11-01 --end "$FIN"
echo "-- 2/5 Descarga Nasdaq.com";     uv run python download_nasdaq.py --start 2024-11-01 --end "$FIN"
echo "-- 3/5 ETL (PySpark en Docker)"; docker compose run --rm etl | grep -E '^\{"status"'
echo "-- 4/5 Publicación";             uv run python publish.py --max-age-days 4
uv run python -m pytest -q

if [ "$DESPLEGAR" = 1 ]; then
  echo "-- 5/5 Despliegue en Cloud Run"; bash scripts/desplegar.sh
  git add lake/raw lake/clean/prices.csv lake/curated/features.csv reports/quality.json reports/selection.json artifacts
  git commit -q -m "data: ciclo con cierre del $FIN"
  git push -q origin HEAD
  echo "== Ciclo publicado y guardado en Git"
else
  echo "== Publicado en local (sin desplegar ni commit)"
fi

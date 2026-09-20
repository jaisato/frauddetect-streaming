#!/usr/bin/env bash
# =============================================================================
# Script de despliegue ejecutado EN el VPS por GitHub Actions (o a mano).
# Uso:  TAG=v1.0.0 ./deploy/scripts/deploy.sh
# Estrategia: pull de la nueva imagen -> up -d -> verificacion -> limpieza.
# El tag anterior queda registrado en .last_tag para poder hacer rollback.
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/../.."

TAG="${TAG:-latest}"
COMPOSE="docker compose -f docker-compose.prod.yml"

if [ -f .env ]; then set -a; . ./.env; set +a; fi
export TAG

PREV="$(cat .last_tag 2>/dev/null || echo '')"
echo ">> Desplegando tag: ${TAG} (anterior: ${PREV:-ninguno})"

$COMPOSE pull
$COMPOSE up -d --remove-orphans

echo ">> Esperando healthchecks..."
sleep 10
if ! $COMPOSE ps | grep -q "Up"; then
  echo "!! El servicio no arranca; rollback a ${PREV:-latest}"
  if [ -n "$PREV" ]; then TAG="$PREV" $COMPOSE up -d; fi
  exit 1
fi

echo "$TAG" > .last_tag
docker image prune -f > /dev/null
echo ">> Despliegue de ${TAG} completado"

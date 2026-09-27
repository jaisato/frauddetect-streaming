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

# Espera a que todos los contenedores del proyecto esten sanos. Falla si alguno se
# reinicia, termina con error o queda "unhealthy"; los one-shot con exit 0 son validos.
# (Antes bastaba con que UN contenedor cualquiera estuviera "Up", p. ej. caddy.)
wait_healthy() {
  local deadline=$((SECONDS + ${HEALTH_TIMEOUT:-150})) ids states
  while [ "$SECONDS" -lt "$deadline" ]; do
    ids="$($COMPOSE ps -aq)"
    [ -n "$ids" ] || return 1
    # shellcheck disable=SC2086
    states="$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' $ids)" || return 1
    if echo "$states" | grep -Eq '^(restarting|dead) |^exited [1-9]| unhealthy$'; then
      return 1
    fi
    if ! echo "$states" | grep -Eq '^created | starting$'; then
      return 0
    fi
    sleep 5
  done
  return 1
}

echo ">> Arrancando y esperando healthchecks..."
if ! $COMPOSE up -d --remove-orphans || ! wait_healthy; then
  $COMPOSE ps -a || true
  echo "!! El servicio no arranca; rollback a ${PREV:-latest}"
  if [ -n "$PREV" ]; then TAG="$PREV" $COMPOSE up -d; fi
  exit 1
fi

echo "$TAG" > .last_tag
docker image prune -f > /dev/null
echo ">> Despliegue de ${TAG} completado"

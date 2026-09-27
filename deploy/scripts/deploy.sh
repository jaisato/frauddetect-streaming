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

HEALTH_URL="${HEALTH_URL:-http://127.0.0.1:8040/health}"

# Servicios one-shot: los unicos a los que se permite terminar (y solo con exit 0).
ONESHOT_SERVICES="${ONESHOT_SERVICES:-trainer}"

# Espera a que todos los contenedores del proyecto esten sanos. Falla si alguno se
# reinicia, termina (salvo un one-shot de ONESHOT_SERVICES con exit 0) o queda
# "unhealthy"; la salud solo se evalua en contenedores en ejecucion.
# Los servicios sin HTTP (workers) desactivan el HEALTHCHECK heredado de la imagen en
# docker-compose.prod.yml. Ademas se sondea HEALTH_URL, para no dar por bueno el
# despliegue antes de que la API responda aunque algun servicio no tenga healthcheck.
# (Antes bastaba con que UN contenedor cualquiera estuviera "Up", p. ej. caddy.)
wait_healthy() {
  local deadline=$((SECONDS + ${HEALTH_TIMEOUT:-150})) ids states verdict
  while [ "$SECONDS" -lt "$deadline" ]; do
    ids="$($COMPOSE ps -aq)"
    [ -n "$ids" ] || return 1
    # shellcheck disable=SC2086
    states="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}} {{.State.Status}} {{.State.ExitCode}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' $ids)" || return 1
    verdict="$(echo "$states" | awk -v oneshot=" $ONESHOT_SERVICES " '
      $2 == "created" || ($2 == "running" && $4 == "starting") { pending = 1; next }
      $2 == "running" && $4 != "unhealthy" { next }
      $2 == "exited" && $3 == 0 && index(oneshot, " " $1 " ") { next }
      { failed = 1; exit }
      END { if (failed) print "fail"; else if (pending) print "wait" }')"
    case "$verdict" in
      fail) return 1 ;;
      "") curl -fsS --max-time 5 "$HEALTH_URL" > /dev/null 2>&1 && return 0 ;;
    esac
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

#!/usr/bin/env bash
# One entry point for every run. Safe to repeat: ./run.sh help
set -euo pipefail
cd "$(dirname "$0")"

die() { echo "ERROR: $*" >&2; exit 1; }

need_docker() {
  docker info >/dev/null 2>&1 && return
  if [ -d /Applications/Docker.app ]; then open -a Docker
  elif command -v colima >/dev/null; then colima start
  else die "Docker is not installed. Install Docker Desktop: https://www.docker.com/products/docker-desktop"
  fi
  echo "Starting Docker (first start can take a minute)..."
  for _ in $(seq 60); do docker info >/dev/null 2>&1 && return; sleep 3; done
  die "Docker did not start in 3 minutes. Open Docker Desktop, wait until it says running, retry."
}

free_port() { # first free TCP port >= $1
  local p=$1
  while lsof -nP -iTCP:"$p" -sTCP:LISTEN >/dev/null 2>&1; do p=$((p + 1)); done
  echo "$p"
}

# Pick host ports once and keep them (.env is read by docker compose), so reruns
# never fight over "port already allocated". Delete .env to re-pick.
# shortcut: Kafka host port 9094 is fixed (advertised listener), free it yourself if busy.
ensure_env() {
  [ -f .env ] || {
    printf 'POSTGRES_HOST_PORT=%s\nDASHBOARD_PORT=%s\n' "$(free_port 5432)" "$(free_port 8501)" > .env
    echo "Created .env: $(tr '\n' ' ' < .env)"
  }
  set -a; . ./.env; set +a
}

ensure_venv() { # $1 = requirements file
  [ -x .venv/bin/python ] || python3 -m venv .venv
  .venv/bin/pip install -q -r "$1"
}

ensure_mock() {
  [ -f data/mock_01.json ] || python3 producer/mock_match.py
}

cmd_up() {
  need_docker; ensure_env
  docker compose up -d --build --remove-orphans
  printf 'Waiting for Kafka'
  for _ in $(seq 60); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q kafka)" 2>/dev/null)" = healthy ] && break
    printf .; sleep 2
  done; echo
  [ "$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q kafka)")" = healthy ] \
    || die "Kafka not healthy. See: ./run.sh logs kafka"
  echo "Up. Dashboard: http://localhost:${DASHBOARD_PORT}"
}

cmd_replay() { # [file] [delay seconds]
  ensure_env; ensure_mock
  local file=${1:-data/match.json} delay=${2:-0.2}
  [ -f "$file" ] || die "no such file: $file"
  ensure_venv requirements.txt
  .venv/bin/python producer/replay_cricsheet.py --file "$file" --delay "$delay"
  echo "Done. Dashboard: http://localhost:${DASHBOARD_PORT}"
}

cmd_demo() { cmd_up; cmd_replay "${1:-data/match.json}" "${2:-0.2}"; }

cmd_mock() { python3 producer/mock_match.py "$@"; }

cmd_status() {
  need_docker; ensure_env
  docker compose ps
  docker compose exec -T postgres psql -U cricket -d cricket_analytics -At \
    -c "select 'rows per match: ' || coalesce(string_agg(match_id || '=' || n, ', '), 'none') from (select match_id, count(*) n from deliveries group by 1 order by 1) t" \
    || true
}

cmd_logs() { need_docker; ensure_env; docker compose logs --tail=80 "$@"; }

cmd_test() {
  need_docker; ensure_env
  ensure_venv requirements-dev.txt
  POSTGRES_HOST=localhost POSTGRES_PORT="$POSTGRES_HOST_PORT" .venv/bin/python -m pytest tests -q
}

cmd_down() { need_docker; ensure_env; docker compose down --remove-orphans; }

cmd_reset() {
  need_docker; ensure_env
  read -r -p "Delete ALL stored match data and restart clean? [y/N] " yn
  [ "$yn" = y ] || [ "$yn" = Y ] || die "cancelled"
  docker compose down -v --remove-orphans
  cmd_up
}

cmd_help() {
  cat <<'EOF'
./run.sh up                 start Kafka, Postgres, Spark, dashboard (builds on first run)
./run.sh replay [file] [s]  stream a match into the pipeline (default data/match.json, 0.2s per ball)
./run.sh demo               up + replay NZ v Australia (full demo, one command)
./run.sh mock [--count N]   generate fake matches into data/
./run.sh status             containers + rows stored per match
./run.sh logs [service]     recent logs (spark, kafka, postgres, dashboard)
./run.sh test               run the test suite against the running Postgres
./run.sh down               stop everything (data kept)
./run.sh reset              delete stored data and start clean
Safe to run any command again. Replaying the same match twice is harmless.
EOF
}

case "${1:-help}" in
  up|replay|demo|mock|status|logs|test|down|reset|help) c=$1; shift; "cmd_$c" "$@" ;;
  *) cmd_help; exit 1 ;;
esac

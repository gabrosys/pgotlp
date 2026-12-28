# shellcheck shell=bash
# Runs PostgreSQL under a loop so that it can be stopped and started without stopping the container.
# The arguments go to postgres.
set -euo pipefail

pid=

shutdown() {
  if [ -n "$pid" ]; then
    kill -INT "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  exit 0
}
# The image stops containers with SIGINT.
trap shutdown TERM INT

initdb --no-sync -D "${PGDATA:?}" -U postgres --auth-local=trust --auth-host=scram-sha-256 --pwfile=<(echo postgres) >/dev/null
echo "host all all all scram-sha-256" >>"${PGDATA:?}/pg_hba.conf"

while true; do
  while [ -e "${HOLD:?}" ]; do
    sleep 0.2
  done
  # Not crash-safe: no spec crashes the server, and syncing makes parallel runs slow.
  postgres -D "${PGDATA:?}" -c listen_addresses='*' -c fsync=off -c synchronous_commit=off -c full_page_writes=off "$@" &
  pid=$!
  wait "$pid" || true
  pid=
done

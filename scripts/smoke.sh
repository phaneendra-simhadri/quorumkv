#!/usr/bin/env bash
# Kills the leader's container and checks that the data and the service survive.
# Expects `docker compose up -d --build` to have been run.
set -euo pipefail

retry() {
  for _ in $(seq 60); do
    if "$@"; then return 0; fi
    sleep 0.5
  done
  echo "gave up on: $*" >&2
  return 1
}
put() { curl -sf -m 5 -X PUT "http://localhost:$1/kv/$2" -d "$3"; }
expect() { [ "$(curl -sf -m 5 "http://localhost:$1/kv/$2")" = "$3" ]; }

retry put 8001 city Bengaluru
leader=$(curl -sf http://localhost:8001/status | sed 's/.*"leader":\([0-9]*\).*/\1/')
survivor=$((leader % 3 + 1))
echo "leader is node$leader; killing it"
docker compose kill -s SIGKILL "node$leader"

retry expect "800$survivor" city Bengaluru
retry put "800$survivor" city Mysuru
echo "node$survivor still serves reads and writes"

docker compose start "node$leader"
retry expect "800$leader" city Mysuru
echo "node$leader is back and has the new value"

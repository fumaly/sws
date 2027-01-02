#!/usr/bin/env bash
# Runs one Autobahn|Testsuite suite the way CI runs it: the official
# (Python 2) image against the addon built in this checkout.
#
#   autobahn/ci.sh server 0|1    fuzzing client against the SWS server
#   autobahn/ci.sh client 0|1    fuzzing server against the SWS client
#
# The second argument turns permessage-deflate on (1) or off (0). The verdict
# is the report a run leaves in autobahn/reports/<outdir>/index.json, which
# autobahn/summarize.js checks; this script only runs the suite.
#
# A suite is retried once when the fuzzing container dies under it: the hosted
# runner has killed that container for memory (exit 137) part way through the
# permessage-deflate runs, and such a kill says nothing about the protocol. A
# case that failed makes wstest and the summarizer fail, not this retry.
#
# Usage: autobahn/ci.sh <server|client> <0|1>
set -uo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
IMAGE="${AUTOBAHN_IMAGE:-crossbario/autobahn-testsuite:25.10.1}"
# The fuzzing server's control port, the same one `client.js` talks to.
port="${AUTOBAHN_PORT:-9099}"
role="${1:-}"
deflate="${2:-}"
case "$role:$deflate" in
  server:0) spec="fuzzingclient.json"; out="servers" ;;
  server:1) spec="fuzzingclient-deflate.json"; out="servers-deflate" ;;
  client:0) spec="fuzzingserver.json"; out="clients" ;;
  client:1) spec="fuzzingserver-deflate.json"; out="clients-deflate" ;;
  *) echo "usage: autobahn/ci.sh <server|client> <0|1>" >&2; exit 2 ;;
esac
log="$DIR/reports/$role-$deflate.log"
testee=""
container=""
# Set when the suite failed because the container it ran in disappeared.
container_died=0

cleanup() {
  [ -n "$testee" ] && kill "$testee" 2>/dev/null
  [ -n "$container" ] && docker stop "$container" >/dev/null 2>&1
  return 0
}
trap cleanup EXIT

# Waits up to 15 s for the testee to announce its listener.
wait_for_listener() {
  for _ in $(seq 150); do
    grep -q listening "$log" 2>/dev/null && return 0
    kill -0 "$testee" 2>/dev/null || return 1
    sleep 0.1
  done
  return 1
}

# Waits up to 30 s for the fuzzing server to accept connections on its control
# port. Its stdout is block buffered, so `docker logs` says nothing until the
# run has emitted a few kilobytes; the port is the readiness signal, and the
# logs are only printed when the wait fails.
wait_for_fuzzing_server() {
  for _ in $(seq 150); do
    if (exec 3<>/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then
      return 0
    fi
    sleep 0.2
  done
  docker logs "$container" 2>&1
  return 1
}

run_once() {
  if [ "$role" = server ]; then
    PORT=9001 DEFLATE="$deflate" node "$DIR/server.js" > "$log" 2>&1 &
    testee=$!
    # `autobahn/server.js` exits when it cannot bind the port, and a suite that
    # ran against a stale testee would report on the wrong build.
    if ! wait_for_listener; then
      cat "$log"
      kill "$testee" 2>/dev/null
      testee=""
      return 1
    fi
    docker run --rm --network host -v "$DIR:/autobahn" -w /autobahn "$IMAGE" \
      wstest -m fuzzingclient -s "$spec"
    local status=$?
    # wstest exiting with 137 means something killed the container.
    [ "$status" -eq 137 ] && container_died=1
    kill "$testee" 2>/dev/null
    wait "$testee" 2>/dev/null
    testee=""
    return "$status"
  fi
  container="$(docker run --rm -d --network host -v "$DIR:/autobahn" -w /autobahn "$IMAGE" \
    wstest -m fuzzingserver -s "$spec")" || { container=""; return 1; }
  if ! wait_for_fuzzing_server; then
    docker stop "$container" >/dev/null 2>&1
    container=""
    return 1
  fi
  AUTOBAHN_PORT="$port" DEFLATE="$deflate" node "$DIR/client.js"
  local status=$?
  # `autobahn/client.js` asks the fuzzing server to write its reports before it
  # exits, so stopping the container now loses nothing. A container that is
  # already gone is what killed the run.
  if [ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null)" != "true" ]; then
    container_died=1
  fi
  docker stop "$container" >/dev/null 2>&1
  container=""
  return "$status"
}

mkdir -p "$DIR/reports"
cd "$DIR" || exit 1

attempt=1
while :; do
  container_died=0
  # The report directory is the verdict: drop it first, so a run that dies
  # cannot leave the summarizer reading the reports committed to the repository.
  rm -rf "${DIR:?}/reports/$out"
  run_once
  status=$?
  [ "$status" -eq 0 ] && exit 0
  if [ "$attempt" -ge 2 ] || [ "$container_died" -eq 0 ]; then
    exit "$status"
  fi
  echo "::warning::the fuzzing container died (${status}); retrying the $role suite with permessage-deflate $deflate"
  attempt=$((attempt + 1))
done

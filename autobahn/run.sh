#!/usr/bin/env bash
# Runs the Autobahn|Testsuite against SWS in both directions and prints a
# summary. Requires `wstest` (from autobahn-testsuite; see autobahn/README.md)
# and a built native addon in the package root.
#
# Usage: autobahn/run.sh [server|client|both]
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$DIR")"
WSTEST="${WSTEST:-wstest}"
MODE="${1:-both}"
cd "$DIR"
mkdir -p reports
failed=0

run_server() {
  local deflate="${1:-0}"
  local label="fuzzing client (SWS as server, permessage-deflate $([ "$deflate" = 1 ] && echo on || echo off))"
  local config="$DIR/fuzzingclient.json"
  local out="servers"
  if [ "$deflate" = 1 ]; then config="$DIR/fuzzingclient-deflate.json"; out="servers-deflate"; fi
  echo "== $label =="
  rm -rf "$DIR/reports/$out"
  PORT=9001 DEFLATE=$deflate node "$DIR/server.js" > "$DIR/reports/$out.log" 2>&1 &
  local pid=$!
  trap 'kill $pid 2>/dev/null || true' EXIT
  sleep 1
  "$WSTEST" -m fuzzingclient -s "$config" > "$DIR/reports/$out-wstest.log" 2>&1 || true
  kill $pid 2>/dev/null || true
  trap - EXIT
  node "$DIR/summarize.js" "$DIR/reports/$out/index.json" > "$DIR/reports/$out/summary.json" || failed=1
  cat "$DIR/reports/$out/summary.json"
}

run_client() {
  local deflate="${1:-0}"
  local label="fuzzing server (SWS as client, permessage-deflate $([ "$deflate" = 1 ] && echo on || echo off))"
  local config="$DIR/fuzzingserver.json"
  local out="clients"
  local web_port="${AUTOBAHN_WEB_PORT:-8080}"
  if [ "$deflate" = 1 ]; then config="$DIR/fuzzingserver-deflate.json"; out="clients-deflate"; fi
  echo "== $label =="
  rm -rf "$DIR/reports/$out"
  "$WSTEST" -m fuzzingserver -s "$config" -u "$web_port" > "$DIR/reports/fuzzingserver$deflate.log" 2>&1 &
  local pid=$!
  trap 'kill $pid 2>/dev/null || true' EXIT
  sleep 3
  AUTOBAHN_WEB_PORT=$web_port DEFLATE=$deflate node "$DIR/client.js" > "$DIR/reports/$out.log" 2>&1 || true
  sleep 5
  kill $pid 2>/dev/null || true
  trap - EXIT
  node "$DIR/summarize.js" "$DIR/reports/$out/index.json" > "$DIR/reports/$out/summary.json" || failed=1
  cat "$DIR/reports/$out/summary.json"
}

case "$MODE" in
  server) run_server 0; run_server 1 ;;
  client) run_client 0; run_client 1 ;;
  both) run_server 0; run_server 1; run_client 0; run_client 1 ;;
  *) echo "usage: $0 [server|client|both]" >&2; exit 2 ;;
esac

exit $failed

#!/usr/bin/env bash
# Runs a poll against a running Olly and checks its live counts and result.
# usage: smoke-test.sh [base-url]
set -euo pipefail

url=${1:-http://localhost:8080}
api=$url/api/v1
stream=$(mktemp)
trap 'kill "${reader:-}" 2>/dev/null || true; rm -f "$stream"' EXIT

post() { curl -sS --fail-with-body --retry 0 -H 'Content-Type: application/json' -d "${2:-{\}}" "$api/$1"; }
uuid() { uuidgen | tr '[:upper:]' '[:lower:]'; }

# Runs the command until it succeeds, for up to 30 seconds.
eventually() {
  for _ in $(seq 60); do
    if "$@" 2>/dev/null; then return; fi
    sleep 0.5
  done
  echo "Failed: $*" >&2
  exit 1
}

ready() { curl -sf --max-time 2 "$url/actuator/health/readiness" > /dev/null; }
eventually ready

session=$(post sessions '{"kind":"poll"}' | jq -r .id)
poll=$(post "sessions/$session/interactions" \
  '{"kind":"poll","definition":{"question":"Tea or coffee?","options":["Tea","Coffee"]}}' | jq -r .id)
post "interactions/$poll/open" > /dev/null

curl -sSN "$api/interactions/$poll/tally/stream" > "$stream" &
reader=$!
disown

for choice in 1 1 2; do
  post "interactions/$poll/votes" \
    "{\"voteId\":\"$(uuid)\",\"participantId\":\"$(uuid)\",\"choice\":\"$choice\"}" > /dev/null
done

shows_live_counts() { grep '^data:' "$stream" | tail -1 | cut -c6- | jq -e '.counts == {"1":2,"2":1}' > /dev/null; }
eventually shows_live_counts

post "interactions/$poll/close" > /dev/null
has_result() { curl -sf "$api/interactions/$poll/result" | jq -e '.counts == {"1":2,"2":1} and .winners == ["1"]' > /dev/null; }
eventually has_result

echo "OK: $url counted 3 votes live and in the result."

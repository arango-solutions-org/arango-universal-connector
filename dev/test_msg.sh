#!/usr/bin/env bash
# Test the MQTT connector end to end, in containers, with a known mix of messages:
# 95% normal, 4% edge cases (overwrites, missing values, plain text) and 1% errors, split
# between SINK=arango and SINK=arango_graph. Reports progress and totals to the terminal,
# and exits with 1 if any message did not end up as expected.
#
#   dev/test_msg.sh                             # 5 messages/second for 60 seconds
#   dev/test_msg.sh --rate 50 --duration 30
#   dev/test_msg.sh --seed 42                   # the same messages every time
#   dev/test_msg.sh logs                        # the connectors' logs
#   dev/test_msg.sh errors                      # the messages in the dead-letter files
#   dev/test_msg.sh down                        # stop the containers (data is kept)
#
# Needs only Docker (or Podman, with CONTAINER=podman) and Compose. The containers keep
# running afterwards, so the next run starts quickly and you can look at the results at
# http://localhost:18530 (root / test-password, database mqtt_test).
set -euo pipefail

cd "$(dirname "$0")/.."
CONTAINER="${CONTAINER:-docker}"

compose() { "$CONTAINER" compose -f dev/mqtt/compose.test.yaml "$@"; }

case "${1:-}" in
  logs)
    compose logs connector-documents connector-graph
    exit ;;
  errors)
    for sink in documents graph; do
      echo "== ${sink}"
      compose exec -T "connector-${sink}" sh -c 'cat /data/dead_letter.jsonl 2>/dev/null || true'
    done
    exit ;;
  down)
    compose --profile loadtest stop
    exit ;;
  -h | --help)
    sed -n '2,/^set /p' "$0" | sed -e '$d' -e 's/^# \{0,1\}//'
    exit ;;
esac

echo "Building and starting the test containers..."
if ! output="$(compose build 2>&1 && compose up -d --wait 2>&1)"; then
  echo "$output" >&2
  exit 1
fi

tty=()
[[ -t 1 ]] || tty=(-T)
compose run --rm --no-deps ${tty[@]+"${tty[@]}"} loadtest "$@"

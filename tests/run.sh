#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export AGENTVFS_HTTP_TOKEN="${AGENTVFS_HTTP_TOKEN:-test-only-token}"
export AGENTVFS_PORT="${AGENTVFS_PORT:-8770}"
export AGENTVFS_URL="http://127.0.0.1:${AGENTVFS_PORT}"

# Limit to implemented CLI backends. Default features currently pull in a
# separately broken transport checkout; this is not a passing default build.
cargo test -p agentvfs --offline --lib --features sangdb
cargo build -p agentvfs-cli --offline --no-default-features --features disk
TARGET="$(cargo metadata --offline --no-deps --format-version=1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
export AGENTVFS_BIN="$TARGET/debug/agentvfs"
env -u AGENTVFS_URL python3 tests/integration.py

case "${1:-unit}" in
  unit) ;;
  docker|load)
    mkdir -p .integration-build
    cp "$AGENTVFS_BIN" .integration-build/agentvfs
    trap 'docker compose -f compose.test.yml down --remove-orphans' EXIT
    docker compose -f compose.test.yml up -d --build
    python3 - <<'PY'
import os, time, urllib.request
url = os.environ['AGENTVFS_URL'] + '/healthz'
for _ in range(50):
    try:
        if urllib.request.urlopen(url, timeout=1).read() == b'ok':
            break
    except Exception:
        time.sleep(.2)
else:
    raise SystemExit('agentvfs container did not become ready')
PY
    python3 tests/integration.py
    if [[ "${1}" == load ]]; then
      if command -v k6 >/dev/null; then
        k6 run -e AGENTVFS_URL="$AGENTVFS_URL" -e AGENTVFS_HTTP_TOKEN="$AGENTVFS_HTTP_TOKEN" tests/load.js
      else
        docker run --rm --network host -v "$PWD/tests:/tests:ro" \
          -e AGENTVFS_URL="$AGENTVFS_URL" -e AGENTVFS_HTTP_TOKEN="$AGENTVFS_HTTP_TOKEN" \
          -e K6_VUS="${K6_VUS:-4}" -e K6_DURATION="${K6_DURATION:-15s}" \
          grafana/k6:0.54.0 run /tests/load.js
      fi
    fi
    ;;
  bench)
    command -v spbench >/dev/null || { echo 'spbench unavailable' >&2; exit 2; }
    # This is a CLI cold-process baseline, not an HTTP concurrency benchmark.
    spbench run "$AGENTVFS_BIN --mount /fixtures=disk:$PWD/tests/fixtures run 'cat /fixtures/hello.txt'" --binary agentvfs --warmup 2 --runs 10
    ;;
  *) echo 'usage: tests/run.sh [unit|docker|load|bench]' >&2; exit 2 ;;
esac

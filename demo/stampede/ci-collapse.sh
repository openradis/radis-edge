#!/usr/bin/env bash
# The RADIS collapse invariant, as CI enforces it: start a slow origin, put
# radis-edge in front of it, then fire a concurrent stampede at one cold URL
# and assert that every client receives the expected complete article while
# at most one request reaches the origin.
#
# This is the exact check the `collapse-invariant` job in
# .github/workflows/ci.yml runs — invoke this script yourself to reproduce a
# CI failure locally.
#
# The default is 500 concurrent requests: that keeps the check deterministic
# on shared, often 2-core CI runners, where fd churn and scheduler noise at
# very high concurrency can make *timing* the flaky variable instead of
# collapsing itself. The full 10,000-request release-time ritual uses the
# same assertion and harness:
#
#   RADIS_COLLAPSE_CONCURRENCY=10000 ./demo/stampede/ci-collapse.sh
#
# Requires release binaries to already be built:
#   cargo build --release -p radis-edge -p stampede
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"

target_dir="${CARGO_TARGET_DIR:-$repo_root/target}"
[[ "$target_dir" = /* ]] || target_dir="$repo_root/$target_dir"
origin_bin="$target_dir/release/origin"
blast_bin="$target_dir/release/blast"
edge_bin="$target_dir/release/radis-edge"

# Distinct, uncommon ports so this never collides with a manually-run
# instance on the demo's usual 3000/8080.
origin_addr="127.0.0.1:39300"
edge_addr="127.0.0.1:39380"
article_url="http://$edge_addr/article/777"
concurrency="${RADIS_COLLAPSE_CONCURRENCY:-500}"
requests="${RADIS_COLLAPSE_REQUESTS:-$concurrency}"

if [[ ! "$concurrency" =~ ^[1-9][0-9]*$ ]] || [[ ! "$requests" =~ ^[1-9][0-9]*$ ]]; then
  echo "ci-collapse: concurrency and requests must be positive integers" >&2
  exit 2
fi

for bin in "$origin_bin" "$blast_bin" "$edge_bin"; do
  if [[ ! -x "$bin" ]]; then
    echo "ci-collapse: missing release binary: $bin" >&2
    echo "run first: cargo build --release -p radis-edge -p stampede" >&2
    exit 1
  fi
done

origin_pid=""
edge_pid=""

cleanup() {
  local status=$?
  trap - EXIT INT TERM

  # radis-edge (pingora) treats SIGTERM as a *graceful* shutdown with a
  # multi-minute default grace period, so a plain `kill` here would hang
  # this script; SIGINT is pingora's fast-shutdown signal and returns
  # near-instantly. The origin has no custom signal handling, so the
  # default SIGTERM disposition (terminate) is fine for it.
  if [[ -n "$edge_pid" ]]; then
    kill -INT "$edge_pid" 2>/dev/null || true
    wait "$edge_pid" 2>/dev/null || true
  fi
  if [[ -n "$origin_pid" ]]; then
    kill "$origin_pid" 2>/dev/null || true
    wait "$origin_pid" 2>/dev/null || true
  fi

  exit "$status"
}
trap cleanup EXIT INT TERM

# Poll a URL until it answers or a deadline passes — no fixed sleeps.
wait_for() {
  local url="$1" deadline_s="$2" name="$3" pid="$4"
  local deadline=$((SECONDS + deadline_s))
  until curl -fsS -o /dev/null "$url" 2>/dev/null; do
    kill -0 "$pid" 2>/dev/null || { echo "$name exited before readiness" >&2; return 1; }
    if (( SECONDS >= deadline )); then
      echo "ci-collapse: timed out after ${deadline_s}s waiting for $name at $url" >&2
      return 1
    fi
    sleep 0.2
  done
  kill -0 "$pid" 2>/dev/null || { echo "$name exited before readiness" >&2; return 1; }
}

echo "== starting origin on $origin_addr (--delay-ms 200) =="
"$origin_bin" --listen "$origin_addr" --delay-ms 200 &
origin_pid=$!
wait_for "http://$origin_addr/counters" 15 "origin" "$origin_pid"

echo "== starting radis-edge on $edge_addr -> $origin_addr =="
"$edge_bin" --listen "$edge_addr" --origin "$origin_addr" &
edge_pid=$!
wait_for "http://$edge_addr/.well-known/radis/status" 15 "radis-edge" "$edge_pid"

echo "== blasting $article_url (concurrency $concurrency, requests $requests, assert-max-origin 1) =="
"$blast_bin" \
  --url "$article_url" \
  --concurrency "$concurrency" \
  --requests "$requests" \
  --origin-counters "http://$origin_addr/counters" \
  --edge-status "http://$edge_addr/.well-known/radis/status" \
  --expect-body '<h1>Article 777</h1><p>Article 777 has not been edited yet.</p>' \
  --assert-max-origin 1

# Cold requests must actually reach this origin; an upper bound alone is vacuous.
curl -fsS "http://$origin_addr/counters" | python3 -c 'import json,sys; c=json.load(sys.stdin); assert c["requests_total"] == 1, c'

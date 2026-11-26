#!/usr/bin/env bash
# The RADIS origin-admission invariant, as CI enforces it: start an origin
# with an observable render delay, put radis-edge in front of it with a
# small --origin-max-inflight budget and a generous queue, then blast many
# concurrent requests at many DISTINCT cache keys and assert the origin's
# own concurrency gauge never exceeded the budget.
#
# This is the fourth invariant, and it is deliberately not the same shape as
# ci-collapse.sh's: collapsing bounds a stampede on ONE key, and says
# nothing about many different keys arriving at once — each is a
# legitimate, uncollapsible cold miss, so an edge with no origin budget
# hands all of them to the origin together. --key-space is what makes blast
# generate genuinely distinct keys instead of one hot one; see
# edge/radis-edge/README.md, "Origin admission (experimental)".
#
# This is the exact check the `admission-invariant` job in
# .github/workflows/ci.yml runs — invoke this script yourself to reproduce a
# CI failure locally.
#
# 200 keys / 200 concurrency is the deterministic CI profile: small enough
# to stay fast and stable on shared, often 2-core CI runners, while still
# being comfortably larger than the --origin-max-inflight 4 budget being
# enforced, so the assertion is exercising real queuing, not a coincidence
# of small numbers.
#
# The queue is configured generously (400 slots, 60s wait) specifically so
# that nothing should be shed or time out — every one of the 200 requests
# is expected to succeed, just some of them after waiting behind the
# budget. `blast --assert-max-origin-concurrency` fails the run both if the
# budget was exceeded AND if any request failed, which is what makes this a
# single pass/fail check rather than two.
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
# instance on the demo's usual 3000/8080, or with ci-collapse.sh's
# 39300/39380 if something ever ran both in the same environment.
origin_addr="127.0.0.1:39301"
edge_addr="127.0.0.1:39381"
article_url="http://$edge_addr/article/900"

for bin in "$origin_bin" "$blast_bin" "$edge_bin"; do
  if [[ ! -x "$bin" ]]; then
    echo "ci-admission: missing release binary: $bin" >&2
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
      echo "ci-admission: timed out after ${deadline_s}s waiting for $name at $url" >&2
      return 1
    fi
    sleep 0.2
  done
  kill -0 "$pid" 2>/dev/null || { echo "$name exited before readiness" >&2; return 1; }
}

echo "== starting origin on $origin_addr (--delay-ms 300, so concurrency is observable) =="
"$origin_bin" --listen "$origin_addr" --delay-ms 300 &
origin_pid=$!
wait_for "http://$origin_addr/counters" 15 "origin" "$origin_pid"

echo "== starting radis-edge on $edge_addr -> $origin_addr (--origin-max-inflight 4, generous queue) =="
"$edge_bin" --listen "$edge_addr" --origin "$origin_addr" \
  --origin-max-inflight 4 \
  --origin-max-queued 400 \
  --origin-queue-wait-ms 60000 &
edge_pid=$!
wait_for "http://$edge_addr/.well-known/radis/status" 15 "radis-edge" "$edge_pid"

echo "== resetting origin counters so max_inflight measures only this run =="
curl -fsS -X POST -o /dev/null "http://$origin_addr/counters/reset"

echo "== blasting $article_url (200 keys, concurrency 200, requests 200, assert-max-origin-concurrency 4) =="
"$blast_bin" \
  --url "$article_url" \
  --expect-body '<h1>Article 900</h1><p>Article 900 has not been edited yet.</p>' \
  --key-space 200 \
  --concurrency 200 \
  --requests 200 \
  --origin-counters "http://$origin_addr/counters" \
  --edge-status "http://$edge_addr/.well-known/radis/status" \
  --assert-max-origin-concurrency 4

# Cold requests must actually reach this origin; an upper bound alone is vacuous.
curl -fsS "http://$origin_addr/counters" | python3 -c 'import json,sys; c=json.load(sys.stdin); assert c["requests_total"] == 200, c'

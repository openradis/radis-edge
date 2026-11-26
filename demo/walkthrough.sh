#!/usr/bin/env bash
# The RADIS story, narrated, in about 10 acts and under 90 seconds:
#
#   1-2. start a slow origin and radis-edge in front of it
#   3.   2,000 requests for one cold key produce one origin render
#   4.   the second request is a cache hit
#   5.   an edit made *directly at the origin* is invisible to the edge
#   6.   an out-of-band invalidation (no origin round trip) fixes that
#   7.   the next request re-fetches and picks up the new content
#   8.   the origin dies — the edge keeps serving the cached copy anyway
#   9.   invalidation still works — it only touches the edge's own index
#   10.  …and now the edge fails closed: invalidated content is never
#        resurrected, not even to survive an outage
#
# Run from the repo root (or anywhere — paths are resolved relative to this
# script). Requires the release binaries:
#   cargo build --release --locked -p radis-edge -p stampede
set -euo pipefail

# Each process inherits this limit. Refuse an undersized local setup before
# opening listeners; the 2,000-client burst must not silently become a hang.
fd_limit="$(ulimit -n)"
if [[ "$fd_limit" != unlimited && "$fd_limit" -lt 4096 ]]; then
  echo "walkthrough: requires a file-descriptor limit of at least 4096 (current: $fd_limit)" >&2
  echo "raise it in this shell if the hard limit permits: ulimit -n 8192" >&2
  exit 2
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/.." && pwd)"

target_dir="${CARGO_TARGET_DIR:-$repo_root/target}"
origin_bin="$target_dir/release/origin"
blast_bin="$target_dir/release/blast"
edge_bin="$target_dir/release/radis-edge"

for bin in "$origin_bin" "$blast_bin" "$edge_bin"; do
  if [[ ! -x "$bin" ]]; then
    echo "walkthrough: missing release binary: $bin" >&2
    echo "run first: cargo build --release --locked -p radis-edge -p stampede" >&2
    exit 1
  fi
done
command -v curl >/dev/null || { echo "walkthrough: curl is required" >&2; exit 2; }

# Refuse occupied loopback ports before any HTTP request or mutation. A
# healthy endpoint belonging to another process is not our demo becoming
# ready. The child-liveness checks below also catch failed startup.
for port in 3000 8080; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    echo "walkthrough: 127.0.0.1:$port is already in use; stop your demo or choose another session" >&2
    exit 2
  fi
done

origin_addr="127.0.0.1:3000"
edge_addr="127.0.0.1:8080"
article_id=42
article_url="http://$edge_addr/article/$article_id"
origin_counters_url="http://$origin_addr/counters"
edge_status_url="http://$edge_addr/.well-known/radis/status"
edge_invalidate_url="http://$edge_addr/.well-known/radis/invalidate"
auth_token="demo-secret"
group="article:$article_id"
new_text="edited straight at the origin, edge never saw it"

log_dir="$(mktemp -d)"
origin_pid=""
edge_pid=""
stage="startup"
printf '<h1>Article %s</h1><p>Article %s has not been edited yet.</p>' \
  "$article_id" "$article_id" >"$log_dir/old-body"
printf '<h1>Article %s</h1><p>%s</p>' "$article_id" "$new_text" >"$log_dir/new-body"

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
  if (( status != 0 )); then
    for log in "$log_dir/origin.log" "$log_dir/edge.log"; do
      if [[ -f "$log" ]]; then
        echo "walkthrough: last lines of $log" >&2
        tail -n 10 "$log" >&2
      fi
    done
  fi
  rm -rf "$log_dir"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
  echo "walkthrough: $stage: $*" >&2
  exit 1
}

# Poll a URL until it answers or a deadline passes — no fixed sleeps.
wait_for() {
  local url="$1" deadline_s="$2" name="$3" pid="$4"
  local deadline=$((SECONDS + deadline_s))
  while true; do
    kill -0 "$pid" 2>/dev/null || fail "$name exited before becoming ready"
    if curl --noproxy '*' --connect-timeout 1 --max-time 2 -fsS -o /dev/null "$url" 2>/dev/null; then
      kill -0 "$pid" 2>/dev/null || fail "$name exited during readiness check"
      return
    fi
    if (( SECONDS >= deadline )); then
      echo "walkthrough: timed out after ${deadline_s}s waiting for $name at $url" >&2
      return 1
    fi
    sleep 0.2
  done
}

# Display and assertions use the same response. A 204 for an empty group
# is legitimate; only the following read establishes that our article changed.
request() {
  response_status="$(curl --noproxy '*' --connect-timeout 2 --max-time 10 -sS \
    -D "$log_dir/headers" -o "$log_dir/body" -w '%{http_code}' "$@")" \
    || fail "HTTP request did not complete"
}

expect_status() {
  [[ "$response_status" == "$1" ]] || fail "expected HTTP $1, got $response_status"
}

expect_body() {
  cmp -s "$log_dir/body" "$log_dir/$1-body" || fail "expected $1 article body"
}

expect_hit() {
  grep -Eiq '^cache-status: radis-edge; hit([;[:space:]]|$)' "$log_dir/headers" \
    || fail "expected a cache hit"
}

show_response() {
  grep -Ei '^HTTP/|^cache-status:' "$log_dir/headers"
  cat "$log_dir/body"
  echo
}

act() {
  echo
  echo "════════════════════════════════════════════════════════════════════"
  echo "  $*"
  echo "════════════════════════════════════════════════════════════════════"
}

narrate() {
  echo "  » $*"
}

show_cmd() {
  echo "\$ $*"
}

pause() {
  sleep "${1:-1.5}"
}

# --- Act 1-2: start the origin and radis-edge ------------------------------
act "1-2. Start the origin (slow, 300ms render) and radis-edge in front of it"

show_cmd "origin --listen $origin_addr --delay-ms 300"
"$origin_bin" --listen "$origin_addr" --delay-ms 300 >"$log_dir/origin.log" 2>&1 &
origin_pid=$!
wait_for "$origin_counters_url" 15 "origin" "$origin_pid"
narrate "origin is up on $origin_addr"

show_cmd "radis-edge --listen $edge_addr --origin $origin_addr --auth-token $auth_token --invalidate-origin http://$edge_addr"
"$edge_bin" --listen "$edge_addr" --origin "$origin_addr" --auth-token "$auth_token" \
  --invalidate-origin "http://$edge_addr" \
  >"$log_dir/edge.log" 2>&1 &
edge_pid=$!
wait_for "$edge_status_url" 15 "radis-edge" "$edge_pid"
narrate "radis-edge is up on $edge_addr, forwarding to $origin_addr"
pause

# --- Act 3: the stampede collapses -----------------------------------------
act "3. Stampede: 2,000 concurrent cold requests for the same article"

show_cmd "blast --url $article_url --concurrency 2000 --requests 2000"
"$blast_bin" --url "$article_url" --concurrency 2000 --requests 2000 \
  --origin-counters "$origin_counters_url" --edge-status "$edge_status_url" --assert-max-origin 1 \
  | tee "$log_dir/blast.txt"
grep -Eq '^  errors[[:space:]]*: 0$' "$log_dir/blast.txt"
grep -Eq '^origin requests.*\(served during run: 1\)$' "$log_dir/blast.txt"
pause

# --- Act 4: the second request is a cache hit -------------------------------
act "4. The same URL again: served straight from the edge's cache"

show_cmd "curl -si $article_url"
stage="warm read"
request "$article_url"
expect_status 200
expect_body old
expect_hit
show_response
pause

# --- Act 5: an edit that bypasses the edge ----------------------------------
act "5. Edit the article DIRECTLY at the origin — bypassing the edge entirely"

show_cmd "curl -X POST --data '$new_text' http://$origin_addr/article/$article_id/edit"
stage="origin edit"
request -X POST --data "$new_text" "http://$origin_addr/article/$article_id/edit"
expect_status 200
narrate "the origin's copy has changed. The edge's cached copy has not."

show_cmd "curl -si $article_url"
stage="read before invalidation"
request "$article_url"
expect_status 200
expect_body old
expect_hit
show_response
narrate "still the OLD content — the edge doesn't know yet."
pause

# --- Act 6: out-of-band invalidation ----------------------------------------
act "6. Out-of-band invalidation: tell the edge directly, no origin round trip"

show_cmd "curl -X POST -H 'Authorization: Bearer $auth_token' -H 'Cache-Group-Invalidation: \"$group\"' -H 'RADIS-Invalidation-Origin: \"http://$edge_addr\"' -H 'Content-Length: 0' $edge_invalidate_url"
stage="first invalidation"
request -X POST -H "Authorization: Bearer $auth_token" \
  -H "Cache-Group-Invalidation: \"$group\"" \
  -H "RADIS-Invalidation-Origin: \"http://$edge_addr\"" \
  -H "Content-Length: 0" \
  "$edge_invalidate_url"
expect_status 204
show_response
pause

# --- Act 7: the next request re-fetches -------------------------------------
act "7. The same URL again: the edge re-fetches and picks up the new content"

show_cmd "curl -si $article_url"
stage="read after invalidation"
request "$article_url"
expect_status 200
show_response
expect_body new
narrate "verified the new article body after invalidation."
pause

# --- Act 8: the origin dies --------------------------------------------------
act "8. Kill the origin — and ask for the article anyway"

echo
echo "  ####################################"
echo "  ##   THE ORIGIN IS NOW DEAD.       ##"
echo "  ####################################"
echo
kill "$origin_pid"
wait "$origin_pid" 2>/dev/null || true
origin_pid=""

show_cmd "curl -si $article_url"
stage="fresh read during outage"
request "$article_url"
expect_status 200
expect_body new
expect_hit
show_response
narrate "200 — still served, straight from the edge. Nothing about the outage reaches the"
narrate "client: the application declared a shared TTL for this article, so within it the"
narrate "edge answers on the origin's behalf and the origin is free to be down."
pause

# --- Act 9: invalidation still works ----------------------------------------
act "9. Invalidate the same group again — edge up, origin dead"

show_cmd "curl -X POST -H 'Authorization: Bearer $auth_token' -H 'Cache-Group-Invalidation: \"$group\"' -H 'RADIS-Invalidation-Origin: \"http://$edge_addr\"' -H 'Content-Length: 0' $edge_invalidate_url"
stage="invalidation during outage"
request -X POST -H "Authorization: Bearer $auth_token" \
  -H "Cache-Group-Invalidation: \"$group\"" \
  -H "RADIS-Invalidation-Origin: \"http://$edge_addr\"" \
  -H "Content-Length: 0" \
  "$edge_invalidate_url"
expect_status 204
show_response
narrate "204 — invalidation only touches the edge's own index. It never needed the origin."
pause

# --- Act 10: invalidation is strict -------------------------------------------
act "10. The same URL again: origin dead, entry invalidated — what happens?"

show_cmd "curl -si $article_url"
stage="invalidated read during outage"
request "$article_url"
expect_status 502
grep -Eiq '^cache-status:.*detail="invalidated"' "$log_dir/headers" \
  || fail "expected the invalidated-entry diagnostic"
if grep -Fq '<h1>Article' "$log_dir/body"; then
  fail "the error response must not contain the cached article"
fi
show_response
echo
narrate "502. And that is the correct answer."
narrate "Invalidation is strict: later reads cannot reuse an invalidated response until"
narrate "the origin has validated or replaced it — not fresh, not stale-while-revalidate, not"
narrate "stale-if-error. A cache cannot tell 'merely old' from 'known wrong', and an"
narrate "invalidation means the application has withdrawn that response from reuse."
narrate "The bytes are still there — invalidation marks, it does not destroy, so the entry"
narrate "stays as a revalidation candidate. What the edge will not do is hand them to a"
narrate "client that has not had them revalidated. Note the header: it says so."
echo
narrate "Acts 8 and 10 are the same request against the same dead origin, one"
narrate "invalidation apart:"
narrate "  · cached, no invalidation  -> served, exactly as the application declared"
narrate "  · invalidated              -> fail closed until successful validation or replacement"
narrate "An origin response already in flight at acknowledgment may finish; this walkthrough"
narrate "checks subsequent reads, not cancellation of responses already being delivered."
narrate "walkthrough: PASS — checked the article bodies, acknowledgments and outage responses."
echo

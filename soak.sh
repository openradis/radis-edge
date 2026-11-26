#!/usr/bin/env bash
# A churn soak for `radis-edge`, with an RSS acceptance threshold.
#
# WHY THIS EXISTS
#
# An internal pre-launch hardening audit (RES-02 and §M1) measured a
# constant live set of 1,000 × 64 KiB cached bodies through five complete
# replacement rounds and watched process RSS climb from 95.8 MiB to
# 212.7 MiB without coming back after five idle seconds. Ten
# 10,000-connection bursts reached 1.44 GiB retained. The logical cache was
# bounded the whole time; the allocator's resident pages were not. That is
# request-churn behaviour in the allocator and in Pingora, not a live-entry
# or live-socket leak — and it is still the reason a `radis-edge` deployment
# needs a process memory limit and a restart/alert policy rather than a
# hopeful assumption. See DEPLOYMENT.md.
#
# `--max-cache-bytes` bounds what the cache *logically* owns. This script is
# how you find out what the *process* does with that on your kernel, your
# allocator and your hardware, before it finds out for you in production.
#
# WHAT IT DOES
#
# Starts a deterministic origin and an edge in front of it, then drives
# replacement rounds: each round fetches `--keys` distinct cold URLs whose
# key space is disjoint from every earlier round, so every round completely
# replaces the previous live set. Process RSS and VmHWM are sampled from
# /proc after each round. It exits non-zero if peak RSS exceeds
# `--rss-threshold-mib`, if any request fails, or if the cache exceeds a
# bound it was configured with.
#
# It is deliberately NOT wired into CI. The number it produces is a property
# of the host it runs on; gating a shared runner on it would make the runner
# the thing under test.
#
# USAGE
#
#   bash edge/radis-edge/soak.sh              # 30 minutes, the default soak
#   bash edge/radis-edge/soak.sh --quick      # 5 minutes, for a smoke check
#   bash edge/radis-edge/soak.sh --duration-secs 3600 --rss-threshold-mib 768
#
# Requires the release binary:
#   cargo build --release -p radis-edge
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
edge_bin="${RADIS_EDGE_BIN:-$repo_root/target/release/radis-edge}"

# ── defaults ──────────────────────────────────────────────────────────────
# The live set is `--keys` × `--entry-size` = 62.5 MiB of bodies, matching
# the audit's M1 shape. `--max-cache-bytes` is set just under it on purpose,
# so the byte budget is genuinely the binding bound and every round both
# fills and evicts.
duration_secs=1800
entry_size=65536
keys=1000
concurrency=64
max_cache_bytes=$((48 * 1024 * 1024))
max_entries=1000
# Peak RSS we are willing to accept. On the audit host, two `--quick` runs
# at the defaults below (48 MiB budget, ~1.7M requests each over five
# minutes) peaked at 287.1 MiB and 340.9 MiB — 6–7× the logical budget —
# with a slow upward creep rather than a flat line. 768 MiB is 16× the
# budget: loose enough not to fail on ordinary allocator behaviour over a
# long run, tight enough that unbounded growth — the thing this soak exists
# to catch — cannot hide under it. Set it to the memory limit you actually
# intend to impose.
rss_threshold_mib=768
origin_port=45901
edge_port=45981
report_interval_secs=15
threads=""

usage() {
  # The header comment block, up to (but not including) `set -euo pipefail`.
  sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
  cat <<EOF

Options (defaults in brackets):
  --quick                    5-minute profile [off]
  --duration-secs <n>        how long to churn [$duration_secs]
  --entry-size <bytes>       origin body size per key [$entry_size]
  --keys <n>                 distinct cold keys per round [$keys]
  --concurrency <n>          client connections [$concurrency]
  --max-cache-bytes <n>      edge --max-cache-bytes [$max_cache_bytes]
  --max-entries <n>          edge --max-entries [$max_entries]
  --rss-threshold-mib <n>    fail above this peak RSS [$rss_threshold_mib]
  --report-interval-secs <n> seconds between printed samples [$report_interval_secs]
  --threads <n>              edge worker threads [available parallelism]
  --origin-port <n>          [$origin_port]
  --edge-port <n>            [$edge_port]
  -h, --help                 this text
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --quick)               duration_secs=300; shift ;;
    --duration-secs)       duration_secs="$2"; shift 2 ;;
    --entry-size)          entry_size="$2"; shift 2 ;;
    --keys)                keys="$2"; shift 2 ;;
    --concurrency)         concurrency="$2"; shift 2 ;;
    --max-cache-bytes)     max_cache_bytes="$2"; shift 2 ;;
    --max-entries)         max_entries="$2"; shift 2 ;;
    --rss-threshold-mib)   rss_threshold_mib="$2"; shift 2 ;;
    --report-interval-secs) report_interval_secs="$2"; shift 2 ;;
    --threads)             threads="$2"; shift 2 ;;
    --origin-port)         origin_port="$2"; shift 2 ;;
    --edge-port)           edge_port="$2"; shift 2 ;;
    -h|--help)             usage; exit 0 ;;
    *) echo "soak: unknown option $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ ! -x "$edge_bin" ]]; then
  echo "soak: missing release binary: $edge_bin" >&2
  echo "run first: cargo build --release -p radis-edge" >&2
  exit 1
fi
command -v python3 >/dev/null || { echo "soak: python3 is required" >&2; exit 1; }

workdir="$(mktemp -d)"
origin_pid=""
edge_pid=""

cleanup() {
  local status=$?
  trap - EXIT INT TERM

  # radis-edge (pingora) treats SIGTERM as a *graceful* shutdown with a
  # multi-minute default grace period, so a plain `kill` here would hang
  # this script; SIGINT is pingora's fast-shutdown signal and returns
  # near-instantly. The origin is a plain python process, so the default
  # SIGTERM disposition is right for it. Both are waited on, so this script
  # never leaves an orphan holding a port.
  if [[ -n "$edge_pid" ]]; then
    kill -INT "$edge_pid" 2>/dev/null || true
    wait "$edge_pid" 2>/dev/null || true
  fi
  if [[ -n "$origin_pid" ]]; then
    kill "$origin_pid" 2>/dev/null || true
    wait "$origin_pid" 2>/dev/null || true
  fi
  rm -rf "$workdir"
  exit "$status"
}
trap cleanup EXIT INT TERM

# Poll a URL until it answers or a deadline passes — no fixed sleeps.
wait_for() {
  local url="$1" deadline_s="$2" name="$3"
  local deadline=$((SECONDS + deadline_s))
  until curl -fsS -o /dev/null "$url" 2>/dev/null; do
    if (( SECONDS >= deadline )); then
      echo "soak: timed out after ${deadline_s}s waiting for $name at $url" >&2
      return 1
    fi
    sleep 0.2
  done
}

# ── the origin and the churn client ───────────────────────────────────────
# One stdlib-only python program with two modes. It is the same shape as
# `tools/hardening-audit/origin.py` and `load.py` used for the audit's §M1
# — a `/body/{size}` route with a fixed cacheable policy, and a persistent
# connection client at fixed concurrency — carried here so this script runs
# in a checkout that has only the edge.
cat >"$workdir/soak.py" <<'PYEOF'
"""Deterministic origin and replacement-round churn client for soak.sh."""

import argparse
import http.client
import json
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

CHUNK = b"x" * 65536


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, _format, *_args):
        pass

    def do_GET(self):
        path = urlsplit(self.path).path
        if not path.startswith("/body/"):
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        try:
            size = int(path.removeprefix("/body/"))
        except ValueError:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Cache-Control", "public, max-age=600")
        self.send_header("Content-Length", str(size))
        self.end_headers()
        remaining = size
        while remaining:
            part = CHUNK[: min(remaining, len(CHUNK))]
            self.wfile.write(part)
            remaining -= len(part)


def serve(args):
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    server.daemon_threads = True
    server.serve_forever()


def proc_kib(pid):
    values = {}
    with open(f"/proc/{pid}/status") as fh:
        for line in fh:
            if line.startswith(("VmRSS:", "VmHWM:")):
                values[line.split(":")[0]] = int(line.split()[1])
    return values["VmRSS"], values["VmHWM"]


def status(url):
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.load(response)


def one_round(args, offset):
    failures = [0]
    lock = threading.Lock()

    def worker(worker_id):
        local = 0
        conn = http.client.HTTPConnection("127.0.0.1", args.edge_port, timeout=60)
        for i in range(worker_id, args.keys, args.concurrency):
            try:
                conn.request("GET", f"/body/{args.entry_size}?k={offset + i}")
                response = conn.getresponse()
                body = response.read()
                if response.status != 200 or len(body) != args.entry_size:
                    local += 1
            except Exception:
                local += 1
                conn.close()
                conn = http.client.HTTPConnection(
                    "127.0.0.1", args.edge_port, timeout=60
                )
        conn.close()
        with lock:
            failures[0] += local

    threads = [
        threading.Thread(target=worker, args=(w,)) for w in range(args.concurrency)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return failures[0]


def churn(args):
    status_url = f"http://127.0.0.1:{args.edge_port}/.well-known/radis/status"
    rss, hwm = proc_kib(args.pid)
    peak = rss
    print(
        f"  {'startup':>10}  RSS {rss / 1024:8.1f} MiB  HWM {hwm / 1024:8.1f} MiB",
        flush=True,
    )

    started = time.monotonic()
    deadline = started + args.duration_secs
    rounds = 0
    failures = 0
    max_entries_seen = 0
    last_report = 0.0
    while time.monotonic() < deadline:
        rounds += 1
        failures += one_round(args, offset=rounds * 10_000_000)
        rss, hwm = proc_kib(args.pid)
        peak = max(peak, rss)
        entries = status(status_url)["entries"]
        max_entries_seen = max(max_entries_seen, entries)
        # Every round is measured; only some are printed. A round can take
        # well under a second on loopback, and a 30-minute soak that prints
        # thousands of lines buries the shape of the curve it exists to
        # show.
        now = time.monotonic()
        if rounds == 1 or now - last_report >= args.report_interval_secs:
            last_report = now
            print(
                f"  {'round ' + str(rounds):>10}  RSS {rss / 1024:8.1f} MiB"
                f"  HWM {hwm / 1024:8.1f} MiB  entries {entries:>7,}"
                f"  failures {failures}  t+{now - started:6.0f}s",
                flush=True,
            )

    time.sleep(5)
    rss, hwm = proc_kib(args.pid)
    peak = max(peak, rss)
    print(
        f"  {'idle 5s':>10}  RSS {rss / 1024:8.1f} MiB  HWM {hwm / 1024:8.1f} MiB",
        flush=True,
    )

    print()
    print(f"  rounds completed   {rounds}")
    print(f"  requests           {rounds * args.keys:,}")
    print(f"  request failures   {failures}")
    print(f"  peak entries       {max_entries_seen:,} (bound {args.max_entries:,})")
    print(f"  peak RSS           {peak / 1024:.1f} MiB")
    print(f"  RSS threshold      {args.rss_threshold_mib:.1f} MiB")

    verdict = 0
    if failures:
        print(f"  FAIL: {failures} request(s) did not return a complete 200")
        verdict = 1
    if max_entries_seen > args.max_entries:
        print(f"  FAIL: the store exceeded --max-entries ({max_entries_seen})")
        verdict = 1
    if peak / 1024 > args.rss_threshold_mib:
        print(
            f"  FAIL: peak RSS {peak / 1024:.1f} MiB exceeded the "
            f"{args.rss_threshold_mib:.1f} MiB acceptance threshold"
        )
        verdict = 1
    if rounds == 0:
        print("  FAIL: no churn round completed")
        verdict = 1
    if verdict == 0:
        print("  PASS")
    return verdict


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="mode", required=True)

    origin = sub.add_parser("origin")
    origin.add_argument("--port", type=int, required=True)

    load = sub.add_parser("churn")
    load.add_argument("--edge-port", type=int, required=True)
    load.add_argument("--pid", type=int, required=True)
    load.add_argument("--duration-secs", type=float, required=True)
    load.add_argument("--entry-size", type=int, required=True)
    load.add_argument("--keys", type=int, required=True)
    load.add_argument("--concurrency", type=int, required=True)
    load.add_argument("--max-entries", type=int, required=True)
    load.add_argument("--rss-threshold-mib", type=float, required=True)
    load.add_argument("--report-interval-secs", type=float, default=15.0)

    args = parser.parse_args()
    if args.mode == "origin":
        serve(args)
        return 0
    return churn(args)


if __name__ == "__main__":
    sys.exit(main())
PYEOF

live_set_mib=$(( keys * entry_size / 1024 / 1024 ))
cat <<EOF
== radis-edge churn soak ==
  edge binary        $edge_bin
  duration           ${duration_secs}s
  live set           $keys keys x $entry_size B = ~${live_set_mib} MiB of bodies per round
  concurrency        $concurrency
  --max-cache-bytes  $max_cache_bytes
  --max-entries      $max_entries
  RSS threshold      ${rss_threshold_mib} MiB
EOF

echo "== starting origin on 127.0.0.1:$origin_port =="
python3 "$workdir/soak.py" origin --port "$origin_port" &
origin_pid=$!
wait_for "http://127.0.0.1:$origin_port/body/16" 15 "origin"

echo "== starting radis-edge on 127.0.0.1:$edge_port -> 127.0.0.1:$origin_port =="
edge_args=(
  --listen "127.0.0.1:$edge_port"
  --origin "127.0.0.1:$origin_port"
  --max-entries "$max_entries"
  --max-cache-bytes "$max_cache_bytes"
)
[[ -n "$threads" ]] && edge_args+=(--threads "$threads")
RUST_LOG=error "$edge_bin" "${edge_args[@]}" >/dev/null &
edge_pid=$!
wait_for "http://127.0.0.1:$edge_port/.well-known/radis/status" 20 "radis-edge"

echo "== churning =="
python3 "$workdir/soak.py" churn \
  --edge-port "$edge_port" \
  --pid "$edge_pid" \
  --duration-secs "$duration_secs" \
  --entry-size "$entry_size" \
  --keys "$keys" \
  --concurrency "$concurrency" \
  --max-entries "$max_entries" \
  --rss-threshold-mib "$rss_threshold_mib" \
  --report-interval-secs "$report_interval_secs"

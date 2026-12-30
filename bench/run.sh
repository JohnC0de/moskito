#!/bin/bash
# Compares servers on one JSON route (`GET /posts/{id}`). On Linux, each server runs alone on core 0
# and wrk on cores 1 and 2. On macOS, servers and wrk share loopback (use ROUNDS=5 for medians).
# Needs wrk, cargo, node, bun (1.5 or later for Hyper and Elysia), and optionally go.
# workers: compare dist/base and dist/bench (both default workers) with dist/bench-elysia.
# Usage: bench/run.sh [build], then bench/run.sh
set -eu
cd "$(dirname "$0")"
if [ "${1:-}" = build ]; then
    mkdir -p dist
    npm install --silent --no-audit --no-fund
    cargo build --release --quiet --manifest-path axum/Cargo.toml
    if command -v go >/dev/null 2>&1; then
        (cd go && go build -o ../dist/bench-go .)
        (cd fiber && go build -o ../dist/bench-fiber .)
    fi
    if bun compile --help >/dev/null 2>&1; then
        (cd dist && ../node_modules/.bin/hyper add core --offline --force)
        bun compile --production --trim hyper.ts --outfile dist/bench-hyper
        bun build-elysia.ts
    fi
    blood build bench.main --release -o dist/bench
    exit
fi
ulimit -n 20000 2>/dev/null || :
os=$(uname -s)
rounds=${ROUNDS:-3} seconds=${SECONDS_EACH:-2} port=9200 out=$(mktemp) pid=
trap '[ -z "$pid" ] || kill "$pid" 2>/dev/null || :; rm -f "$out"' EXIT

cpu_us() {
    if [ "$os" = Linux ]; then
        awk -v hz="$(getconf CLK_TCK)" '{printf "%.0f\n", ($14 + $15) * 1000000 / hz}' "/proc/$1/stat"
    else
        ps -o cputime= -p "$1" | awk -F: '{
            if (NF == 2) s = $1 * 60 + $2; else s = $1 * 3600 + $2 * 60 + $3
            printf "%.0f\n", s * 1000000
        }'
    fi
}

run_server() {
    if [ "$os" = Linux ]; then exec taskset -c "${SERVER_CPU:-0}" "$@"; else exec "$@"; fi
}

run_wrk() {
    if [ "$os" = Linux ]; then taskset -c "${CLIENT_CPUS:-1,2}" wrk "$@"; else wrk "$@"; fi
}

measure() { # name command..
    name=$1; shift; port=$((port + 1))
    run_server "$@" "$port" >/dev/null 2>&1 & pid=$!
    until curl -sf "http://127.0.0.1:$port/posts/7" | grep -q '"id":7,"title":"Hello from the benchmark","published":true'; do kill -0 "$pid"; sleep 0.05; done
    run_wrk -t2 -c64 -d1s -s requests.lua "http://127.0.0.1:$port" >/dev/null
    for c in 64 1000; do
        before=$(cpu_us "$pid")
        result=$(run_wrk -t2 -c$c -d"${seconds}s" --latency -s requests.lua "http://127.0.0.1:$port")
        after=$(cpu_us "$pid")
        echo "$result" | awk -v name="$name" -v c=$c -v us=$((after - before)) '
            / 99%/ { p = $2; ms = p + 0; if (p ~ /us$/) ms /= 1000; else if (p !~ /ms$/) ms *= 1000 }
            /requests in/ { n = $1 } /Requests\/sec/ { rps = $2 } /Non-2xx|Socket errors/ { bad = $0 }
            END { print name "|" c "|" rps "|" ms "|" (n > 0 ? us / n : 0) "|" bad }' | tee -a "$out" >&2
    done
    kill "$pid"; wait "$pid" 2>/dev/null || :; pid=
}

for _ in $(seq "$rounds"); do
    if [ "${1:-}" = workers ]; then
        measure "Upstream" dist/base serve
        measure "Fork" dist/bench serve
        measure "Elysia 2 (Bun AoT)" dist/bench-elysia
        continue
    fi
    measure "Moskito (inline)" dist/bench net
    measure "Blood http.serve" dist/bench blood
    measure "Rust axum" axum/target/release/bench-axum
    measure "Moskito (16 workers)" dist/bench serve
    if [ -x dist/bench-hyper ]; then
        measure "Hyper (Bun AoT)" dist/bench-hyper
    fi
    if [ -x dist/bench-elysia ]; then
        measure "Elysia 2 (Bun AoT)" dist/bench-elysia
    fi
    if [ -x dist/bench-fiber ]; then
        measure "Go Fiber (fasthttp)" env GOMAXPROCS=1 dist/bench-fiber
    fi
    if [ -x dist/bench-go ]; then
        measure "Go net/http" env GOMAXPROCS=1 dist/bench-go
    fi
    measure "Bun" bun servers.mjs bun
    measure "Fastify (Node)" node servers.mjs fastify
    measure "Express (Node)" node servers.mjs express
done

python3 -I - "$out" <<'PY'
import statistics, sys
rows = {}
for line in open(sys.argv[1]):
    name, c, rps, p99, cpu, bad = line.rstrip('\n').split('|')
    rows.setdefault(name, {}).setdefault(int(c), []).append((float(rps), float(p99), float(cpu)))
    if bad: sys.exit(f"{name} {c}: {bad}")
print('| | Requests/s, 64 connections | 1000 connections | Slowest 1%, 1000 connections | CPU per request |\n| --- | ---: | ---: | ---: | ---: |')
mid = lambda name, c, i: statistics.median(r[i] for r in rows[name][c])
for name in sorted(rows, key=lambda n: -mid(n, 64, 0)):
    print(f'| {name} | {mid(name, 64, 0):,.0f} | {mid(name, 1000, 0):,.0f} | {mid(name, 1000, 1):.1f} ms | {mid(name, 64, 2):.1f} µs |')
PY

#!/usr/bin/env bash
# Zajedničke funkcije za testove i merenja (izvršava se u WSL/Linux-u).
# Uključuje se sa:  source bench/common.sh

ROOT="${ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"

# Rust build ide u Linux fajl sistem (brže nego /mnt/c).
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/pdaj-target}"
[ -f "$HOME/.cargo/env" ] && source "$HOME/.cargo/env"

# Python okruženje sa pytest, psutil, matplotlib, pandas.
VENV="${VENV:-$HOME/pdaj-venv}"
PYTHON="$VENV/bin/python"

RUST_BIN="$CARGO_TARGET_DIR/release/rust-server"
LOADGEN_BIN="$CARGO_TARGET_DIR/release/loadgen"
KOTLIN_JAR="$ROOT/kotlin-server/target/kotlin-server.jar"

# Podešavanja JVM-a: fiksan heap (isti min i max) da GC ne menja veličinu heap-a tokom
# merenja. GC se bira promenljivom JVM_GC (npr. -XX:+UseZGC), podrazumevano G1.
JVM_HEAP="${JVM_HEAP:-1g}"
JVM_GC="${JVM_GC:--XX:+UseG1GC}"

# Procesori na kojima rade server i loadgen (taskset), da se ne bi otimali za ista jezgra.
SERVER_CPUS="${SERVER_CPUS:-}"
LOADGEN_CPUS="${LOADGEN_CPUS:-}"

SERVER_PID=""

ensure_venv() {
    if [ ! -x "$PYTHON" ]; then
        python3 -m venv "$VENV"
        "$PYTHON" -m pip install -q --upgrade pip
        "$PYTHON" -m pip install -q pytest psutil matplotlib pandas
    fi
}

build_rust() {
    (cd "$ROOT" && cargo build --release -q -p rust-server -p loadgen)
}

build_kotlin() {
    (cd "$ROOT/kotlin-server" && mvn -q -B package -DskipTests)
}

build_server() {
    ensure_venv
    case "$1" in
        rust) build_rust ;;
        kotlin) build_rust; build_kotlin ;;  # loadgen je uvek Rust
        *) echo "nepoznat server: $1" >&2; return 1 ;;
    esac
}

with_cpus() {
    # with_cpus "<lista procesora>" komanda...  (prazna lista = bez vezivanja)
    # Koristi `exec`, pa se poziva u pozadini (`with_cpus ... &`) ili u podljusci
    # (`( with_cpus ... )`): tada je $! baš PID servera i signal stiže do njega.
    local cpus="$1"; shift
    if [ -n "$cpus" ]; then exec taskset -c "$cpus" "$@"; else exec "$@"; fi
}

# start_server rust|kotlin PORT WORKERS LOGFILE
start_server() {
    local server="$1" port="$2" workers="$3" log="$4"
    mkdir -p "$(dirname "$log")"
    case "$server" in
        rust)
            with_cpus "$SERVER_CPUS" "$RUST_BIN" --port "$port" --workers "$workers" >"$log" 2>&1 &
            ;;
        kotlin)
            # shellcheck disable=SC2086
            with_cpus "$SERVER_CPUS" java -Xms"$JVM_HEAP" -Xmx"$JVM_HEAP" $JVM_GC \
                -jar "$KOTLIN_JAR" --port "$port" --workers "$workers" >"$log" 2>&1 &
            ;;
    esac
    SERVER_PID=$!
    # Čekamo liniju "listening" (najviše 30 s).
    for _ in $(seq 1 300); do
        if grep -q "listening" "$log" 2>/dev/null; then return 0; fi
        if ! kill -0 "$SERVER_PID" 2>/dev/null; then
            echo "server se ugasio pri pokretanju:" >&2; cat "$log" >&2; return 1
        fi
        sleep 0.1
    done
    echo "server nije počeo da sluša za 30 s" >&2
    return 1
}

stop_server() {
    if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
        kill -INT "$SERVER_PID" 2>/dev/null || true
        for _ in $(seq 1 50); do
            kill -0 "$SERVER_PID" 2>/dev/null || break
            sleep 0.1
        done
        kill -9 "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    SERVER_PID=""
}

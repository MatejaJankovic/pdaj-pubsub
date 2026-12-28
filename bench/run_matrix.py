#!/usr/bin/env python3
"""Pokreće eksperimente E1-E5 nad oba servera i upisuje rezultate u CSV.

Za svako merenje:
  1. pokreće svež proces servera, vezan za SERVER_CPUS (taskset);
  2. u pozadinskoj niti uzorkuje CPU% i RSS servera (psutil, svakih 0,5 s), od početka
     prozora merenja do kraja loadgen-a, dakle i tokom 3 s čekanja na poruke u letu;
  3. pokreće loadgen, vezan za LOADGEN_CPUS, koji meri propusnost i latenciju;
  4. gasi server (SIGINT) i spaja rezultate loadgen-a i monitora u jedan CSV red.

Serveri se smenjuju (rust, kotlin, rust, kotlin...), da bi spore promene stanja
računara (temperatura, pozadinski procesi) podjednako uticale na oba.

Primeri (posle: source bench/common.sh):
  "$PYTHON" bench/run_matrix.py --experiments E1 --reps 3
  "$PYTHON" bench/run_matrix.py --experiments all --quick    # kratka proba svega
  "$PYTHON" bench/run_matrix.py --single --subscribers 500 --rate 5000
"""

from __future__ import annotations

import argparse
import csv
import os
import resource
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import psutil

ROOT = Path(__file__).resolve().parent.parent
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", Path.home() / "pdaj-target"))
RUST_BIN = TARGET / "release" / "rust-server"
LOADGEN_BIN = TARGET / "release" / "loadgen"
KOTLIN_JAR = ROOT / "kotlin-server" / "target" / "kotlin-server.jar"

# Polazna konfiguracija; svaki eksperiment menja jedan parametar.
BASELINE = dict(subscribers=100, publishers=10, topics=10, msg_size=128, rate=1000)

# Eksperimenti: oznaka -> lista izmena polazne konfiguracije.
EXPERIMENTS: dict[str, list[dict]] = {
    # E1: broj klijenata (pretplatnika). Ukupno isporuka/s = rate * subscribers / topics.
    "E1": [dict(subscribers=n, rate=200) for n in (10, 100, 500, 1000, 2500, 5000)],
    # E2: broj tema uz 1000 pretplatnika. Manje tema = veći fan-out po poruci.
    "E2": [dict(subscribers=1000, topics=t, rate=200) for t in (1, 10, 100, 1000)],
    # E3: veličina poruke.
    "E3": [dict(msg_size=s) for s in (16, 128, 1024, 8192, 65536)],
    # E4: učestalost slanja (ukupno objava/s), do zasićenja.
    "E4": [dict(rate=r) for r in (1000, 5000, 10000, 25000, 50000, 100000, 200000)],
    # E5a: uticaj garbage collector-a (samo Kotlin) pri visokom opterećenju.
    "E5gc": [dict(rate=r, gc=gc) for r in (10000, 50000) for gc in ("G1", "ZGC", "Parallel")],
    # E5b: memorija po neaktivnoj konekciji (bez objava).
    "E5mem": [dict(subscribers=n, rate=0, publishers=0) for n in (1000, 5000, 10000)],
}

GC_FLAGS = {"G1": "-XX:+UseG1GC", "ZGC": "-XX:+UseZGC", "Parallel": "-XX:+UseParallelGC"}

EXTRA_COLUMNS = [
    "experiment", "rep", "gc", "server_cpu_avg", "server_cpu_max",
    "server_rss_avg_mb", "server_rss_max_mb", "server_threads", "startup_ms",
]


def raise_fd_limit() -> None:
    """Hiljade konekcija = hiljade otvorenih fajl deskriptora (podrazumevano je 1024)."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = 200_000 if hard == resource.RLIM_INFINITY else min(200_000, hard)
    resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))


def taskset(cpus: str | None, cmd: list[str]) -> list[str]:
    return ["taskset", "-c", cpus, *cmd] if cpus else cmd


def server_command(server: str, port: int, workers: int, gc: str, heap: str) -> list[str]:
    if server == "rust":
        return [str(RUST_BIN), "--port", str(port), "--workers", str(workers)]
    # "kotlin" = Dispatchers.Default (idiomatski), "kotlin-fixed" = obični Java bazen niti.
    dispatcher = "fixed" if server == "kotlin-fixed" else "default"
    return [
        "java", f"-Xms{heap}", f"-Xmx{heap}", GC_FLAGS[gc],
        # Dodatne JVM opcije, npr. JVM_EXTRA="-Xlog:gc:file=gc.log" za dnevnik sakupljača.
        *os.environ.get("JVM_EXTRA", "").split(),
        "-jar", str(KOTLIN_JAR), "--port", str(port), "--workers", str(workers),
        "--dispatcher", dispatcher,
    ]


class Monitor(threading.Thread):
    """Uzorkuje CPU% i RSS procesa servera dok se ne zaustavi."""

    def __init__(self, pid: int, interval: float = 0.5):
        super().__init__(daemon=True)
        self.proc = psutil.Process(pid)
        self.interval = interval
        self.measuring = threading.Event()  # uzorci se beleže od početka prozora merenja
        self.stopped = threading.Event()
        self.cpu: list[float] = []
        self.rss: list[float] = []
        self.threads = 0

    def run(self) -> None:
        self.proc.cpu_percent(None)  # prvi poziv samo postavlja početnu tačku
        while not self.stopped.wait(self.interval):
            try:
                cpu = self.proc.cpu_percent(None)
                rss = self.proc.memory_info().rss / (1024 * 1024)
                self.threads = max(self.threads, self.proc.num_threads())
            except psutil.Error:
                return
            if self.measuring.is_set():
                self.cpu.append(cpu)
                self.rss.append(rss)

    def summary(self) -> dict:
        avg = lambda xs: sum(xs) / len(xs) if xs else 0.0
        return dict(
            server_cpu_avg=round(avg(self.cpu), 1),
            server_cpu_max=round(max(self.cpu, default=0.0), 1),
            server_rss_avg_mb=round(avg(self.rss), 1),
            server_rss_max_mb=round(max(self.rss, default=0.0), 1),
            server_threads=self.threads,
        )


def run_once(server: str, cfg: dict, args, experiment: str, rep: int) -> dict:
    gc = cfg.get("gc", "G1") if server.startswith("kotlin") else ""
    port = args.port
    log_dir = ROOT / "results" / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    tag = f"{experiment}-{server}-{rep}-" + "-".join(f"{k}{v}" for k, v in cfg.items())
    log = open(log_dir / f"{tag}.log", "w")

    # 1. Server.
    started = time.monotonic()
    proc = subprocess.Popen(
        taskset(args.server_cpus, server_command(server, port, args.workers, gc or "G1", args.heap)),
        stdout=subprocess.PIPE, stderr=log, text=True,
    )
    line = proc.stdout.readline()
    if "listening" not in line:
        proc.kill()
        raise RuntimeError(f"{server} se nije pokrenuo: {line!r} (vidi {log.name})")
    startup_ms = round((time.monotonic() - started) * 1000)
    # Ostatak izlaza servera ide u log, u pozadini (da se bafer ne bi napunio).
    out_thread = threading.Thread(target=lambda: log.write(proc.stdout.read()), daemon=True)
    out_thread.start()

    # 2. Monitor: beleži od početka prozora merenja (posle povezivanja i zagrevanja) do kraja
    # loadgen-a. U prosek CPU-a zato ulaze i 3 s čekanja na kraju (vidi rad, 7.3).
    monitor = Monitor(proc.pid)
    monitor.start()

    # 3. Loadgen.
    tmp_csv = ROOT / "results" / ".last_run.csv"
    tmp_csv.unlink(missing_ok=True)
    params = {**BASELINE, **{k: v for k, v in cfg.items() if k != "gc"}}
    cmd = taskset(args.loadgen_cpus, [
        str(LOADGEN_BIN), "--port", str(port), "--server", server, "--label", experiment,
        "--subscribers", str(params["subscribers"]), "--publishers", str(params["publishers"]),
        "--topics", str(params["topics"]), "--msg-size", str(params["msg_size"]),
        "--rate", str(params["rate"]), "--duration", str(args.duration),
        "--warmup", str(args.warmup), "--csv", str(tmp_csv),
    ])
    lg = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    # I loadgen se prati: ako je on zasićen (blizu 100% po svom procesoru), merenje
    # pokazuje granicu klijenta, a ne servera.
    lg_monitor = Monitor(lg.pid)
    lg_monitor.start()

    # Prozor merenja počinje kada loadgen završi povezivanje + zagrevanje.
    def mark_window():
        for err_line in lg.stderr:
            log.write("[loadgen] " + err_line)
            if err_line.startswith("subscribed in"):
                time.sleep(args.warmup)
                monitor.measuring.set()
                lg_monitor.measuring.set()
    reader = threading.Thread(target=mark_window, daemon=True)
    reader.start()

    try:
        lg.wait(timeout=args.duration + args.warmup + 600)
    finally:
        reader.join(timeout=5)
        monitor.stopped.set()
        monitor.join()
        lg_monitor.stopped.set()
        lg_monitor.join()
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        out_thread.join(timeout=5)
        log.close()

    if lg.returncode != 0 or not tmp_csv.exists():
        raise RuntimeError(f"loadgen nije uspeo ({tag}), vidi results/logs/{tag}.log")
    with open(tmp_csv) as f:
        row = next(csv.DictReader(f))
    row.update(monitor.summary())
    row.update(experiment=experiment, rep=rep, gc=gc, startup_ms=startup_ms)
    lg_summary = lg_monitor.summary()
    row.update(loadgen_cpu_avg=lg_summary["server_cpu_avg"], loadgen_cpu_max=lg_summary["server_cpu_max"])
    return row


def append_row(path: Path, row: dict) -> None:
    new = not path.exists()
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(row.keys()))
        if new:
            writer.writeheader()
        writer.writerow(row)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--experiments", default="all", help="npr. E1,E3 ili all")
    p.add_argument("--servers", default="rust,kotlin", help="rust, kotlin, kotlin-fixed")
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--warmup", type=int, default=10)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--heap", default="1g")
    p.add_argument("--port", type=int, default=7000)
    p.add_argument("--server-cpus", default=os.environ.get("SERVER_CPUS", "0-3"))
    p.add_argument("--loadgen-cpus", default=os.environ.get("LOADGEN_CPUS", "4-7"))
    p.add_argument("--out", default=str(ROOT / "results" / "results.csv"))
    p.add_argument("--quick", action="store_true", help="1 ponavljanje, 5 s merenja, 3 s zagrevanja")
    p.add_argument("--single", action="store_true", help="jedno merenje sa zadatim parametrima")
    for key in BASELINE:
        p.add_argument(f"--{key.replace('_', '-')}", type=int)
    p.add_argument("--gc", choices=list(GC_FLAGS))
    args = p.parse_args()

    if args.quick:
        args.reps, args.duration, args.warmup = 1, 5, 3
    raise_fd_limit()
    servers = args.servers.split(",")

    if args.single:
        cfg = {k: getattr(args, k) for k in BASELINE if getattr(args, k) is not None}
        if args.gc:
            cfg["gc"] = args.gc
        plan = [("single", cfg)]
    else:
        names = list(EXPERIMENTS) if args.experiments == "all" else args.experiments.split(",")
        plan = [(name, cfg) for name in names for cfg in EXPERIMENTS[name]]

    total = sum(len([s for s in servers if not (n == "E5gc" and s != "kotlin")]) for n, _ in plan) * args.reps
    done = 0
    t0 = time.monotonic()
    out = Path(args.out)
    for experiment, cfg in plan:
        for rep in range(1, args.reps + 1):
            for server in servers:
                if experiment == "E5gc" and server != "kotlin":
                    continue  # GC postoji samo na JVM-u
                done += 1
                desc = ", ".join(f"{k}={v}" for k, v in cfg.items())
                print(f"[{done}/{total}] {experiment} {server} rep{rep}: {desc}", flush=True)
                try:
                    row = run_once(server, cfg, args, experiment, rep)
                except Exception as exc:  # jedno neuspelo merenje ne prekida ceo niz
                    print(f"    GREŠKA: {exc}", flush=True)
                    continue
                append_row(out, row)
                print(
                    f"    delivery={float(row['delivery_rate']):.0f}/s "
                    f"p50={row['lat_p50_us']}us p99={row['lat_p99_us']}us "
                    f"loss={row['loss_pct']}% cpu={row['server_cpu_avg']}% rss={row['server_rss_max_mb']}MB "
                    f"loadgen_cpu={row['loadgen_cpu_avg']}%",
                    flush=True,
                )
    print(f"gotovo za {(time.monotonic() - t0) / 60:.1f} min -> {out}")


if __name__ == "__main__":
    main()

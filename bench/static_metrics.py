#!/usr/bin/env python3
"""E6: metrike koje ne zavise od opterećenja.

  - linije koda (bez praznih linija, komentara i testova);
  - vreme build-a od nule i inkrementalnog build-a;
  - veličina izvršnog fajla (Rust) naspram fat jar-a (Kotlin);
  - vreme pokretanja (do linije "listening") i memorija praznog servera.

Upotreba:  "$PYTHON" bench/static_metrics.py   (posle: source bench/common.sh)
Rezultat:  results/static.csv i results/static.md
"""

from __future__ import annotations

import csv
import os
import shutil
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

import psutil

ROOT = Path(__file__).resolve().parent.parent
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", Path.home() / "pdaj-target"))
GC_FLAGS = ["-Xms1g", "-Xmx1g", "-XX:+UseG1GC"]


def count_code_lines(path: Path) -> int:
    """Broji linije koda bez praznih linija, komentara i (u Rustu) `#[cfg(test)]` modula."""
    count = 0
    in_block_comment = False
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if path.suffix == ".rs" and line == "#[cfg(test)]" and raw.startswith("#"):
            break  # testovi su na kraju fajla, u modulu `tests`
        if in_block_comment:
            if "*/" in line:
                in_block_comment = False
            continue
        if line.startswith("/*"):
            in_block_comment = "*/" not in line
            continue
        if not line or line.startswith("//"):
            continue
        count += 1
    return count


def lines_of_code() -> dict:
    rust = sorted((ROOT / "rust-server" / "src").glob("*.rs"))
    kotlin = sorted((ROOT / "kotlin-server" / "src" / "main" / "kotlin").rglob("*.kt"))
    per_file = {f"rust/{p.name}": count_code_lines(p) for p in rust}
    per_file |= {f"kotlin/{p.name}": count_code_lines(p) for p in kotlin}
    return dict(
        rust=sum(v for k, v in per_file.items() if k.startswith("rust/")),
        kotlin=sum(v for k, v in per_file.items() if k.startswith("kotlin/")),
        per_file=per_file,
    )


def timed(cmd: list[str], cwd: Path, env: dict | None = None) -> float:
    start = time.monotonic()
    subprocess.run(cmd, cwd=cwd, env=env, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return time.monotonic() - start


def build_times() -> dict:
    # Rust od nule u privremenom target folderu (kompajliraju se i sve zavisnosti: tokio...).
    with tempfile.TemporaryDirectory() as tmp:
        env = {**os.environ, "CARGO_TARGET_DIR": tmp}
        rust_clean = timed(["cargo", "build", "--release", "-p", "rust-server"], ROOT, env)
        (ROOT / "rust-server" / "src" / "main.rs").touch()
        rust_incr = timed(["cargo", "build", "--release", "-p", "rust-server"], ROOT, env)
    # Kotlin: zavisnosti su već preuzete (Maven ih ne kompajlira, gotovi su .jar fajlovi).
    kdir = ROOT / "kotlin-server"
    kotlin_clean = timed(["mvn", "-q", "-B", "clean", "package", "-DskipTests"], kdir)
    (kdir / "src/main/kotlin/rs/ac/uns/ftn/pdaj/pubsub/Main.kt").touch()
    kotlin_incr = timed(["mvn", "-q", "-B", "package", "-DskipTests"], kdir)
    return dict(rust_clean=rust_clean, rust_incr=rust_incr, kotlin_clean=kotlin_clean, kotlin_incr=kotlin_incr)


def startup(cmd: list[str], runs: int = 10) -> tuple[float, float]:
    """Medijana vremena do linije "listening" (ms) i RSS praznog servera posle 1 s (MB)."""
    times, rss = [], []
    for _ in range(runs):
        start = time.monotonic()
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        line = proc.stdout.readline()
        if "listening" not in line:
            proc.kill()
            raise RuntimeError(f"server nije startovao: {line!r}")
        times.append((time.monotonic() - start) * 1000)
        time.sleep(1)
        rss.append(psutil.Process(proc.pid).memory_info().rss / (1024 * 1024))
        proc.send_signal(2)
        proc.wait(timeout=10)
    return statistics.median(times), statistics.median(rss)


def main() -> None:
    loc = lines_of_code()
    builds = build_times()
    rust_bin = TARGET / "release" / "rust-server"
    jar = ROOT / "kotlin-server" / "target" / "kotlin-server.jar"
    subprocess.run(["cargo", "build", "--release", "-q", "-p", "rust-server"], cwd=ROOT, check=True)
    rust_start, rust_rss = startup([str(rust_bin), "--port", "7300", "--workers", "4"])
    kotlin_start, kotlin_rss = startup(["java", *GC_FLAGS, "-jar", str(jar), "--port", "7300", "--workers", "4"])
    java_home = Path(shutil.which("java")).resolve().parent.parent

    rows = [
        ("Linije koda (bez komentara i testova)", loc["rust"], loc["kotlin"], "linija"),
        ("Build od nule", round(builds["rust_clean"], 1), round(builds["kotlin_clean"], 1), "s"),
        ("Inkrementalni build (izmena main fajla)", round(builds["rust_incr"], 1), round(builds["kotlin_incr"], 1), "s"),
        ("Veličina izvršnog fajla", round(rust_bin.stat().st_size / 2**20, 1), round(jar.stat().st_size / 2**20, 1), "MB"),
        ("Potreban runtime", "nijedan (samo sistemski libc)", f"JVM ({java_home.name})", ""),
        ("Vreme pokretanja (medijana od 10)", round(rust_start), round(kotlin_start), "ms"),
        ("Memorija praznog servera (RSS)", round(rust_rss, 1), round(kotlin_rss, 1), "MB"),
    ]
    (ROOT / "results").mkdir(exist_ok=True)
    with open(ROOT / "results" / "static.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["metrika", "rust", "kotlin", "jedinica"])
        writer.writerows(rows)

    md = ["# E6: metrike koje ne zavise od opterećenja", "",
          "| Metrika | Rust | Kotlin | Jedinica |", "|---|---|---|---|"]
    md += [f"| {m} | {r} | {k} | {u} |" for m, r, k, u in rows]
    md += ["", "Linije koda po fajlu:", ""]
    md += [f"- `{name}`: {n}" for name, n in loc["per_file"].items()]
    text = "\n".join(md) + "\n"
    (ROOT / "results" / "static.md").write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()

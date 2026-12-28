# Asinhroni pub/sub server: Rust vs Kotlin

Seminarski rad iz predmeta **Paralelne i distribuirane arhitekture i jezici** (FTN, MAS RVP, 2026/27):
poređenje programskih jezika Rust i Kotlin na primeru asinhronog servera za razmenu poruka
sa komandama `SUBSCRIBE`, `UNSUBSCRIBE` i `PUBLISH`.

| | Rust | Kotlin |
|---|---|---|
| Asinhroni model | `async`/`await`, Future + tokio (multi-thread, work stealing) | `suspend` funkcije, korutine + `Dispatchers.Default` (work stealing) |
| Mreža | `tokio::net` (epoll) | `ktor-network` (Java NIO `Selector`, epoll) |
| Deljeno stanje | `Arc<RwLock<HashMap>>` | `ConcurrentHashMap` |
| Red po klijentu | `tokio::sync::mpsc` (1024) | `kotlinx.coroutines.channels.Channel` (1024) |
| Memorija | ownership, bez GC-a | JVM garbage collector (G1) |

## Struktura

```
PROTOCOL.md       specifikacija protokola (zajednička za oba servera)
rust-server/      server u Rustu: main.rs, protocol.rs, broker.rs, connection.rs
kotlin-server/    server u Kotlinu (Maven): Main.kt, Protocol.kt, Broker.kt, Connection.kt, LineReader.kt
loadgen/          generator opterećenja u Rustu (isti za oba servera)
tests/            black-box testovi protokola (pytest), isti za oba servera
bench/            skripte za merenje (run_matrix.py), grafike (plots.py) i E6 metrike
docs/             seminarski rad (.docx) i prezentacija (.pptx)
```

## Okruženje

Sve se pokreće u Linuxu (WSL 2, Ubuntu 24.04):

```bash
sudo apt install build-essential openjdk-21-jdk-headless maven python3-venv
curl https://sh.rustup.rs -sSf | sh      # Rust (stable)
source ~/.cargo/env
```

Python okruženje (`~/pdaj-venv`) i build pravi `bench/common.sh` pri prvom pokretanju testova.

## Pokretanje

```bash
# Rust server
cargo run --release -p rust-server -- --port 7000 --workers 4

# Kotlin server
(cd kotlin-server && mvn package)
java -jar kotlin-server/target/kotlin-server.jar --port 7000 --workers 4

# Ručna proba (u dva terminala)
nc localhost 7000        # SUBSCRIBE sport
nc localhost 7000        # PUBLISH sport Zvezda je pobedila 3:1
```

## Testovi

```bash
cargo test                       # unit testovi (Rust: parser i broker)
(cd kotlin-server && mvn test)   # unit testovi (Kotlin: parser, LineReader, broker)
./tests/run_tests.sh rust        # 15 black-box testova protokola nad Rust serverom
./tests/run_tests.sh kotlin      # isti testovi nad Kotlin serverom
```

## Merenja

```bash
source bench/common.sh && build_server kotlin     # build oba servera i loadgen-a
"$PYTHON" bench/run_matrix.py --experiments all   # E1–E5, 3 ponavljanja (~2 h)
"$PYTHON" bench/static_metrics.py                 # E6
"$PYTHON" bench/plots.py                          # grafici i tabele iz results/results.csv
```

Server radi na procesorima 0–3, a loadgen na 4–7 (`taskset`). Oba servera izvršavaju najviše 4
zadatka istovremeno; Kotlin proces ima i dodatne niti (ktor čita i piše sokete na `Dispatchers.IO`, uz niti JVM-a).
Svako merenje: 10 s zagrevanja, 30 s merenja, medijana od 3 ponavljanja.

| Eksperiment | Šta se menja |
|---|---|
| E1 | broj pretplatnika: 10 – 5 000 |
| E2 | broj tema: 1 – 1 000 (1 000 pretplatnika) |
| E3 | veličina poruke: 16 B – 64 KB |
| E4 | učestalost: 1 000 – 200 000 objava/s |
| E5 | GC na JVM-u (G1, ZGC, Parallel) i memorija po neaktivnoj konekciji |
| E6 | linije koda, vreme build-a, veličina programa, vreme pokretanja |
| E7 | zagrevanje JVM-a: prvih 5 s rada naspram 5 s posle 25 s (`bench/extra_e7.sh`) |

Rezultati se upisuju u `results/` (CSV, logovi), a grafici u `docs/figures/`. Ta dva foldera nisu u
repozitorijumu; izmerene vrednosti su u radu. Skripte `bench/rerun_*.sh` ponavljaju pojedinačne
eksperimente (E2, E4 i E3 sa porukama od 64 KB) u poseban CSV fajl, kada je prvo merenje imalo smetnju
iz okruženja.

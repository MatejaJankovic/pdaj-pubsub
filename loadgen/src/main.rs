//! Generator opterećenja za pub/sub servere.
//!
//! Isti alat se koristi za oba servera (Rust i Kotlin), pa razlike u rezultatima
//! potiču od servera, a ne od klijenta.
//!
//! Tok jednog merenja:
//!   1. otvori `--subscribers` konekcija; svaka se pretplati na temu `t{i % topics}`
//!      i sačeka `OK SUBSCRIBE`;
//!   2. otvori `--publishers` konekcija koje ukupno šalju `--rate` poruka u sekundi,
//!      teme redom (round-robin);
//!   3. prvih `--warmup` sekundi se ne meri (JIT zagrevanje JVM-a, keširanje...),
//!      zatim se meri `--duration` sekundi;
//!   4. posle slanja se čeka `--drain` sekundi da stignu poruke "u letu", pa se
//!      ispisuje rezultat (CSV red).
//!
//! Latencija: svaka poruka nosi vreme slanja `ts` (nanosekunde od starta loadgen-a).
//! Izdavači i pretplatnici su u ISTOM procesu i koriste isti monotoni sat (`Instant`),
//! pa je `sada - ts` tačna latencija objava → isporuka, bez sinhronizacije satova.

use std::fs::OpenOptions;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use clap::Parser;
use futures_util::stream::{self, StreamExt};
use hdrhistogram::Histogram;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::watch;

#[derive(Parser, Debug, Clone)]
#[command(about = "Generator opterećenja za pub/sub servere")]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    #[arg(long, default_value_t = 7000)]
    port: u16,
    /// Broj pretplatnika (konekcija koje primaju poruke).
    #[arg(long, default_value_t = 100)]
    subscribers: usize,
    /// Broj izdavača (konekcija koje šalju poruke).
    #[arg(long, default_value_t = 10)]
    publishers: usize,
    /// Broj tema; pretplatnik i dobija temu t{i % topics}.
    #[arg(long, default_value_t = 10)]
    topics: usize,
    /// Veličina poruke u bajtovima (deo posle "PUBLISH <topic> ").
    #[arg(long, default_value_t = 128)]
    msg_size: usize,
    /// Ukupan broj objava u sekundi (svi izdavači zajedno). 0 = bez objava (samo
    /// neaktivne konekcije, za merenje memorije po konekciji).
    #[arg(long, default_value_t = 1000)]
    rate: u64,
    /// Trajanje merenja u sekundama.
    #[arg(long, default_value_t = 30)]
    duration: u64,
    /// Zagrevanje u sekundama (ne ulazi u rezultate).
    #[arg(long, default_value_t = 5)]
    warmup: u64,
    /// Koliko sekundi se posle slanja čekaju zaostale poruke.
    #[arg(long, default_value_t = 3)]
    drain: u64,
    /// Najviše istovremenih pokušaja povezivanja.
    #[arg(long, default_value_t = 200)]
    connect_concurrency: usize,
    /// Broj radnih niti loadgen-a (podrazumevano: broj dostupnih procesora).
    #[arg(long)]
    threads: Option<usize>,
    /// Naziv servera koji se meri (upisuje se u CSV), npr. "rust" ili "kotlin".
    #[arg(long, default_value = "unknown")]
    server: String,
    /// Oznaka eksperimenta (upisuje se u CSV), npr. "E1".
    #[arg(long, default_value = "")]
    label: String,
    /// CSV fajl u koji se dodaje red sa rezultatom (zaglavlje se piše ako fajl ne postoji).
    #[arg(long)]
    csv: Option<PathBuf>,
}

/// Zajednička početna tačka merenja vremena za sve taskove.
static BASE: OnceLock<Instant> = OnceLock::new();

fn now_ns() -> u64 {
    BASE.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

/// Broj delova (shard-ova) zajedničkog histograma, da pretplatnici ne bi
/// stalno čekali na istu bravu.
const SHARDS: usize = 16;
/// Pretplatnik lokalno skupi ovoliko latencija pre upisa u deljeni histogram.
const LOCAL_BATCH: usize = 512;

/// Rezultati koje pune pretplatnici.
struct Stats {
    histograms: Vec<Mutex<Histogram<u64>>>,
    received_in_window: AtomicU64,
    received_total: AtomicU64,
    errors: AtomicU64,
}

impl Stats {
    fn new() -> Self {
        let histograms = (0..SHARDS)
            // Opseg 1 ns .. 60 s, 3 značajne cifre (greška < 0,1%).
            .map(|_| Mutex::new(Histogram::new_with_bounds(1, 60_000_000_000, 3).unwrap()))
            .collect();
        Self {
            histograms,
            received_in_window: AtomicU64::new(0),
            received_total: AtomicU64::new(0),
            errors: AtomicU64::new(0),
        }
    }
}

/// Prozor merenja u nanosekundama: poruke poslate u [start, end) ulaze u rezultat.
#[derive(Clone, Copy)]
struct Window {
    start: u64,
    end: u64,
}

fn main() {
    let args = Args::parse();
    BASE.get_or_init(Instant::now);

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if let Some(threads) = args.threads {
        builder.worker_threads(threads);
    }
    let runtime = builder.enable_all().build().expect("tokio runtime");

    if let Err(err) = runtime.block_on(run(args)) {
        eprintln!("loadgen: {err}");
        std::process::exit(1);
    }
}

async fn run(args: Args) -> Result<(), String> {
    let topics = args.topics.max(1);

    // 1. Pretplatnici: povezivanje i pretplata, najviše `connect_concurrency` odjednom.
    eprintln!("connecting {} subscribers...", args.subscribers);
    let setup_start = Instant::now();
    let addr = format!("{}:{}", args.host, args.port);
    let readers: Vec<_> = stream::iter(0..args.subscribers)
        .map(|i| subscribe(addr.clone(), format!("t{}", i % topics)))
        .buffer_unordered(args.connect_concurrency.max(1))
        .collect()
        .await;
    let readers: Vec<_> = readers.into_iter().collect::<Result<_, _>>()?;
    eprintln!("subscribed in {:.2}s", setup_start.elapsed().as_secs_f64());

    // Koliko pretplatnika ima svaka tema (da bismo znali koliko isporuka očekujemo).
    let mut subs_per_topic = vec![0u64; topics];
    for i in 0..args.subscribers {
        subs_per_topic[i % topics] += 1;
    }
    let subs_per_topic = Arc::new(subs_per_topic);

    // 2. Prozor merenja.
    let t0 = now_ns();
    let window = Window {
        start: t0 + args.warmup * 1_000_000_000,
        end: t0 + (args.warmup + args.duration) * 1_000_000_000,
    };

    let stats = Arc::new(Stats::new());
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut subscriber_tasks = Vec::with_capacity(readers.len());
    for (i, reader) in readers.into_iter().enumerate() {
        subscriber_tasks.push(tokio::spawn(read_messages(
            reader,
            i % SHARDS,
            window,
            Arc::clone(&stats),
            stop_rx.clone(),
        )));
    }

    // 3. Izdavači.
    let publishers = if args.rate == 0 { 0 } else { args.publishers.max(1) };
    let mut publisher_tasks = Vec::with_capacity(publishers);
    for p in 0..publishers {
        let stream = TcpStream::connect(&addr).await.map_err(|e| format!("connect publisher: {e}"))?;
        stream.set_nodelay(true).ok();
        // Raspodela ukupne učestalosti na izdavače (ostatak ide prvim izdavačima).
        let rate = args.rate / publishers as u64 + u64::from((p as u64) < args.rate % publishers as u64);
        publisher_tasks.push(tokio::spawn(publish_messages(
            stream,
            p,
            rate,
            topics,
            args.msg_size,
            window,
            Arc::clone(&subs_per_topic),
        )));
    }

    if publishers == 0 {
        // Samo neaktivne konekcije (merenje memorije servera po konekciji).
        tokio::time::sleep(Duration::from_secs(args.warmup + args.duration)).await;
    }

    let mut sent_in_window = 0u64;
    let mut expected = 0u64;
    for task in publisher_tasks {
        let (sent, exp) = task.await.map_err(|e| e.to_string())??;
        sent_in_window += sent;
        expected += exp;
    }

    // 4. Čekamo zaostale poruke, pa zaustavljamo pretplatnike.
    tokio::time::sleep(Duration::from_secs(args.drain)).await;
    let _ = stop_tx.send(true);
    for task in subscriber_tasks {
        let _ = task.await;
    }

    report(&args, &stats, sent_in_window, expected)
}

/// Povezuje se, šalje SUBSCRIBE i čeka potvrdu. Vraća bafer za čitanje konekcije.
async fn subscribe(addr: String, topic: String) -> Result<BufReader<TcpStream>, String> {
    let mut stream = TcpStream::connect(&addr).await.map_err(|e| format!("connect subscriber: {e}"))?;
    stream.set_nodelay(true).ok();
    stream
        .write_all(format!("SUBSCRIBE {topic}\n").as_bytes())
        .await
        .map_err(|e| format!("send SUBSCRIBE: {e}"))?;
    let mut reader = BufReader::with_capacity(64 * 1024, stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.map_err(|e| format!("read OK: {e}"))?;
    if line.trim_end() != format!("OK SUBSCRIBE {topic}") {
        return Err(format!("unexpected reply to SUBSCRIBE: {line:?}"));
    }
    Ok(reader)
}

/// Čita `MESSAGE <topic> <ts> <seq> <padding>` linije i beleži latenciju.
async fn read_messages(
    mut reader: BufReader<TcpStream>,
    shard: usize,
    window: Window,
    stats: Arc<Stats>,
    mut stop: watch::Receiver<bool>,
) {
    let mut line = Vec::with_capacity(256);
    let mut latencies: Vec<u64> = Vec::with_capacity(LOCAL_BATCH);
    let mut in_window = 0u64;
    let mut total = 0u64;

    loop {
        line.clear();
        tokio::select! {
            read = reader.read_until(b'\n', &mut line) => {
                match read {
                    Ok(0) | Err(_) => {
                        stats.errors.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                    Ok(_) => {}
                }
                let now = now_ns();
                total += 1;
                if let Some(ts) = parse_timestamp(&line) {
                    if ts >= window.start && ts < window.end {
                        in_window += 1;
                        latencies.push(now.saturating_sub(ts).max(1));
                        if latencies.len() == LOCAL_BATCH {
                            flush(&stats, shard, &mut latencies, &mut in_window, &mut total);
                        }
                    }
                }
            }
            _ = stop.changed() => break,
        }
    }
    flush(&stats, shard, &mut latencies, &mut in_window, &mut total);
}

/// Prebacuje lokalno skupljene rezultate u deljene strukture.
fn flush(stats: &Stats, shard: usize, latencies: &mut Vec<u64>, in_window: &mut u64, total: &mut u64) {
    if !latencies.is_empty() {
        let mut hist = stats.histograms[shard].lock().unwrap();
        for &l in latencies.iter() {
            hist.saturating_record(l);
        }
        latencies.clear();
    }
    stats.received_in_window.fetch_add(*in_window, Ordering::Relaxed);
    stats.received_total.fetch_add(*total, Ordering::Relaxed);
    *in_window = 0;
    *total = 0;
}

/// Iz `MESSAGE <topic> <ts> ...` izvlači `ts`.
fn parse_timestamp(line: &[u8]) -> Option<u64> {
    let mut parts = line.splitn(4, |&b| b == b' ');
    if parts.next()? != b"MESSAGE" {
        return None;
    }
    parts.next()?; // tema
    let ts = parts.next()?;
    let ts = ts.strip_suffix(b"\n").unwrap_or(ts);
    std::str::from_utf8(ts).ok()?.parse().ok()
}

/// Šalje `rate` poruka u sekundi do kraja prozora merenja.
///
/// Tempo: svake milisekunde izračunamo koliko je poruka TREBALO poslati do sada
/// (`proteklo × rate`) i pošaljemo razliku. Tajmer ima rezoluciju ~1 ms, pa poruke
/// idu u malim grupama, ali prosečna učestalost je tačna i za velike vrednosti.
async fn publish_messages(
    stream: TcpStream,
    publisher: usize,
    rate: u64,
    topics: usize,
    msg_size: usize,
    window: Window,
    subs_per_topic: Arc<Vec<u64>>,
) -> Result<(u64, u64), String> {
    let mut writer = BufWriter::with_capacity(256 * 1024, stream);
    let padding = vec![b'x'; msg_size];
    let mut line: Vec<u8> = Vec::with_capacity(msg_size + 64);
    let start = now_ns();
    let mut sent = 0u64;
    let mut seq = 0u64;
    let mut sent_in_window = 0u64;
    let mut expected = 0u64;
    let mut topic = publisher % topics;
    let mut ticker = tokio::time::interval(Duration::from_millis(1));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        ticker.tick().await;
        let now = now_ns();
        if now >= window.end {
            break;
        }
        let target = (now - start) as u128 * rate as u128 / 1_000_000_000;
        while (sent as u128) < target {
            let ts = now_ns();
            line.clear();
            // PUBLISH t<k> <ts> <seq> xxxx... ; poruka (posle teme) ima tačno msg_size bajtova
            // ako je msg_size veći od zaglavlja "<ts> <seq>".
            write!(line, "PUBLISH t{topic} {ts} {seq}").unwrap();
            let header = line.len() - (b"PUBLISH ".len() + 1 + count_digits(topic as u64) + 1);
            if msg_size > header + 1 {
                line.push(b' ');
                line.extend_from_slice(&padding[..msg_size - header - 1]);
            }
            line.push(b'\n');
            writer.write_all(&line).await.map_err(|e| format!("publish: {e}"))?;

            if ts >= window.start && ts < window.end {
                sent_in_window += 1;
                expected += subs_per_topic[topic];
            }
            sent += 1;
            seq += 1;
            topic = (topic + 1) % topics;
        }
        writer.flush().await.map_err(|e| format!("publish flush: {e}"))?;
    }
    writer.flush().await.ok();
    Ok((sent_in_window, expected))
}

fn count_digits(mut n: u64) -> usize {
    let mut digits = 1;
    while n >= 10 {
        n /= 10;
        digits += 1;
    }
    digits
}

fn report(args: &Args, stats: &Stats, sent: u64, expected: u64) -> Result<(), String> {
    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
    for shard in &stats.histograms {
        hist.add(&*shard.lock().unwrap()).map_err(|e| e.to_string())?;
    }
    let received = stats.received_in_window.load(Ordering::Relaxed);
    let lost = expected.saturating_sub(received);
    let loss_pct = if expected > 0 { lost as f64 * 100.0 / expected as f64 } else { 0.0 };
    let secs = args.duration as f64;
    let us = |ns: u64| ns as f64 / 1000.0;

    let header = "label,server,subscribers,publishers,topics,msg_size,rate,duration_s,\
sent,expected,received,lost,loss_pct,publish_rate,delivery_rate,\
lat_mean_us,lat_p50_us,lat_p90_us,lat_p99_us,lat_p999_us,lat_max_us,errors";
    let row = format!(
        "{},{},{},{},{},{},{},{},{},{},{},{},{:.4},{:.1},{:.1},{:.1},{:.1},{:.1},{:.1},{:.1},{:.1},{}",
        args.label,
        args.server,
        args.subscribers,
        if args.rate == 0 { 0 } else { args.publishers },
        args.topics,
        args.msg_size,
        args.rate,
        args.duration,
        sent,
        expected,
        received,
        lost,
        loss_pct,
        sent as f64 / secs,
        received as f64 / secs,
        hist.mean() / 1000.0,
        us(hist.value_at_quantile(0.50)),
        us(hist.value_at_quantile(0.90)),
        us(hist.value_at_quantile(0.99)),
        us(hist.value_at_quantile(0.999)),
        us(hist.max()),
        stats.errors.load(Ordering::Relaxed),
    );

    eprintln!(
        "sent={sent} expected={expected} received={received} lost={lost} ({loss_pct:.3}%)\n\
         delivery_rate={:.0}/s latency p50={:.1}us p99={:.1}us p99.9={:.1}us max={:.1}us",
        received as f64 / secs,
        us(hist.value_at_quantile(0.50)),
        us(hist.value_at_quantile(0.99)),
        us(hist.value_at_quantile(0.999)),
        us(hist.max()),
    );

    match &args.csv {
        Some(path) => {
            let exists = path.exists();
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|e| format!("csv: {e}"))?;
            if !exists {
                writeln!(file, "{header}").map_err(|e| e.to_string())?;
            }
            writeln!(file, "{row}").map_err(|e| e.to_string())?;
        }
        None => {
            println!("{header}");
            println!("{row}");
        }
    }
    Ok(())
}

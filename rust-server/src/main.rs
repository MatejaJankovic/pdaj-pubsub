//! Asinhroni pub/sub server u Rustu (tokio).
//!
//! Pokretanje:  cargo run --release -p rust-server -- --port 7000 --workers 4

mod broker;
mod connection;
mod protocol;

use std::sync::Arc;

use clap::Parser;
use tokio::net::TcpListener;

use broker::Broker;

#[derive(Parser, Debug)]
#[command(about = "Asinhroni pub/sub server (Rust + tokio)")]
struct Args {
    /// Adresa na kojoj server sluša.
    #[arg(long, default_value = "0.0.0.0")]
    host: String,

    /// TCP port.
    #[arg(long, default_value_t = 7000)]
    port: u16,

    /// Broj radnih niti tokio izvršioca (podrazumevano: broj logičkih procesora).
    #[arg(long)]
    workers: Option<usize>,
}

fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let workers = args
        .workers
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()));

    // Umesto makroa `#[tokio::main]` runtime pravimo ručno, da bismo eksplicitno zadali
    // broj radnih niti. Tako je poređenje sa Kotlinom fer (isti broj niti).
    // Multi-thread runtime ima "work stealing": besposlena nit preuzima taskove
    // iz reda zauzete niti.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()?;

    runtime.block_on(run(args.host, args.port, workers))
}

async fn run(host: String, port: u16, workers: usize) -> std::io::Result<()> {
    let listener = TcpListener::bind((host.as_str(), port)).await?;
    let broker = Arc::new(Broker::new());
    // Linija koju skripte za testiranje i merenje čekaju pre slanja zahteva.
    println!("rust-server listening on {host}:{port} (workers={workers})");

    let mut next_id: u64 = 0;
    loop {
        // `select!` čeka ono što se prvo desi: nova konekcija ili Ctrl+C.
        tokio::select! {
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _addr)) => {
                        next_id += 1;
                        // Svaka konekcija dobija svoj task. Taskovi su "zeleni": hiljade
                        // taskova dele nekoliko OS niti. `Arc::clone` samo uvećava brojač.
                        tokio::spawn(connection::handle_connection(stream, next_id, Arc::clone(&broker)));
                    }
                    // Npr. "too many open files": ne gasimo server, samo prijavimo grešku.
                    Err(err) => eprintln!("accept error: {err}"),
                }
            }
            _ = tokio::signal::ctrl_c() => {
                println!(
                    "shutting down: delivered={} dropped={}",
                    broker.delivered(),
                    broker.dropped()
                );
                return Ok(());
            }
        }
    }
}

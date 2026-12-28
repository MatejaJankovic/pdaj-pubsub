//! Obrada jedne klijentske konekcije.
//!
//! Svaka konekcija ima DVA taska:
//!   1. reader (ova funkcija): čita linije, parsira komande i poziva broker;
//!   2. writer (`writer_task`): jedini piše u soket; čita poruke iz `mpsc` reda klijenta.
//!
//! Zašto poseban writer? Objava sa jednog klijenta šalje poruke DRUGIM klijentima.
//! Kad bi izdavač pisao direktno u tuđe sokete, spor pretplatnik bi usporio izdavača.
//! Ovako izdavač samo ubaci poruku u red (`try_send`), a pisanje u soket rade writer-i
//! tih klijenata, nezavisno i paralelno.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::StreamExt;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, LinesCodec, LinesCodecError};

use crate::broker::{Broker, ClientId};
use crate::protocol::{parse_line, Command, MAX_LINE_LENGTH};

/// Kapacitet izlaznog reda jednog klijenta (vidi PROTOCOL.md, "Spori potrošači").
pub const CLIENT_QUEUE_CAPACITY: usize = 1024;

/// Obrađuje konekciju do njenog zatvaranja. `async fn` vraća Future: ništa se ne
/// izvršava dok ga tokio ne prozove (`poll`). Na svakom `.await` task može da se
/// "parkira" i oslobodi nit za druge taskove.
pub async fn handle_connection(stream: TcpStream, id: ClientId, broker: Arc<Broker>) {
    // Isključujemo Nagle-ov algoritam: male poruke šaljemo odmah, bez čekanja
    // da se skupi pun TCP segment (bitno za latenciju).
    let _ = stream.set_nodelay(true);

    // `into_split` deli soket na dve nezavisne polovine sa sopstvenim vlasništvom,
    // pa ih možemo predati različitim taskovima.
    let (read_half, write_half) = stream.into_split();

    let (tx, rx) = mpsc::channel::<Bytes>(CLIENT_QUEUE_CAPACITY);
    // `tokio::spawn` zahteva da Future bude `Send + 'static`: može da se seli između
    // niti i ne sme da pozajmljuje lokalne promenljive. Zato writer dobija vlasništvo
    // (move) nad `write_half` i `rx`.
    let writer = tokio::spawn(writer_task(write_half, rx));

    // `FramedRead` + `LinesCodec` od toka bajtova pravi tok linija, uz ograničenje dužine.
    let mut lines = FramedRead::new(read_half, LinesCodec::new_with_max_length(MAX_LINE_LENGTH));

    // Teme na koje je ovaj klijent pretplaćen, da bismo ga pri prekidu uklonili iz brokera.
    let mut my_topics: HashSet<String> = HashSet::new();

    while let Some(result) = lines.next().await {
        let line = match result {
            Ok(line) => line,
            Err(LinesCodecError::MaxLineLengthExceeded) => {
                let _ = tx.send(Bytes::from_static(b"ERROR line too long\n")).await;
                break;
            }
            Err(LinesCodecError::Io(err)) if err.kind() == io::ErrorKind::InvalidData => {
                let _ = tx.send(Bytes::from_static(b"ERROR invalid utf-8\n")).await;
                break;
            }
            Err(LinesCodecError::Io(_)) => break, // klijent je prekinuo vezu
        };

        let reply = match parse_line(&line) {
            Ok(Command::Subscribe(topic)) => {
                // Broker dobija klon `tx`; kanal ostaje otvoren dok postoji bar jedan Sender.
                broker.subscribe(topic, id, tx.clone());
                my_topics.insert(topic.to_string());
                Some(format!("OK SUBSCRIBE {topic}\n"))
            }
            Ok(Command::Unsubscribe(topic)) => {
                broker.unsubscribe(topic, id);
                my_topics.remove(topic);
                Some(format!("OK UNSUBSCRIBE {topic}\n"))
            }
            Ok(Command::Publish { topic, message }) => {
                broker.publish(topic, message);
                None // PUBLISH nema potvrdu
            }
            Err(err) => Some(format!("ERROR {}\n", err.reason())),
        };

        if let Some(reply) = reply {
            // Potvrde se ne odbacuju: `send().await` čeka mesto u redu.
            // Klijent je do ovog trenutka već u brokeru: kada primi OK, pretplata je aktivna,
            // ali MESSAGE objavljen baš u istom trenutku može stići i neposredno pre OK.
            if tx.send(Bytes::from(reply)).await.is_err() {
                break; // writer je završio (greška pri pisanju), nema svrhe nastaviti
            }
        }
    }

    // Čišćenje: broker briše svoje klonove `tx`, a `drop(tx)` uklanja i poslednji. Writer tada
    // pošalje preostale poruke iz reda, zatim iz `rx.recv()` dobije `None` i završava.
    broker.remove_client(id, &my_topics);
    drop(tx);
    let _ = writer.await;
}

/// Jedini task koji piše u soket klijenta.
///
/// Grupisanje (batching): posle prve poruke pokupimo sve koje već čekaju u redu
/// (`try_recv`) i tek onda radimo `flush`. Pod opterećenjem to znači manje
/// sistemskih poziva (`write`) za isti broj poruka.
async fn writer_task(write_half: OwnedWriteHalf, mut rx: mpsc::Receiver<Bytes>) {
    // Podrazumevani bafer od 8 KB; okviri od 8 KB i veći idu direktno u soket, bez kopiranja.
    // Kotlin server ovde koristi ktor-ov izlazni kanal, koji prima znatno više (vidi rad, 6.1).
    let mut writer = BufWriter::new(write_half);
    while let Some(frame) = rx.recv().await {
        if writer.write_all(&frame).await.is_err() {
            return;
        }
        while let Ok(frame) = rx.try_recv() {
            if writer.write_all(&frame).await.is_err() {
                return;
            }
        }
        if writer.flush().await.is_err() {
            return;
        }
    }
    let _ = writer.shutdown().await;
}

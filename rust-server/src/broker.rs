//! Broker: deljeno stanje servera, odnosno koji klijent je pretplaćen na koju temu.
//!
//! Svi taskovi (po jedan po konekciji) dele JEDAN broker preko `Arc<Broker>`.
//! `Arc` (Atomic Reference Counted) omogućava deljeno vlasništvo između niti,
//! a `RwLock` omogućava bezbednu izmenu mape iz više niti:
//!   - PUBLISH samo čita mapu, pa više objava može ići istovremeno (read lock);
//!   - SUBSCRIBE/UNSUBSCRIBE menjaju mapu (write lock, ekskluzivno).
//!
//! Zašto `std::sync::RwLock`, a ne `tokio::sync::RwLock`?
//! Zaključavanje se nikad ne drži preko `.await`: unutar kritične sekcije radimo samo
//! brze operacije nad mapom i `try_send` (koji ne čeka). Std brava je tada brža.
//! Tokio brava je potrebna samo kada se tokom držanja brave mora čekati
//! (npr. mrežni I/O), jer bi std brava tada blokirala celu nit izvršioca.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use bytes::Bytes;
use tokio::sync::mpsc::{self, error::TrySendError};

use crate::protocol::format_message;

/// Jedinstveni identifikator konekcije.
pub type ClientId = u64;

/// Kraj kanala kroz koji broker šalje poruke writer tasku jednog klijenta.
/// `Bytes` je bafer sa brojanjem referenci: `clone()` ne kopira podatke.
pub type ClientSender = mpsc::Sender<Bytes>;

/// Tema → (klijent → kanal ka tom klijentu).
type TopicMap = HashMap<String, HashMap<ClientId, ClientSender>>;

#[derive(Default)]
pub struct Broker {
    topics: RwLock<TopicMap>,
    /// Broj poruka odbačenih jer je red nekog klijenta bio pun (spori potrošač).
    dropped: AtomicU64,
    /// Broj uspešno prosleđenih poruka (jedna objava × broj pretplatnika).
    delivered: AtomicU64,
}

impl Broker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Dodaje klijenta na temu. Ponovljena pretplata samo zameni isti unos.
    pub fn subscribe(&self, topic: &str, client: ClientId, sender: ClientSender) {
        // `unwrap()` na brave: greška znači da je neka nit pukla (panic) držeći bravu
        // ("poisoning"); tada je stanje možda nekonzistentno i ne vredi nastavljati.
        let mut topics = self.topics.write().unwrap();
        topics
            .entry(topic.to_string())
            .or_default()
            .insert(client, sender);
    }

    /// Uklanja klijenta sa teme. Tema bez pretplatnika se briše iz mape,
    /// da memorija ne bi rasla sa brojem ikad korišćenih tema.
    pub fn unsubscribe(&self, topic: &str, client: ClientId) {
        let mut topics = self.topics.write().unwrap();
        if let Some(subscribers) = topics.get_mut(topic) {
            subscribers.remove(&client);
            if subscribers.is_empty() {
                topics.remove(topic);
            }
        }
    }

    /// Šalje poruku svim pretplatnicima teme i vraća broj klijenata kojima je predata.
    ///
    /// Poruka se formatira JEDNOM; svaki pretplatnik dobija `Bytes::clone()`, što je
    /// samo uvećanje brojača referenci (bez kopiranja sadržaja).
    pub fn publish(&self, topic: &str, message: &str) -> usize {
        let frame = Bytes::from(format_message(topic, message));
        let topics = self.topics.read().unwrap();
        let Some(subscribers) = topics.get(topic) else {
            return 0; // niko nije pretplaćen
        };

        let mut delivered = 0;
        let mut dropped = 0;
        for sender in subscribers.values() {
            // `try_send` NIKAD ne čeka: ako je red klijenta pun, poruka se odbacuje
            // samo za tog klijenta (vidi "Spori potrošači" u PROTOCOL.md).
            match sender.try_send(frame.clone()) {
                Ok(()) => delivered += 1,
                Err(TrySendError::Full(_)) => dropped += 1,
                // Klijent se upravo diskonektuje; njegov task će ga ukloniti iz mape.
                Err(TrySendError::Closed(_)) => {}
            }
        }
        // Atomski brojači: `Relaxed` je dovoljan jer služe samo za statistiku.
        self.delivered.fetch_add(delivered as u64, Ordering::Relaxed);
        self.dropped.fetch_add(dropped, Ordering::Relaxed);
        delivered
    }

    /// Uklanja klijenta sa svih tema na koje je bio pretplaćen (poziva se pri prekidu veze).
    pub fn remove_client(&self, client: ClientId, topics_of_client: &HashSet<String>) {
        if topics_of_client.is_empty() {
            return;
        }
        let mut topics = self.topics.write().unwrap();
        for topic in topics_of_client {
            if let Some(subscribers) = topics.get_mut(topic) {
                subscribers.remove(&client);
                if subscribers.is_empty() {
                    topics.remove(topic);
                }
            }
        }
    }

    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::Relaxed)
    }

    #[cfg(test)] // koristi se samo u testovima
    pub fn topic_count(&self) -> usize {
        self.topics.read().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_reaches_only_subscribers() {
        let broker = Broker::new();
        let (tx1, mut rx1) = mpsc::channel(4);
        let (tx2, mut rx2) = mpsc::channel(4);
        broker.subscribe("a", 1, tx1);
        broker.subscribe("b", 2, tx2);

        assert_eq!(broker.publish("a", "zdravo"), 1);
        assert_eq!(rx1.try_recv().unwrap(), Bytes::from("MESSAGE a zdravo\n"));
        assert!(rx2.try_recv().is_err());
    }

    #[test]
    fn full_queue_drops_message() {
        let broker = Broker::new();
        let (tx, _rx) = mpsc::channel(1);
        broker.subscribe("a", 1, tx);
        assert_eq!(broker.publish("a", "1"), 1);
        assert_eq!(broker.publish("a", "2"), 0); // red kapaciteta 1 je pun
        assert_eq!(broker.dropped(), 1);
    }

    #[test]
    fn empty_topics_are_removed() {
        let broker = Broker::new();
        let (tx, _rx) = mpsc::channel(1);
        broker.subscribe("a", 1, tx.clone());
        broker.subscribe("b", 1, tx);
        broker.unsubscribe("a", 1);
        assert_eq!(broker.topic_count(), 1);
        broker.remove_client(1, &HashSet::from(["b".to_string()]));
        assert_eq!(broker.topic_count(), 0);
    }
}

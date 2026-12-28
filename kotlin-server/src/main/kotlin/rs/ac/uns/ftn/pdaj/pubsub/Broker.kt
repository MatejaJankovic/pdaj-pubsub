package rs.ac.uns.ftn.pdaj.pubsub

import kotlinx.coroutines.channels.SendChannel
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/** Jedinstveni identifikator konekcije. */
typealias ClientId = Long

/**
 * Broker: deljeno stanje servera, odnosno koji klijent je pretplaćen na koju temu.
 * Ogledalo `rust-server/src/broker.rs`.
 *
 * Razlika u odnosu na Rust:
 *  - Rust: `Arc<Broker>` + `RwLock<HashMap<...>>`. Kompajler NE DOZVOLJAVA izmenu mape iz više
 *    niti bez brave: `insert` traži `&mut`, a `Arc` daje samo `&`, pa je brava obavezna.
 *  - Kotlin/JVM: `ConcurrentHashMap` iz standardne biblioteke dozvoljava istovremeno čitanje
 *    bez zaključavanja i fino zaključavanje pri upisu (po "korpi", ne cele mape). Ali ništa
 *    nas ne bi sprečilo da greškom koristimo običan `HashMap` iz više niti; to bi bila greška
 *    koja se vidi tek u radu (data race), a ne pri kompajliranju.
 *
 * Deljenje između korutina ne traži ništa posebno (nema `Arc`): JVM objekti žive na heap-u
 * dok god na njih postoji referenca, a oslobađa ih garbage collector.
 */
class Broker {
    /** Tema → (klijent → kanal ka writer korutini tog klijenta). */
    private val topics = ConcurrentHashMap<String, ConcurrentHashMap<ClientId, SendChannel<ByteArray>>>()

    /** Broj poruka odbačenih jer je red nekog klijenta bio pun (spori potrošač). */
    private val droppedCounter = AtomicLong()

    /** Broj uspešno prosleđenih poruka (jedna objava × broj pretplatnika). */
    private val deliveredCounter = AtomicLong()

    val dropped: Long get() = droppedCounter.get()
    val delivered: Long get() = deliveredCounter.get()
    val topicCount: Int get() = topics.size

    /** Dodaje klijenta na temu. Ponovljena pretplata samo zameni isti unos. */
    fun subscribe(topic: String, client: ClientId, sender: SendChannel<ByteArray>) {
        // `compute` je atomičan za jedan ključ: ne može se preplesti sa `unsubscribe`
        // koji bi istovremeno brisao praznu temu (inače bi pretplata mogla da se izgubi).
        topics.compute(topic) { _, subscribers ->
            (subscribers ?: ConcurrentHashMap()).also { it[client] = sender }
        }
    }

    /** Uklanja klijenta sa teme. Tema bez pretplatnika se briše iz mape. */
    fun unsubscribe(topic: String, client: ClientId) {
        topics.computeIfPresent(topic) { _, subscribers ->
            subscribers.remove(client)
            if (subscribers.isEmpty()) null else subscribers // null = ukloni temu
        }
    }

    /**
     * Šalje poruku svim pretplatnicima teme i vraća broj klijenata kojima je predata.
     *
     * Poruka se formatira JEDNOM i svi pretplatnici dobijaju referencu na ISTI `ByteArray`.
     * U Rustu to garantuje tip `Bytes` (nepromenljiv bafer sa brojanjem referenci); ovde je
     * to samo dogovor: `ByteArray` je promenljiv i niko ga ne sme menjati posle slanja.
     */
    fun publish(topic: String, message: String): Int {
        val subscribers = topics[topic] ?: return 0 // niko nije pretplaćen
        val frame = formatMessage(topic, message)

        var delivered = 0
        var dropped = 0L
        for (sender in subscribers.values) {
            // `trySend` NIKAD ne suspenduje: ako je red klijenta pun, poruka se odbacuje
            // samo za tog klijenta (vidi "Spori potrošači" u PROTOCOL.md).
            val result = sender.trySend(frame)
            when {
                result.isSuccess -> delivered++
                result.isClosed -> {} // klijent se diskonektuje; njegova korutina ga uklanja
                else -> dropped++ // red je pun
            }
        }
        deliveredCounter.addAndGet(delivered.toLong())
        droppedCounter.addAndGet(dropped)
        return delivered
    }

    /** Uklanja klijenta sa svih tema na koje je bio pretplaćen (poziva se pri prekidu veze). */
    fun removeClient(client: ClientId, topicsOfClient: Set<String>) {
        for (topic in topicsOfClient) {
            unsubscribe(topic, client)
        }
    }
}

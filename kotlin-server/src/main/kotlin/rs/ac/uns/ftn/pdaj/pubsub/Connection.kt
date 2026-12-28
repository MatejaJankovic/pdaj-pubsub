package rs.ac.uns.ftn.pdaj.pubsub

import io.ktor.network.sockets.Socket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import java.nio.charset.CharacterCodingException

/** Kapacitet izlaznog reda jednog klijenta (vidi PROTOCOL.md, "Spori potrošači"). */
const val CLIENT_QUEUE_CAPACITY = 1024

private val ERROR_LINE_TOO_LONG = "ERROR line too long\n".encodeToByteArray()
private val ERROR_INVALID_UTF8 = "ERROR invalid utf-8\n".encodeToByteArray()

/**
 * Obrada jedne klijentske konekcije. Ogledalo `rust-server/src/connection.rs`.
 *
 * Svaka konekcija ima DVE naše korutine (ktor za svaki soket pokreće još dve, na `Dispatchers.IO`):
 *   1. reader (ova funkcija): čita linije, parsira komande i poziva broker;
 *   2. writer (`writerLoop`): jedina piše u soket; čita poruke iz `Channel`-a klijenta.
 *
 * `suspend fun` se prevodi u mašinu stanja (CPS transformacija): na svakoj tački
 * suspenzije (`readLine`, `send`...) korutina pamti dokle je stigla u objektu
 * `Continuation` i oslobađa nit. Isto radi Rust `async fn`, samo što Rust pravi
 * mašinu stanja kao vrednost (Future) bez alokacije na heap-u, a Kotlin kao objekat na heap-u.
 *
 * `coroutineScope` uvodi "structured concurrency": funkcija se ne vraća dok se ne završe
 * sve korutine pokrenute u njoj (ovde writer). U Rustu to ručno radimo sa `writer.await`.
 */
suspend fun handleConnection(socket: Socket, id: ClientId, broker: Broker) {
    try {
        coroutineScope {
            val input = socket.openReadChannel()
            val output = socket.openWriteChannel(autoFlush = false)

            val queue = Channel<ByteArray>(CLIENT_QUEUE_CAPACITY)
            launch { writerLoop(output, queue) }

            val reader = LineReader(input)
            // Teme na koje je ovaj klijent pretplaćen, da bismo ga pri prekidu uklonili iz brokera.
            val myTopics = HashSet<String>()

            try {
                while (true) {
                    val line = try {
                        reader.readLine() ?: break // klijent je zatvorio vezu
                    } catch (e: LineTooLongException) {
                        queue.send(ERROR_LINE_TOO_LONG)
                        break
                    } catch (e: CharacterCodingException) {
                        queue.send(ERROR_INVALID_UTF8)
                        break
                    }

                    val reply: String? = when (val parsed = parseLine(line)) {
                        is ParseResult.Ok -> when (val command = parsed.command) {
                            is Command.Subscribe -> {
                                broker.subscribe(command.topic, id, queue)
                                myTopics.add(command.topic)
                                "OK SUBSCRIBE ${command.topic}\n"
                            }
                            is Command.Unsubscribe -> {
                                broker.unsubscribe(command.topic, id)
                                myTopics.remove(command.topic)
                                "OK UNSUBSCRIBE ${command.topic}\n"
                            }
                            is Command.Publish -> {
                                broker.publish(command.topic, command.message)
                                null // PUBLISH nema potvrdu
                            }
                        }
                        is ParseResult.Err -> "ERROR ${parsed.error.reason}\n"
                    }

                    if (reply != null) {
                        // Potvrde se ne odbacuju: `send` suspenduje dok ne bude mesta u redu.
                        // Klijent je do ovog trenutka već u brokeru: kada primi OK, pretplata je
                        // aktivna, ali MESSAGE objavljen u istom trenutku može stići i pre OK.
                        queue.send(reply.encodeToByteArray())
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // Greška pri čitanju (npr. "connection reset") ili zatvoren red: kraj veze.
            } finally {
                // Čišćenje. Za razliku od Rusta, kanal se ne zatvara sam kada nestanu svi
                // pošiljaoci: zatvaramo ga eksplicitno. Writer isprazni red i završava.
                broker.removeClient(id, myTopics)
                queue.close()
            }
        }
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        // Greška u writer-u se ovde samo beleži prekidom veze.
    } finally {
        socket.close()
    }
}

/**
 * Jedina korutina koja piše u soket klijenta.
 *
 * Grupisanje (batching): posle prve poruke pokupimo sve koje već čekaju u redu
 * (`tryReceive`) i tek onda radimo `flush`, isto kao u Rust serveru.
 */
private suspend fun writerLoop(output: ByteWriteChannel, queue: ReceiveChannel<ByteArray>) {
    try {
        for (frame in queue) { // petlja se završava kada se red zatvori i isprazni
            output.writeFully(frame)
            while (true) {
                val next = queue.tryReceive().getOrNull() ?: break
                output.writeFully(next)
            }
            output.flush()
        }
        output.flushAndClose()
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        // Klijent je nestao. `cancel` zatvara red, pa `trySend` u brokeru vraća "closed"
        // umesto da puni red koji niko ne prazni (kao `Closed` greška u Rustu).
        queue.cancel()
    }
}

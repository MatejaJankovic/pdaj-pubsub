package rs.ac.uns.ftn.pdaj.pubsub

import io.ktor.network.selector.SelectorManager
import io.ktor.network.sockets.aSocket
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import kotlin.system.exitProcess

/**
 * Asinhroni pub/sub server u Kotlinu (korutine + ktor-network).
 *
 * Pokretanje:  java -jar target/kotlin-server.jar --port 7000 --workers 4
 */

private data class Config(val host: String, val port: Int, val workers: Int, val dispatcher: String)

private fun parseArgs(args: Array<String>): Config {
    var host = "0.0.0.0"
    var port = 7000
    var workers = Runtime.getRuntime().availableProcessors()
    var dispatcher = "default"
    var i = 0
    while (i < args.size) {
        val value = args.getOrNull(i + 1)
        when (args[i]) {
            "--host" -> host = value ?: usage()
            "--port" -> port = value?.toIntOrNull() ?: usage()
            "--workers" -> workers = value?.toIntOrNull() ?: usage()
            "--dispatcher" -> dispatcher = value ?: usage()
            else -> usage()
        }
        i += 2
    }
    return Config(host, port, workers, dispatcher)
}

private fun usage(): Nothing {
    System.err.println(
        "Upotreba: kotlin-server [--host 0.0.0.0] [--port 7000] [--workers N] [--dispatcher default|fixed]"
    )
    exitProcess(2)
}

fun main(args: Array<String>) {
    val config = parseArgs(args)

    // Dispečer (dispatcher) određuje na kojim nitima se korutine izvršavaju.
    // Najviše `workers` korutina radi istovremeno, kao `worker_threads` u tokio-u, da bi poređenje bilo fer.
    // Ktor čita i piše sokete na `Dispatchers.IO`, pa proces ima i dodatne niti (vidi rad, 7.3).
    val dispatcher: CoroutineDispatcher = when (config.dispatcher) {
        // Idiomatski izbor: `Dispatchers.Default` je planer sa krađom posla (work stealing),
        // napravljen baš za korutine, kao tokio-ov multi-thread runtime.
        "default" -> Dispatchers.Default.limitedParallelism(config.workers)
        // Obični Java bazen niti: zajednički red sa bravom i buđenje niti preko
        // `LockSupport.park/unpark`. Ostavljeno radi poređenja (vidi rad, 8.4 i 9.4).
        "fixed" -> {
            val threadNumber = AtomicInteger()
            Executors.newFixedThreadPool(config.workers) { task ->
                Thread(task, "worker-${threadNumber.incrementAndGet()}").apply { isDaemon = true }
            }.asCoroutineDispatcher()
        }
        else -> usage()
    }

    val broker = Broker()
    Runtime.getRuntime().addShutdownHook(Thread {
        println("shutting down: delivered=${broker.delivered} dropped=${broker.dropped}")
    })

    // `runBlocking` povezuje običan (blokirajući) svet `main` funkcije sa korutinama.
    runBlocking(dispatcher) {
        // SelectorManager je ktor-ova petlja događaja nad Java NIO `Selector`-om: jedna nit
        // čeka (epoll na Linuxu) da neki soket postane spreman i budi odgovarajuću korutinu.
        // Ona blokira u `select()`, pa joj dajemo `Dispatchers.IO`, a ne radne niti.
        // U tokio-u ovu ulogu ima "I/O driver" ugrađen u sam runtime.
        val selector = SelectorManager(Dispatchers.IO)
        val server = aSocket(selector).tcp().bind(config.host, config.port)
        println(
            "kotlin-server listening on ${config.host}:${config.port} " +
                "(workers=${config.workers}, dispatcher=${config.dispatcher})"
        )

        // SupervisorJob: greška u jednoj konekciji ne sme da otkaže ostale (ni server).
        val connections = CoroutineScope(dispatcher + SupervisorJob())
        var nextId: ClientId = 0
        while (true) {
            val socket = server.accept()
            nextId++
            val id = nextId
            // Svaka konekcija dobija svoju korutinu. Korutine su "lake": hiljade njih
            // dele nekoliko niti, kao tokio taskovi.
            connections.launch { handleConnection(socket, id, broker) }
        }
    }
}

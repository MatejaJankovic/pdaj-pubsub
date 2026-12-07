package rs.ac.uns.ftn.pdaj.pubsub

import io.ktor.utils.io.ByteReadChannel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import java.nio.charset.CharacterCodingException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/** Isti slučajevi kao testovi u `rust-server/src/protocol.rs` i `broker.rs`. */
class ProtocolTest {
    private fun ok(command: Command) = ParseResult.Ok(command)
    private fun err(error: ParseError) = ParseResult.Err(error)

    @Test
    fun parsesSubscribeAndUnsubscribe() {
        assertEquals(ok(Command.Subscribe("sport")), parseLine("SUBSCRIBE sport"))
        assertEquals(ok(Command.Unsubscribe("sport")), parseLine("unsubscribe sport"))
        assertEquals(ok(Command.Subscribe("sport")), parseLine("SUBSCRIBE sport\r"))
    }

    @Test
    fun publishMessageKeepsSpaces() {
        assertEquals(
            ok(Command.Publish("sport", "Zvezda je pobedila 3:1")),
            parseLine("PUBLISH sport Zvezda je pobedila 3:1"),
        )
        assertEquals(ok(Command.Publish("sport", "")), parseLine("PUBLISH sport "))
    }

    @Test
    fun reportsErrors() {
        assertEquals(err(ParseError.EMPTY), parseLine(""))
        assertEquals(err(ParseError.UNKNOWN_COMMAND), parseLine("HELLO"))
        assertEquals(err(ParseError.MISSING_TOPIC), parseLine("SUBSCRIBE"))
        assertEquals(err(ParseError.INVALID_TOPIC), parseLine("SUBSCRIBE a b"))
        assertEquals(err(ParseError.MISSING_TOPIC), parseLine("PUBLISH"))
        assertEquals(err(ParseError.MISSING_TOPIC), parseLine("PUBLISH  poruka"))
        assertEquals(err(ParseError.MISSING_MESSAGE), parseLine("PUBLISH sport"))
    }

    @Test
    fun formatsMessage() {
        assertEquals("MESSAGE sport a b\n", formatMessage("sport", "a b").decodeToString())
    }

    @Test
    fun lineReaderHandlesLimitsAndUtf8(): Unit = runBlocking {
        // JUnit pokreće samo metode koje vraćaju Unit (void), zato je tip naveden eksplicitno.
        val reader = LineReader(ByteReadChannel("jedan\ndva\r\ntri".encodeToByteArray()))
        assertEquals("jedan", reader.readLine())
        assertEquals("dva\r", reader.readLine()) // `\r` uklanja parser, ne čitač
        assertEquals("tri", reader.readLine())
        assertNull(reader.readLine())

        val tooLong = LineReader(ByteReadChannel("x".repeat(11).encodeToByteArray()), maxLength = 10)
        assertFailsWith<LineTooLongException> { tooLong.readLine() }

        val invalid = LineReader(ByteReadChannel(byteArrayOf(0xC3.toByte(), 0x28, '\n'.code.toByte())))
        assertFailsWith<CharacterCodingException> { invalid.readLine() }
    }

    @Test
    fun publishReachesOnlySubscribers() {
        val broker = Broker()
        val a = Channel<ByteArray>(4)
        val b = Channel<ByteArray>(4)
        broker.subscribe("a", 1, a)
        broker.subscribe("b", 2, b)
        assertEquals(1, broker.publish("a", "zdravo"))
        assertEquals("MESSAGE a zdravo\n", a.tryReceive().getOrThrow().decodeToString())
        assertNull(b.tryReceive().getOrNull())
    }

    @Test
    fun fullQueueDropsMessage() {
        val broker = Broker()
        broker.subscribe("a", 1, Channel(1))
        assertEquals(1, broker.publish("a", "1"))
        assertEquals(0, broker.publish("a", "2")) // red kapaciteta 1 je pun
        assertEquals(1, broker.dropped)
    }

    @Test
    fun emptyTopicsAreRemoved() {
        val broker = Broker()
        val ch = Channel<ByteArray>(1)
        broker.subscribe("a", 1, ch)
        broker.subscribe("b", 1, ch)
        broker.unsubscribe("a", 1)
        assertEquals(1, broker.topicCount)
        broker.removeClient(1, setOf("b"))
        assertEquals(0, broker.topicCount)
    }
}

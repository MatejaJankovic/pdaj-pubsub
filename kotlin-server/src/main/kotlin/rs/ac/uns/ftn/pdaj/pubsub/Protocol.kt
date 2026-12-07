package rs.ac.uns.ftn.pdaj.pubsub

/**
 * Parsiranje komandi protokola (vidi PROTOCOL.md). Ogledalo `rust-server/src/protocol.rs`.
 *
 * Razlika u odnosu na Rust: u Rustu `Command<'a>` sadrži reference (`&str`) na delove
 * ulazne linije, bez kopiranja. U Kotlinu `substring` pravi nove String objekte na heap-u
 * (o čijem oslobađanju brine GC), ali zato nema životnih vekova o kojima treba voditi računa.
 */

/** Maksimalna dužina jedne linije (bez `\n`), 1 MiB. */
const val MAX_LINE_LENGTH = 1024 * 1024

/** Jedna komanda koju klijent šalje serveru (`sealed` = zatvoren skup podtipova, kao Rust enum). */
sealed interface Command {
    data class Subscribe(val topic: String) : Command
    data class Unsubscribe(val topic: String) : Command
    data class Publish(val topic: String, val message: String) : Command
}

/** Greške parsiranja; tekst (`reason`) je deo protokola i isti je kao u Rust serveru. */
enum class ParseError(val reason: String) {
    EMPTY("empty command"),
    UNKNOWN_COMMAND("unknown command"),
    MISSING_TOPIC("missing topic"),
    INVALID_TOPIC("invalid topic"),
    MISSING_MESSAGE("missing message"),
}

/**
 * Rezultat parsiranja: ili komanda ili greška. Odgovara Rust tipu
 * `Result<Command, ParseError>`; `when` nad `sealed` tipom mora pokriti sve slučajeve,
 * kao `match` u Rustu.
 */
sealed interface ParseResult {
    data class Ok(val command: Command) : ParseResult
    data class Err(val error: ParseError) : ParseResult
}

/** Parsira jednu liniju (bez završnog `\n`) u komandu. */
fun parseLine(rawLine: String): ParseResult {
    // `\r` na kraju dolazi od klijenata koji šalju "\r\n".
    val line = rawLine.removeSuffix("\r")
    if (line.isEmpty()) return ParseResult.Err(ParseError.EMPTY)

    // Deli liniju na ključnu reč i ostatak. Ako razmaka nema, ostatak je prazan.
    val space = line.indexOf(' ')
    val keyword = if (space < 0) line else line.substring(0, space)
    val rest = if (space < 0) "" else line.substring(space + 1)

    return when {
        keyword.equals("SUBSCRIBE", ignoreCase = true) ->
            parseTopic(rest)?.let { ParseResult.Err(it) } ?: ParseResult.Ok(Command.Subscribe(rest))

        keyword.equals("UNSUBSCRIBE", ignoreCase = true) ->
            parseTopic(rest)?.let { ParseResult.Err(it) } ?: ParseResult.Ok(Command.Unsubscribe(rest))

        keyword.equals("PUBLISH", ignoreCase = true) -> {
            if (rest.isEmpty()) return ParseResult.Err(ParseError.MISSING_TOPIC)
            // Tema je do prvog razmaka, poruka je sve posle njega (može sadržati razmake).
            val topicEnd = rest.indexOf(' ')
            when {
                topicEnd < 0 -> ParseResult.Err(ParseError.MISSING_MESSAGE)
                topicEnd == 0 -> ParseResult.Err(ParseError.MISSING_TOPIC)
                else -> ParseResult.Ok(
                    Command.Publish(rest.substring(0, topicEnd), rest.substring(topicEnd + 1))
                )
            }
        }

        else -> ParseResult.Err(ParseError.UNKNOWN_COMMAND)
    }
}

/** Vraća grešku ako tema nije ispravna (prazna ili sa razmakom), inače `null`. */
private fun parseTopic(rest: String): ParseError? = when {
    rest.isEmpty() -> ParseError.MISSING_TOPIC
    rest.contains(' ') -> ParseError.INVALID_TOPIC
    else -> null
}

/** Pravi liniju koju server šalje pretplatnicima: `MESSAGE <topic> <message>\n`, kao UTF-8 bajtove. */
fun formatMessage(topic: String, message: String): ByteArray =
    "MESSAGE $topic $message\n".encodeToByteArray()

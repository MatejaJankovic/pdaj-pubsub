package rs.ac.uns.ftn.pdaj.pubsub

import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.readAvailable
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction

/** Linija je duža od dozvoljene. */
class LineTooLongException : IOException("line too long")

/**
 * Čita linije (do `\n`) iz asinhronog kanala bajtova, uz ograničenje dužine i strogu
 * proveru UTF-8. Odgovara `FramedRead` + `LinesCodec::new_with_max_length` u Rust serveru.
 *
 * Zašto ne `readUTF8Line` iz ktor-a? Neispravan UTF-8 bi tiho zamenio znakom `�`, a
 * protokol traži da se takva linija prijavi greškom, isto kao u Rustu.
 *
 * `suspend fun readLine()` se "parkira" na `readAvailable` dok ne stignu podaci; tada
 * nit nije blokirana, već izvršava druge korutine.
 */
class LineReader(private val input: ByteReadChannel, private val maxLength: Int = MAX_LINE_LENGTH) {
    // 8 KB, kao podrazumevani bafer tokio-a. JVM nove nizove popunjava nulama, pa bi veći
    // bafer odmah zauzeo memoriju za svaku konekciju, čak i neaktivnu.
    private val buffer = ByteArray(8 * 1024) // primljeni, još neobrađeni bajtovi
    private var start = 0
    private var end = 0

    // Linija koja se proteže preko više čitanja iz mreže skuplja se ovde.
    private var pending = ByteArray(1024)
    private var pendingLength = 0

    private val decoder = Charsets.UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)

    /**
     * Vraća sledeću liniju bez `\n`, ili `null` kada klijent zatvori vezu.
     * @throws LineTooLongException ako je linija duža od `maxLength`
     * @throws java.nio.charset.CharacterCodingException ako linija nije ispravan UTF-8
     */
    suspend fun readLine(): String? {
        while (true) {
            // Tražimo kraj linije u već primljenim bajtovima.
            for (i in start until end) {
                if (buffer[i] == '\n'.code.toByte()) {
                    val line = if (pendingLength == 0) {
                        // Brz put: cela linija je u baferu, dekodujemo bez kopiranja.
                        checkLength(i - start)
                        decode(buffer, start, i - start)
                    } else {
                        append(start, i)
                        decode(pending, 0, pendingLength).also { pendingLength = 0 }
                    }
                    start = i + 1
                    return line
                }
            }
            // Nema `\n`: čuvamo početak linije i čitamo još podataka iz mreže.
            append(start, end)
            start = 0
            end = 0
            val read = input.readAvailable(buffer, 0, buffer.size)
            if (read == -1) {
                // Kraj toka; poslednja linija bez `\n` se ipak vraća (kao LinesCodec).
                if (pendingLength == 0) return null
                return decode(pending, 0, pendingLength).also { pendingLength = 0 }
            }
            end = read
        }
    }

    private fun append(from: Int, to: Int) {
        val count = to - from
        if (count == 0) return
        checkLength(pendingLength + count)
        if (pendingLength + count > pending.size) {
            pending = pending.copyOf(maxOf(pending.size * 2, pendingLength + count))
        }
        System.arraycopy(buffer, from, pending, pendingLength, count)
        pendingLength += count
    }

    private fun checkLength(length: Int) {
        if (length > maxLength) throw LineTooLongException()
    }

    private fun decode(bytes: ByteArray, offset: Int, length: Int): String =
        decoder.decode(ByteBuffer.wrap(bytes, offset, length)).toString()
}

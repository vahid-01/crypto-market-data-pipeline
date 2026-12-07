package io.github.vahid01.mdp.replay

import io.github.vahid01.mdp.WallClock
import io.github.vahid01.mdp.bus.EventSink
import io.github.vahid01.mdp.feed.BinanceSession
import io.github.vahid01.mdp.feed.RawTap
import java.io.BufferedWriter
import java.io.InputStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream

/**
 * A recording is the exact sequence of raw inputs a feed saw, in arrival
 * order, one per line:
 *
 *     F<TAB><TAB><websocket frame>
 *     S<TAB>BTCUSDT<TAB><rest snapshot body>
 *
 * Because the snapshot sits where it actually arrived relative to the frames,
 * replaying a recording reproduces the synchronisation exactly, including any
 * stale-snapshot retries. That is what makes the tests and the benchmark
 * deterministic and network-free.
 */
class Recorder(path: Path) : RawTap, AutoCloseable {
    private val writer: BufferedWriter =
        GZIPOutputStream(Files.newOutputStream(path)).bufferedWriter(Charsets.UTF_8)

    var lines: Long = 0
        private set

    @Synchronized
    override fun record(kind: Char, symbol: String, payload: String) {
        writer.append(kind).append('\t').append(symbol).append('\t').append(payload).append('\n')
        lines++
    }

    @Synchronized
    override fun close() {
        writer.close()
    }
}

class RecordedInput(val kind: Char, val symbol: String, val payload: String)

object Recording {
    fun load(path: Path): List<RecordedInput> = Files.newInputStream(path).use { load(it) }

    fun load(gzipped: InputStream): List<RecordedInput> =
        GZIPInputStream(gzipped).bufferedReader(Charsets.UTF_8).useLines { lines ->
            lines.filter { it.isNotEmpty() }.map { line ->
                val first = line.indexOf('\t')
                val second = line.indexOf('\t', first + 1)
                RecordedInput(line[0], line.substring(first + 1, second), line.substring(second + 1))
            }.toList()
        }

    /** Symbols that have a snapshot in the recording. */
    fun symbols(inputs: List<RecordedInput>): List<String> =
        inputs.filter { it.kind == 'S' }.map { it.symbol }.distinct()

    /** Feed a Binance recording through a fresh session. */
    fun replayBinance(inputs: List<RecordedInput>, sink: EventSink): BinanceSession {
        val session = BinanceSession(symbols(inputs), sink) { /* the snapshot is already in the recording */ }
        for (input in inputs) {
            when (input.kind) {
                'F' -> session.onFrame(input.payload, WallClock.micros())
                'S' -> session.onSnapshotJson(input.symbol, input.payload, WallClock.micros())
            }
        }
        return session
    }
}

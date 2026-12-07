package io.github.vahid01.mdp.service

import io.github.vahid01.mdp.WallClock
import io.github.vahid01.mdp.book.OrderBook
import io.github.vahid01.mdp.bus.key
import io.github.vahid01.mdp.proto.BookSnapshot
import io.github.vahid01.mdp.proto.DepthUpdate
import io.github.vahid01.mdp.proto.Instrument
import io.github.vahid01.mdp.proto.MarketEvent
import io.github.vahid01.mdp.proto.TopOfBook
import io.github.vahid01.mdp.proto.Trade
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import org.HdrHistogram.Histogram
import java.util.concurrent.ConcurrentHashMap

/**
 * Rebuilds order books from the normalised event stream and exposes them to
 * readers. This is the consumer side of the pipeline: it never talks to an
 * exchange.
 *
 * Events are applied by a single writer ([onEvent]). Readers on other threads
 * take a consistent copy under the per-book lock, or subscribe to the
 * top-of-book [StateFlow], which conflates: a slow subscriber sees the latest
 * quote, not a growing backlog.
 */
class BookBuilder {
    private class Entry(instrument: Instrument) {
        val book = OrderBook(instrument)
        val top = MutableStateFlow<TopOfBook?>(null)
        var synced = false
    }

    private val entries = ConcurrentHashMap<String, Entry>()
    private val tradeFlow = MutableSharedFlow<Trade>(
        extraBufferCapacity = 8192, onBufferOverflow = BufferOverflow.DROP_OLDEST,
    )

    val trades: SharedFlow<Trade> get() = tradeFlow

    /** Depth updates dropped because they did not follow the previous one. */
    @Volatile var gaps: Long = 0
        private set

    @Volatile var eventsApplied: Long = 0
        private set

    /** Microseconds from the ingestor receiving an update to it being applied here. */
    val pipelineLatencyUs = Histogram(60_000_000L, 3)

    fun onEvent(event: MarketEvent) {
        when (event.bodyCase) {
            MarketEvent.BodyCase.SNAPSHOT -> onSnapshot(event.snapshot)
            MarketEvent.BodyCase.DEPTH -> onDepth(event.depth)
            MarketEvent.BodyCase.TRADE -> tradeFlow.tryEmit(event.trade)
            else -> {}
        }
    }

    private fun entry(instrument: Instrument): Entry =
        entries.computeIfAbsent(instrument.key()) { Entry(instrument) }

    private fun onSnapshot(snapshot: BookSnapshot) {
        val entry = entry(snapshot.instrument)
        synchronized(entry) {
            // A periodic snapshot of a book we already track at a newer id is just a
            // truncated copy of what we have; applying it would discard deeper levels.
            if (entry.synced && snapshot.lastId <= entry.book.lastUpdateId) return
            entry.book.applySnapshot(snapshot)
            entry.synced = true
            publishTop(entry)
        }
        eventsApplied++
    }

    private fun onDepth(update: DepthUpdate) {
        val entry = entry(update.instrument)
        synchronized(entry) {
            if (!entry.synced) return
            val last = entry.book.lastUpdateId
            if (update.lastId <= last) return
            if (update.firstId > last + 1) {
                gaps++
                entry.synced = false // wait for the next snapshot
                return
            }
            entry.book.apply(update)
            publishTop(entry)
        }
        eventsApplied++
        if (update.recvTsUs > 0) {
            pipelineLatencyUs.recordValue((WallClock.micros() - update.recvTsUs).coerceIn(0, 60_000_000L))
        }
    }

    private fun publishTop(entry: Entry) {
        val book = entry.book
        if (!book.hasBothSides()) return
        val previous = entry.top.value
        if (previous != null &&
            previous.bidPrice == book.bids.bestPrice() && previous.bidSize == book.bids.bestSize() &&
            previous.askPrice == book.asks.bestPrice() && previous.askSize == book.asks.bestSize()
        ) return
        entry.top.value = book.topOfBook()
    }

    /** A copy of the best `depth` levels, or null if the book is not synchronised yet. */
    fun snapshot(instrument: Instrument, depth: Int): BookSnapshot? {
        val entry = entries[instrument.key()] ?: return null
        synchronized(entry) {
            if (!entry.synced) return null
            return entry.book.toSnapshot(depth)
        }
    }

    /** Latest best bid and ask. Emits null until the book is first synchronised. */
    fun topOfBook(instrument: Instrument): StateFlow<TopOfBook?> = entry(instrument).top

    fun instruments(): List<String> = entries.keys.sorted()
}

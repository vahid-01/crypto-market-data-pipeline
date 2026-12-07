package io.github.vahid01.mdp.sync

import io.github.vahid01.mdp.book.OrderBook
import io.github.vahid01.mdp.proto.BookSnapshot
import io.github.vahid01.mdp.proto.DepthUpdate
import io.github.vahid01.mdp.proto.Instrument
import io.github.vahid01.mdp.proto.MarketEvent

/**
 * Turns an exchange's raw depth stream into a gap-free one.
 *
 * Exchanges publish incremental depth updates on a WebSocket and the full
 * book separately (a REST call on Binance, an in-stream message on Bybit).
 * The two have to be stitched together by sequence id, and stitched again
 * every time an update goes missing. The rules, which are the same on both:
 *
 * 1. Buffer updates until a snapshot with id `S` is available.
 * 2. Discard buffered updates with `last_id <= S`.
 * 3. The first update applied must straddle the snapshot:
 *    `first_id <= S + 1 <= last_id`. If the oldest buffered update is already
 *    past `S + 1`, the snapshot is too old, so ask for another.
 * 4. After that every update must start at `previous last_id + 1`. Anything
 *    else is a gap: throw the book away and go back to step 1.
 *
 * What comes out through [emit] is a [BookSnapshot] on every (re)sync followed
 * by contiguous [DepthUpdate]s, so downstream consumers never need to talk to
 * the exchange to rebuild a correct book.
 *
 * The class does no I/O and owns no threads: the caller feeds it events and it
 * calls back. That makes the whole protocol testable without a network.
 *
 * Not thread-safe; drive it from one thread.
 */
class BookSynchronizer(
    instrument: Instrument,
    private val emit: (MarketEvent) -> Unit,
    private val requestSnapshot: () -> Unit,
    private val maxBuffered: Int = 20_000,
) {
    enum class State { AWAITING_SNAPSHOT, SYNCED }

    val book = OrderBook(instrument)

    var state: State = State.AWAITING_SNAPSHOT
        private set

    /** Number of sequence gaps seen while synced. */
    var gaps: Long = 0
        private set

    /** Number of snapshots applied, including the first. */
    var snapshotsApplied: Long = 0
        private set

    /** Number of snapshots rejected because they were older than the buffered stream. */
    var staleSnapshots: Long = 0
        private set

    private val buffer = ArrayDeque<DepthUpdate>()
    private var snapshotPending = false

    /** Forget everything, e.g. after the connection dropped. */
    fun reset() {
        state = State.AWAITING_SNAPSHOT
        buffer.clear()
        snapshotPending = false
    }

    fun onDepth(update: DepthUpdate) {
        when (state) {
            State.AWAITING_SNAPSHOT -> {
                if (buffer.size >= maxBuffered) buffer.removeFirst()
                buffer.addLast(update)
                if (!snapshotPending) {
                    snapshotPending = true
                    requestSnapshot()
                }
            }
            State.SYNCED -> applyLive(update)
        }
    }

    fun onSnapshot(snapshot: BookSnapshot) {
        snapshotPending = false
        while (buffer.isNotEmpty() && buffer.first().lastId <= snapshot.lastId) {
            buffer.removeFirst()
        }
        val oldest = buffer.firstOrNull()
        if (oldest != null && oldest.firstId > snapshot.lastId + 1) {
            // The snapshot predates everything we have buffered; it cannot be joined.
            staleSnapshots++
            snapshotPending = true
            requestSnapshot()
            return
        }

        book.applySnapshot(snapshot)
        snapshotsApplied++
        state = State.SYNCED
        emit(MarketEvent.newBuilder().setSnapshot(snapshot).build())

        val pending = buffer.toList()
        buffer.clear()
        for (update in pending) {
            // applyLive may hit a gap and drop back to AWAITING_SNAPSHOT part-way through
            if (state == State.SYNCED) applyLive(update) else buffer.addLast(update)
        }
    }

    private fun applyLive(update: DepthUpdate) {
        val last = book.lastUpdateId
        if (update.lastId <= last) return // already covered by the snapshot or a duplicate
        if (update.firstId > last + 1) {
            gaps++
            state = State.AWAITING_SNAPSHOT
            buffer.clear()
            buffer.addLast(update)
            snapshotPending = true
            requestSnapshot()
            return
        }
        book.apply(update)
        emit(MarketEvent.newBuilder().setDepth(update).build())
    }
}

package io.github.vahid01.mdp

import io.github.vahid01.mdp.bus.instrumentOf
import io.github.vahid01.mdp.proto.BookSnapshot
import io.github.vahid01.mdp.proto.DepthUpdate
import io.github.vahid01.mdp.proto.Level
import io.github.vahid01.mdp.proto.MarketEvent
import io.github.vahid01.mdp.sync.BookSynchronizer
import io.github.vahid01.mdp.sync.BookSynchronizer.State
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class BookSynchronizerTest {
    private val instrument = instrumentOf("test", "BTCUSDT")
    private val emitted = ArrayList<MarketEvent>()
    private var snapshotRequests = 0
    private val sync = BookSynchronizer(instrument, emitted::add, { snapshotRequests++ })

    private fun level(price: Long, size: Long) = Level.newBuilder().setPrice(price).setSize(size).build()

    private fun depth(first: Long, last: Long, bid: Pair<Long, Long>? = null, ask: Pair<Long, Long>? = null) =
        DepthUpdate.newBuilder().setInstrument(instrument).setFirstId(first).setLastId(last).apply {
            bid?.let { addBids(level(it.first, it.second)) }
            ask?.let { addAsks(level(it.first, it.second)) }
        }.build()

    private fun snapshot(id: Long, bid: Long = 100, ask: Long = 101) =
        BookSnapshot.newBuilder().setInstrument(instrument).setLastId(id)
            .addBids(level(bid, 10)).addAsks(level(ask, 10)).build()

    private fun emittedIds() = emitted.map {
        when (it.bodyCase) {
            MarketEvent.BodyCase.SNAPSHOT -> "S${it.snapshot.lastId}"
            else -> "D${it.depth.firstId}-${it.depth.lastId}"
        }
    }

    @Test
    fun `buffers until the snapshot arrives and asks for it once`() {
        sync.onDepth(depth(10, 12))
        sync.onDepth(depth(13, 15))
        assertEquals(State.AWAITING_SNAPSHOT, sync.state)
        assertEquals(1, snapshotRequests)
        assertTrue(emitted.isEmpty())
    }

    @Test
    fun `joins the stream at the update that straddles the snapshot`() {
        sync.onDepth(depth(10, 12, bid = 99L to 1L))   // entirely before the snapshot: dropped
        sync.onDepth(depth(13, 16, bid = 100L to 5L))  // straddles id 15: applied
        sync.onDepth(depth(17, 18, ask = 101L to 0L))
        sync.onSnapshot(snapshot(15))

        assertEquals(State.SYNCED, sync.state)
        assertEquals(listOf("S15", "D13-16", "D17-18"), emittedIds())
        assertEquals(5L, sync.book.bids.sizeAtPrice(100))
        assertEquals(0L, sync.book.bids.sizeAtPrice(99)) // the dropped update never touched the book
        assertTrue(sync.book.asks.isEmpty())
        assertEquals(18L, sync.book.lastUpdateId)
    }

    @Test
    fun `a snapshot older than the buffered stream is rejected and requested again`() {
        sync.onDepth(depth(20, 22))
        sync.onSnapshot(snapshot(15)) // update 16..19 was never seen, so this cannot be joined

        assertEquals(State.AWAITING_SNAPSHOT, sync.state)
        assertEquals(2, snapshotRequests)
        assertEquals(1L, sync.staleSnapshots)
        assertTrue(emitted.isEmpty())

        sync.onDepth(depth(23, 25))
        sync.onSnapshot(snapshot(21))
        assertEquals(listOf("S21", "D20-22", "D23-25"), emittedIds())
    }

    @Test
    fun `a gap discards the book and resynchronises from a fresh snapshot`() {
        sync.onDepth(depth(1, 1))
        sync.onSnapshot(snapshot(1))
        sync.onDepth(depth(2, 3))
        emitted.clear()

        sync.onDepth(depth(6, 7, bid = 100L to 77L)) // 4..5 is missing

        assertEquals(State.AWAITING_SNAPSHOT, sync.state)
        assertEquals(1L, sync.gaps)
        assertEquals(2, snapshotRequests)
        assertTrue(emitted.isEmpty(), "nothing past a gap may be emitted")
        assertEquals(10L, sync.book.bids.sizeAtPrice(100), "nothing past a gap may be applied")

        sync.onDepth(depth(8, 9))
        sync.onSnapshot(snapshot(7, bid = 200, ask = 201))
        assertEquals(listOf("S7", "D8-9"), emittedIds())
        assertEquals(200L, sync.book.bids.bestPrice())
    }

    @Test
    fun `duplicates and replays of old updates are ignored`() {
        sync.onDepth(depth(1, 1))
        sync.onSnapshot(snapshot(5))
        sync.onDepth(depth(6, 7))
        sync.onDepth(depth(6, 7))
        sync.onDepth(depth(2, 4))
        assertEquals(listOf("S5", "D6-7"), emittedIds())
        assertEquals(0L, sync.gaps)
    }

    @Test
    fun `an in-stream snapshot with nothing buffered syncs immediately`() {
        // Bybit sends the book first, then deltas numbered one by one
        sync.onSnapshot(snapshot(500))
        sync.onDepth(depth(501, 501))
        sync.onDepth(depth(502, 502))
        assertEquals(listOf("S500", "D501-501", "D502-502"), emittedIds())
        assertEquals(0, snapshotRequests)
    }

    @Test
    fun `what is emitted is always a snapshot followed by contiguous updates`() {
        sync.onDepth(depth(10, 11))
        sync.onSnapshot(snapshot(10))
        sync.onDepth(depth(12, 14))
        sync.onDepth(depth(20, 21))          // gap
        sync.onDepth(depth(22, 23))
        sync.onSnapshot(snapshot(21))
        sync.onDepth(depth(24, 24))

        var last = -1L
        for (event in emitted) {
            when (event.bodyCase) {
                MarketEvent.BodyCase.SNAPSHOT -> last = event.snapshot.lastId
                else -> {
                    assertTrue(event.depth.firstId <= last + 1 && event.depth.lastId > last, "gap before ${event.depth.firstId}")
                    last = event.depth.lastId
                }
            }
        }
        assertEquals(24L, last)
    }

    @Test
    fun `reset forgets buffered updates`() {
        sync.onDepth(depth(1, 2))
        sync.reset()
        sync.onDepth(depth(50, 51))
        sync.onSnapshot(snapshot(49))
        assertEquals(listOf("S49", "D50-51"), emittedIds())
    }
}

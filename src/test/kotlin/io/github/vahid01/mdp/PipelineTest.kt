package io.github.vahid01.mdp

import io.github.vahid01.mdp.bus.EventSink
import io.github.vahid01.mdp.bus.instrumentOf
import io.github.vahid01.mdp.feed.BinanceCodec
import io.github.vahid01.mdp.feed.BybitSession
import io.github.vahid01.mdp.proto.BookRequest
import io.github.vahid01.mdp.proto.DepthUpdate
import io.github.vahid01.mdp.proto.InstrumentRequest
import io.github.vahid01.mdp.proto.MarketDataGrpcKt
import io.github.vahid01.mdp.proto.MarketEvent
import io.github.vahid01.mdp.proto.Trade
import io.github.vahid01.mdp.replay.RecordedInput
import io.github.vahid01.mdp.replay.Recording
import io.github.vahid01.mdp.service.BookBuilder
import io.github.vahid01.mdp.service.MarketDataService
import io.github.vahid01.mdp.sync.BookSynchronizer.State
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

private class Collect : EventSink {
    val events = ArrayList<MarketEvent>()
    override fun publish(event: MarketEvent) {
        events.add(event)
    }
}

/** These run against 60 seconds of real Binance BTCUSDT input recorded with `record`. */
class BinanceReplayTest {
    private val recording: List<RecordedInput> = Recording.load(Path.of("samples/binance-btcusdt.rec.gz"))
    private val btc = instrumentOf("binance", "BTCUSDT")

    @Test
    fun `the recording synchronises with no gaps and leaves a sane book`() {
        val sink = Collect()
        val session = Recording.replayBinance(recording, sink)
        val sync = session.synchronizers.getValue("BTCUSDT")

        assertEquals(State.SYNCED, sync.state)
        assertEquals(0L, sync.gaps)
        assertEquals(1L, sync.snapshotsApplied)
        assertFalse(sync.book.isCrossed())
        assertTrue(sync.book.bids.size > 500 && sync.book.asks.size > 500)
        assertTrue(session.trades > 0)
    }

    @Test
    fun `the published stream is one snapshot then contiguous updates`() {
        val sink = Collect()
        Recording.replayBinance(recording, sink)
        val bookEvents = sink.events.filter { it.bodyCase != MarketEvent.BodyCase.TRADE }

        assertEquals(MarketEvent.BodyCase.SNAPSHOT, bookEvents.first().bodyCase)
        var last = bookEvents.first().snapshot.lastId
        var updates = 0
        for (event in bookEvents.drop(1)) {
            val depth = event.depth
            assertTrue(depth.firstId <= last + 1 && depth.lastId > last, "gap at ${depth.firstId}")
            last = depth.lastId
            updates++
        }
        assertTrue(updates > 100, "expected a few hundred updates, got $updates")
    }

    @Test
    fun `a consumer rebuilding from protobuf bytes ends with the ingestor's exact book`() {
        val sink = Collect()
        val session = Recording.replayBinance(recording, sink)
        val ingestBook = session.synchronizers.getValue("BTCUSDT").book

        val builder = BookBuilder()
        for (event in sink.events) builder.onEvent(MarketEvent.parseFrom(event.toByteArray()))

        val rebuilt = assertNotNull(builder.snapshot(btc, 5000))
        assertEquals(ingestBook.toSnapshot(5000), rebuilt)
        assertEquals(0L, builder.gaps)
        assertEquals(ingestBook.topOfBook(), builder.topOfBook(btc).value)
    }

    @Test
    fun `losing one frame is detected and nothing after it reaches consumers`() {
        val snapshotAt = recording.indexOfFirst { it.kind == 'S' }
        val depthAfter = recording.withIndex()
            .filter { it.index > snapshotAt && "depthUpdate" in it.value.payload }
            .map { it.index }
        val lost = depthAfter[20]
        val damaged = recording.filterIndexed { index, _ -> index != lost }

        val sink = Collect()
        val session = Recording.replayBinance(damaged, sink)
        val sync = session.synchronizers.getValue("BTCUSDT")

        assertEquals(1L, sync.gaps)
        assertEquals(State.AWAITING_SNAPSHOT, sync.state)
        val lostUpdate = BinanceCodec.decodeFrame(recording[lost].payload, 0) as DepthUpdate
        val lastPublished = sink.events.last { it.bodyCase == MarketEvent.BodyCase.DEPTH }.depth
        assertEquals(lostUpdate.firstId - 1, lastPublished.lastId)
    }

    @Test
    fun `a consumer that joins mid-stream waits for a snapshot`() {
        val sink = Collect()
        val session = Recording.replayBinance(recording, sink)
        val late = sink.events.drop(sink.events.size / 2)

        val builder = BookBuilder()
        late.forEach(builder::onEvent)
        assertNull(builder.snapshot(btc, 10), "updates alone must not produce a book")

        // the ingestor's periodic snapshot is what lets it in
        val periodic = Collect()
        BinanceReplayPeriodic.publish(session, periodic)
        periodic.events.forEach(builder::onEvent)
        assertEquals(session.synchronizers.getValue("BTCUSDT").book.topOfBook(), builder.topOfBook(btc).value)
    }
}

private object BinanceReplayPeriodic {
    fun publish(session: io.github.vahid01.mdp.feed.BinanceSession, sink: EventSink) {
        val sync = session.synchronizers.getValue("BTCUSDT")
        sink.publish(MarketEvent.newBuilder().setSnapshot(sync.book.toSnapshot(1000)).build())
    }
}

class BybitCodecTest {
    private val snapshot = """{"topic":"orderbook.50.BTCUSDT","ts":1796682000000,"type":"snapshot",
        "data":{"s":"BTCUSDT","b":[["47682.4","0.874442"],["47681.6","0.000607"]],
        "a":[["47682.5","0.382831"],["47682.7","0.039163"]],"u":100,"seq":1}}"""
    private val delta = """{"topic":"orderbook.50.BTCUSDT","ts":1796682000020,"type":"delta",
        "data":{"s":"BTCUSDT","b":[["47682.4","0"]],"a":[["47682.5","1.5"]],"u":101,"seq":2}}"""
    private val trades = """{"topic":"publicTrade.BTCUSDT","ts":1796682000030,"type":"snapshot",
        "data":[{"T":1796682000029,"s":"BTCUSDT","S":"Buy","v":"0.001","p":"47682.5","i":"2290000000061666327"},
                {"T":1796682000029,"s":"BTCUSDT","S":"Sell","v":"0.25","p":"47681.6","i":"2290000000061666328"}]}"""

    @Test
    fun `snapshot then delta builds the book`() {
        val sink = Collect()
        val session = BybitSession(listOf("BTCUSDT"), sink) { error("no resync expected") }
        session.onFrame(snapshot, 0)
        session.onFrame(delta, 0)

        val book = session.synchronizers.getValue("BTCUSDT").book
        assertEquals(FixedPoint.parse("47681.6"), book.bids.bestPrice())
        assertEquals(FixedPoint.parse("1.5"), book.asks.bestSize())
        assertEquals(101L, book.lastUpdateId)
        assertEquals(2, sink.events.size)
    }

    @Test
    fun `a skipped update id asks for a resubscribe`() {
        var resyncs = 0
        val session = BybitSession(listOf("BTCUSDT"), Collect()) { resyncs++ }
        session.onFrame(snapshot, 0)
        session.onFrame(delta.replace("\"u\":101", "\"u\":103"), 0)
        assertEquals(1, resyncs)
    }

    @Test
    fun `taker side maps to buyer_is_maker`() {
        val sink = Collect()
        BybitSession(listOf("BTCUSDT"), sink) {}.onFrame(trades, 0)
        val decoded: List<Trade> = sink.events.map { it.trade }
        assertEquals(listOf(false, true), decoded.map { it.buyerIsMaker })
        assertEquals("2290000000061666327", decoded[0].tradeId)
        assertEquals(FixedPoint.parse("0.25"), decoded[1].size)
    }

    @Test
    fun `acks and pongs are ignored`() {
        val sink = Collect()
        val session = BybitSession(listOf("BTCUSDT"), sink) {}
        session.onFrame("""{"success":true,"ret_msg":"subscribe","op":"subscribe"}""", 0)
        session.onFrame("""{"success":true,"ret_msg":"pong","op":"ping"}""", 0)
        assertTrue(sink.events.isEmpty())
    }
}

class GrpcServiceTest {
    @Test
    fun `serves the book, streams the top, and reports unknown instruments`() = runBlocking {
        val sink = Collect()
        Recording.replayBinance(Recording.load(Path.of("samples/binance-btcusdt.rec.gz")), sink)
        val builder = BookBuilder()
        sink.events.forEach(builder::onEvent)

        val name = InProcessServerBuilder.generateName()
        val server = InProcessServerBuilder.forName(name).directExecutor()
            .addService(MarketDataService(builder)).build().start()
        val channel = InProcessChannelBuilder.forName(name).directExecutor().build()
        try {
            val stub = MarketDataGrpcKt.MarketDataCoroutineStub(channel)
            val btc = instrumentOf("binance", "BTCUSDT")

            val book = stub.getBook(BookRequest.newBuilder().setInstrument(btc).setDepth(5).build())
            assertEquals(5, book.bidsCount)
            assertEquals(5, book.asksCount)
            assertTrue(book.getBids(0).price > book.getBids(1).price, "bids are best-first")
            assertTrue(book.getAsks(0).price < book.getAsks(1).price, "asks are best-first")
            assertTrue(book.getBids(0).price < book.getAsks(0).price)

            val top = stub.streamTopOfBook(InstrumentRequest.newBuilder().setInstrument(btc).build()).first()
            assertEquals(book.getBids(0).price, top.bidPrice)
            assertEquals(book.getAsks(0).price, top.askPrice)

            val error = assertFailsWith<StatusException> {
                stub.getBook(BookRequest.newBuilder().setInstrument(instrumentOf("binance", "NOPE")).build())
            }
            assertEquals(Status.Code.NOT_FOUND, error.status.code)
        } finally {
            channel.shutdownNow()
            server.shutdownNow()
        }
    }
}

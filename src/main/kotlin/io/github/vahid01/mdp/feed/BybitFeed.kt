package io.github.vahid01.mdp.feed

import com.fasterxml.jackson.databind.ObjectMapper
import io.github.vahid01.mdp.FixedPoint
import io.github.vahid01.mdp.WallClock
import io.github.vahid01.mdp.bus.EventSink
import io.github.vahid01.mdp.bus.instrumentOf
import io.github.vahid01.mdp.proto.BookSnapshot
import io.github.vahid01.mdp.proto.DepthUpdate
import io.github.vahid01.mdp.proto.MarketEvent
import io.github.vahid01.mdp.proto.Trade
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.time.Duration

/**
 * Bybit v5 public spot wire format.
 *
 * Book:   {"topic":"orderbook.50.BTCUSDT","type":"snapshot"|"delta","ts":ms,
 *          "data":{"s":"BTCUSDT","b":[[p,q]],"a":[[p,q]],"u":id,"seq":n}}
 * Trades: {"topic":"publicTrade.BTCUSDT","ts":ms,
 *          "data":[{"T":ms,"s":"BTCUSDT","S":"Buy"|"Sell","v":"size","p":"price","i":"id"}]}
 *
 * Unlike Binance the full book arrives in-stream, as the first message after
 * subscribing and again whenever Bybit restarts the book. Update ids increase
 * by one per message, so a delta maps to first_id == last_id == u.
 */
object BybitCodec {
    const val EXCHANGE = "bybit"
    private val mapper = ObjectMapper()

    /** Returns [BookSnapshot], [DepthUpdate] and [Trade] messages; empty for acks and pongs. */
    fun decodeFrame(text: String, recvUs: Long): List<Any> {
        val root = mapper.readTree(text)
        val topic = root.get("topic")?.asText() ?: return emptyList()
        val data = root.get("data") ?: return emptyList()
        val ts = root.get("ts")?.asLong() ?: 0L

        if (topic.startsWith("orderbook.")) {
            val instrument = instrumentOf(EXCHANGE, data.get("s").asText())
            val id = data.get("u").asLong()
            return if (root.get("type")?.asText() == "snapshot") {
                listOf(
                    BookSnapshot.newBuilder()
                        .setInstrument(instrument)
                        .setLastId(id)
                        .addAllBids(parseLevels(data.get("b")))
                        .addAllAsks(parseLevels(data.get("a")))
                        .setRecvTsUs(recvUs)
                        .build()
                )
            } else {
                listOf(
                    DepthUpdate.newBuilder()
                        .setInstrument(instrument)
                        .setFirstId(id)
                        .setLastId(id)
                        .addAllBids(parseLevels(data.get("b")))
                        .addAllAsks(parseLevels(data.get("a")))
                        .setExchangeTsMs(ts)
                        .setRecvTsUs(recvUs)
                        .build()
                )
            }
        }

        if (topic.startsWith("publicTrade.")) {
            return data.map { t ->
                Trade.newBuilder()
                    .setInstrument(instrumentOf(EXCHANGE, t.get("s").asText()))
                    .setTradeId(t.get("i").asText())
                    .setPrice(FixedPoint.parse(t.get("p").asText()))
                    .setSize(FixedPoint.parse(t.get("v").asText()))
                    // "S" is the taker's side: a taker buy means the resting seller was the maker
                    .setBuyerIsMaker(t.get("S").asText() == "Sell")
                    .setExchangeTsMs(t.get("T").asLong())
                    .setRecvTsUs(recvUs)
                    .build()
            }
        }
        return emptyList()
    }
}

class BybitSession(
    symbols: List<String>,
    sink: EventSink,
    requestSnapshot: (symbol: String) -> Unit,
) : FeedSession(BybitCodec.EXCHANGE, symbols, sink, requestSnapshot) {

    override fun onFrame(text: String, recvUs: Long) {
        frames++
        for (message in BybitCodec.decodeFrame(text, recvUs)) {
            when (message) {
                is BookSnapshot -> synchronizers[message.instrument.symbol]?.onSnapshot(message)
                is DepthUpdate -> {
                    recordLag(message.exchangeTsMs, recvUs)
                    synchronizers[message.instrument.symbol]?.onDepth(message)
                }
                is Trade -> {
                    trades++
                    sink.publish(MarketEvent.newBuilder().setTrade(message).build())
                }
            }
        }
    }
}

/**
 * Live Bybit spot feed. A book can only be resynchronised by subscribing
 * again, so a sequence gap closes the socket and the reconnect loop takes it
 * from there.
 */
class BybitFeed(
    private val config: FeedConfig,
    private val wsUrl: String = "wss://stream.bybit.com/v5/public/spot",
    private val depth: Int = 50,
) : Feed {
    override val exchange = BybitCodec.EXCHANGE
    private val log = LoggerFactory.getLogger(BybitFeed::class.java)
    private val http = exchangeHttpClient()

    private sealed interface Input {
        class Frame(val text: String, val recvUs: Long) : Input
        class Resync(val symbol: String) : Input
        data object SnapshotTick : Input
        data object StatsTick : Input
        data object PingTick : Input
        class Closed(val cause: Throwable?) : Input
    }

    override suspend fun run(sink: EventSink) {
        var backoffMs = 500L
        while (currentCoroutineContext().isActive) {
            val started = System.nanoTime()
            try {
                coroutineScope { session(this, sink) }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.warn("bybit connection lost: {}", e.toString())
            }
            if (System.nanoTime() - started > 60_000_000_000L) backoffMs = 500L
            delay(backoffMs)
            backoffMs = (backoffMs * 2).coerceAtMost(30_000L)
        }
    }

    private suspend fun session(scope: CoroutineScope, sink: EventSink) {
        val inputs = Channel<Input>(Channel.UNLIMITED)
        val session = BybitSession(config.symbols, sink) { symbol -> inputs.trySend(Input.Resync(symbol)) }

        val socket = openWebSocket(
            http, URI.create(wsUrl),
            onText = { inputs.trySend(Input.Frame(it, WallClock.micros())) },
            onClosed = { inputs.trySend(Input.Closed(it)) },
        )
        val topics = config.symbols.flatMap { listOf("\"orderbook.$depth.$it\"", "\"publicTrade.$it\"") }
        socket.sendText("""{"op":"subscribe","args":[${topics.joinToString(",")}]}""", true)
        log.info("bybit connected: {}", config.symbols)

        scope.launch { while (true) { delay(20_000); inputs.send(Input.PingTick) } }
        scope.launch { while (true) { delay(config.snapshotInterval.toMillis()); inputs.send(Input.SnapshotTick) } }
        scope.launch { while (true) { delay(config.statsInterval.toMillis()); inputs.send(Input.StatsTick) } }

        var framesAtLastStats = 0L
        try {
            for (input in inputs) {
                when (input) {
                    is Input.Frame -> {
                        config.tap?.record('F', "", input.text)
                        session.onFrame(input.text, input.recvUs)
                    }
                    is Input.Resync -> throw IOException("sequence gap on ${input.symbol}, resubscribing")
                    Input.PingTick -> socket.sendText("""{"op":"ping"}""", true)
                    Input.SnapshotTick -> session.publishSnapshots(config.snapshotDepth, WallClock.micros())
                    Input.StatsTick -> {
                        val perSecond = (session.frames - framesAtLastStats) * 1000 / config.statsInterval.toMillis()
                        framesAtLastStats = session.frames
                        log.info("bybit {} msg/s, {}, {}", perSecond, session.lagSummaryAndReset(), session.describe())
                    }
                    is Input.Closed -> throw IOException("socket closed", input.cause)
                }
            }
        } finally {
            socket.abort()
        }
    }
}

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
import kotlinx.coroutines.future.await
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

/**
 * Binance spot wire format.
 *
 * Depth:  {"e":"depthUpdate","E":ms,"s":"BTCUSDT","U":first,"u":last,"b":[[p,q]],"a":[[p,q]]}
 * Trade:  {"e":"trade","E":ms,"s":"BTCUSDT","t":id,"p":"..","q":"..","T":ms,"m":bool}
 * Both arrive wrapped as {"stream":"...","data":{...}} on a combined stream.
 * Snapshot (REST): {"lastUpdateId":n,"bids":[[p,q]],"asks":[[p,q]]}
 */
object BinanceCodec {
    const val EXCHANGE = "binance"
    private val mapper = ObjectMapper()

    /** Returns a [DepthUpdate], a [Trade], or null for anything else (acks, pings). */
    fun decodeFrame(text: String, recvUs: Long): Any? {
        val root = mapper.readTree(text)
        val data = root.get("data") ?: root
        return when (data.get("e")?.asText()) {
            "depthUpdate" -> DepthUpdate.newBuilder()
                .setInstrument(instrumentOf(EXCHANGE, data.get("s").asText()))
                .setFirstId(data.get("U").asLong())
                .setLastId(data.get("u").asLong())
                .addAllBids(parseLevels(data.get("b")))
                .addAllAsks(parseLevels(data.get("a")))
                .setExchangeTsMs(data.get("E").asLong())
                .setRecvTsUs(recvUs)
                .build()
            "trade" -> Trade.newBuilder()
                .setInstrument(instrumentOf(EXCHANGE, data.get("s").asText()))
                .setTradeId(data.get("t").asText())
                .setPrice(FixedPoint.parse(data.get("p").asText()))
                .setSize(FixedPoint.parse(data.get("q").asText()))
                .setBuyerIsMaker(data.get("m").asBoolean())
                .setExchangeTsMs(data.get("T").asLong())
                .setRecvTsUs(recvUs)
                .build()
            else -> null
        }
    }

    fun decodeSnapshot(symbol: String, json: String, recvUs: Long): BookSnapshot {
        val root = mapper.readTree(json)
        val id = root.get("lastUpdateId") ?: throw IOException("not a depth snapshot: ${json.take(200)}")
        return BookSnapshot.newBuilder()
            .setInstrument(instrumentOf(EXCHANGE, symbol))
            .setLastId(id.asLong())
            .addAllBids(parseLevels(root.get("bids")))
            .addAllAsks(parseLevels(root.get("asks")))
            .setRecvTsUs(recvUs)
            .build()
    }
}

class BinanceSession(
    symbols: List<String>,
    sink: EventSink,
    requestSnapshot: (symbol: String) -> Unit,
) : FeedSession(BinanceCodec.EXCHANGE, symbols, sink, requestSnapshot) {

    override fun onFrame(text: String, recvUs: Long) {
        frames++
        when (val message = BinanceCodec.decodeFrame(text, recvUs)) {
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

    fun onSnapshotJson(symbol: String, json: String, recvUs: Long) {
        synchronizers[symbol]?.onSnapshot(BinanceCodec.decodeSnapshot(symbol, json, recvUs))
    }
}

/**
 * Live Binance spot feed: one combined WebSocket for depth diffs and trades,
 * plus REST depth snapshots whenever a book needs (re)synchronising.
 *
 * All state lives in one coroutine. The socket callback, the REST responses
 * and the timers only post messages to a channel, so the session and its
 * synchronizers are never touched concurrently and need no locks.
 */
class BinanceFeed(
    private val config: FeedConfig,
    private val wsBase: String = "wss://stream.binance.com:9443",
    private val restBase: String = "https://api.binance.com",
) : Feed {
    override val exchange = BinanceCodec.EXCHANGE
    private val log = LoggerFactory.getLogger(BinanceFeed::class.java)
    private val http = exchangeHttpClient()

    private sealed interface Input {
        class Frame(val text: String, val recvUs: Long) : Input
        class Snapshot(val symbol: String, val json: String, val recvUs: Long) : Input
        data object SnapshotTick : Input
        data object StatsTick : Input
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
                log.warn("binance connection lost: {}", e.toString())
            }
            // a connection that lasted a while earns a fresh, short backoff
            if (System.nanoTime() - started > 60_000_000_000L) backoffMs = 500L
            delay(backoffMs)
            backoffMs = (backoffMs * 2).coerceAtMost(30_000L)
        }
    }

    private suspend fun session(scope: CoroutineScope, sink: EventSink) {
        val inputs = Channel<Input>(Channel.UNLIMITED)
        val attempts = HashMap<String, Int>()

        val session = BinanceSession(config.symbols, sink) { symbol ->
            val attempt = attempts.merge(symbol, 1, Int::plus)!!
            scope.launch {
                // A snapshot fetched too early is older than the first buffered diff
                // and has to be thrown away, so give the stream a moment on retries.
                if (attempt > 1) delay(300)
                inputs.send(Input.Snapshot(symbol, fetchSnapshot(symbol), WallClock.micros()))
            }
        }

        val streams = config.symbols.joinToString("/") { s ->
            val lower = s.lowercase()
            "$lower@depth@100ms/$lower@trade"
        }
        val socket = openWebSocket(
            http, URI.create("$wsBase/stream?streams=$streams"),
            onText = { inputs.trySend(Input.Frame(it, WallClock.micros())) },
            onClosed = { inputs.trySend(Input.Closed(it)) },
        )
        log.info("binance connected: {}", config.symbols)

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
                    is Input.Snapshot -> {
                        config.tap?.record('S', input.symbol, input.json)
                        session.onSnapshotJson(input.symbol, input.json, input.recvUs)
                        attempts.remove(input.symbol)
                    }
                    Input.SnapshotTick -> session.publishSnapshots(config.snapshotDepth, WallClock.micros())
                    Input.StatsTick -> {
                        val perSecond = (session.frames - framesAtLastStats) * 1000 / config.statsInterval.toMillis()
                        framesAtLastStats = session.frames
                        log.info("binance {} msg/s, {}, {}", perSecond, session.lagSummaryAndReset(), session.describe())
                    }
                    is Input.Closed -> throw IOException("socket closed", input.cause)
                }
            }
        } finally {
            socket.abort()
        }
    }

    private suspend fun fetchSnapshot(symbol: String): String {
        val request = HttpRequest.newBuilder(URI.create("$restBase/api/v3/depth?symbol=$symbol&limit=1000"))
            .timeout(Duration.ofSeconds(15))
            .GET()
            .build()
        val response = http.sendAsync(request, HttpResponse.BodyHandlers.ofString()).await()
        if (response.statusCode() != 200) {
            throw IOException("depth snapshot for $symbol: HTTP ${response.statusCode()} ${response.body().take(200)}")
        }
        return response.body()
    }
}

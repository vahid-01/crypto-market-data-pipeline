package io.github.vahid01.mdp.feed

import com.fasterxml.jackson.databind.JsonNode
import io.github.vahid01.mdp.FixedPoint
import io.github.vahid01.mdp.bus.EventSink
import io.github.vahid01.mdp.bus.instrumentOf
import io.github.vahid01.mdp.proto.Level
import io.github.vahid01.mdp.sync.BookSynchronizer
import org.HdrHistogram.Histogram
import org.slf4j.LoggerFactory
import java.net.InetSocketAddress
import java.net.ProxySelector
import java.net.URI
import java.net.http.HttpClient
import java.net.http.WebSocket
import java.time.Duration
import java.util.concurrent.CompletionStage
import java.util.concurrent.TimeUnit

/** A live connection to one exchange. Runs until cancelled, reconnecting as needed. */
interface Feed {
    val exchange: String
    suspend fun run(sink: EventSink)
}

data class FeedConfig(
    val symbols: List<String>,
    /** How often a full book is re-published so late consumers can catch up. */
    val snapshotInterval: Duration = Duration.ofSeconds(30),
    /** Levels per side in the periodic snapshots. */
    val snapshotDepth: Int = 1000,
    val statsInterval: Duration = Duration.ofSeconds(10),
    /** Receives every raw input, for recording. See [io.github.vahid01.mdp.replay.Recording]. */
    val tap: RawTap? = null,
)

/** `kind` is 'F' for a WebSocket frame or 'S' for a REST snapshot body. */
fun interface RawTap {
    fun record(kind: Char, symbol: String, payload: String)
}

/**
 * The exchange-specific half of a feed with the network removed: it is handed
 * raw text and produces events. Live feeds drive it from a socket; tests and
 * benchmarks drive it from a recording.
 */
abstract class FeedSession(
    val exchange: String,
    symbols: List<String>,
    protected val sink: EventSink,
    requestSnapshot: (symbol: String) -> Unit,
) {
    val synchronizers: Map<String, BookSynchronizer> = symbols.associateWith { symbol ->
        BookSynchronizer(
            instrument = instrumentOf(exchange, symbol),
            emit = sink::publish,
            requestSnapshot = { requestSnapshot(symbol) },
        )
    }

    var frames: Long = 0
        protected set
    var trades: Long = 0
        protected set

    /** Milliseconds between the exchange's event time and our receive time. */
    val exchangeLagMs = Histogram(60_000L, 2)
    private var aheadOfLocalClock = 0L

    abstract fun onFrame(text: String, recvUs: Long)

    /** Re-publish the current book of every synced instrument. */
    fun publishSnapshots(depth: Int, recvUs: Long) {
        for (sync in synchronizers.values) {
            if (sync.state == BookSynchronizer.State.SYNCED) {
                sink.publish(
                    io.github.vahid01.mdp.proto.MarketEvent.newBuilder()
                        .setSnapshot(sync.book.toSnapshot(depth, recvUs))
                        .build()
                )
            }
        }
    }

    protected fun recordLag(exchangeTsMs: Long, recvUs: Long) {
        if (exchangeTsMs <= 0) return
        val lag = recvUs / 1000 - exchangeTsMs
        if (lag < 0) aheadOfLocalClock++ else exchangeLagMs.recordValue(lag.coerceAtMost(60_000))
    }

    /**
     * Exchange lag since the last call, for the stats line. The figure compares
     * the exchange's clock with this machine's, so it is only as good as local
     * time synchronisation; when the local clock is behind, events appear to
     * arrive before they happened and no lag can be stated.
     */
    fun lagSummaryAndReset(): String {
        val measured = exchangeLagMs.totalCount
        val summary = if (aheadOfLocalClock > measured) {
            "exchange lag n/a (local clock is behind the exchange's)"
        } else {
            "exchange lag p50=${exchangeLagMs.getValueAtPercentile(50.0)}ms p99=${exchangeLagMs.getValueAtPercentile(99.0)}ms"
        }
        exchangeLagMs.reset()
        aheadOfLocalClock = 0
        return summary
    }

    fun describe(): String = synchronizers.entries.joinToString(" ") { (symbol, sync) ->
        val state = if (sync.state == BookSynchronizer.State.SYNCED) "synced" else "syncing"
        "$symbol[$state levels=${sync.book.bids.size}/${sync.book.asks.size} gaps=${sync.gaps}]"
    }
}

/**
 * HTTP client for exchange connections. The JDK ignores the conventional
 * `HTTPS_PROXY` / `HTTP_PROXY` environment variables, so they are honoured
 * here; both REST calls and WebSockets then tunnel through the proxy.
 * Only HTTP proxies are supported, because that is all the JDK client offers.
 */
internal fun exchangeHttpClient(): HttpClient {
    val builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15))
    val configured = sequenceOf("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy")
        .mapNotNull { System.getenv(it) }
        .firstOrNull { it.isNotBlank() }
    if (configured != null) {
        val uri = URI.create(if ("://" in configured) configured else "http://$configured")
        val scheme = uri.scheme.lowercase()
        if (scheme == "http" || scheme == "https") {
            val port = if (uri.port > 0) uri.port else if (scheme == "https") 443 else 80
            builder.proxy(ProxySelector.of(InetSocketAddress(uri.host, port)))
        } else {
            LoggerFactory.getLogger("mdp.net").warn(
                "ignoring {} proxy from the environment: only HTTP proxies are supported", scheme
            )
        }
    }
    return builder.build()
}

/** `[["price","size"], ...]` as sent by both Binance and Bybit. */
internal fun parseLevels(array: JsonNode?): List<Level> {
    if (array == null || !array.isArray) return emptyList()
    val out = ArrayList<Level>(array.size())
    for (entry in array) {
        out.add(
            Level.newBuilder()
                .setPrice(FixedPoint.parse(entry[0].asText()))
                .setSize(FixedPoint.parse(entry[1].asText()))
                .build()
        )
    }
    return out
}

/**
 * Open a WebSocket on the JDK client. Text frames may arrive in fragments;
 * `onText` is only called with complete messages.
 */
internal fun openWebSocket(
    client: HttpClient,
    uri: URI,
    onText: (String) -> Unit,
    onClosed: (Throwable?) -> Unit,
): WebSocket {
    val listener = object : WebSocket.Listener {
        private val partial = StringBuilder()

        override fun onOpen(webSocket: WebSocket) {
            webSocket.request(1)
        }

        override fun onText(webSocket: WebSocket, data: CharSequence, last: Boolean): CompletionStage<*>? {
            if (last && partial.isEmpty()) {
                onText(data.toString())
            } else {
                partial.append(data)
                if (last) {
                    onText(partial.toString())
                    partial.setLength(0)
                }
            }
            webSocket.request(1)
            return null
        }

        override fun onClose(webSocket: WebSocket, statusCode: Int, reason: String): CompletionStage<*>? {
            onClosed(null)
            return null
        }

        override fun onError(webSocket: WebSocket, error: Throwable) {
            onClosed(error)
        }
    }
    return client.newWebSocketBuilder()
        .connectTimeout(Duration.ofSeconds(15))
        .buildAsync(uri, listener)
        .get(20, TimeUnit.SECONDS)
}

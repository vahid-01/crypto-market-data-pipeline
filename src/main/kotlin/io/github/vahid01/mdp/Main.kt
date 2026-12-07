package io.github.vahid01.mdp

import io.github.vahid01.mdp.bus.DEFAULT_TOPIC
import io.github.vahid01.mdp.bus.EventSink
import io.github.vahid01.mdp.bus.EventSource
import io.github.vahid01.mdp.bus.InMemoryBus
import io.github.vahid01.mdp.bus.KafkaEventSink
import io.github.vahid01.mdp.bus.KafkaEventSource
import io.github.vahid01.mdp.bus.instrumentOf
import io.github.vahid01.mdp.feed.BinanceFeed
import io.github.vahid01.mdp.feed.BybitFeed
import io.github.vahid01.mdp.feed.Feed
import io.github.vahid01.mdp.feed.FeedConfig
import io.github.vahid01.mdp.feed.RawTap
import io.github.vahid01.mdp.proto.BookRequest
import io.github.vahid01.mdp.proto.InstrumentRequest
import io.github.vahid01.mdp.proto.MarketDataGrpcKt
import io.github.vahid01.mdp.replay.Bench
import io.github.vahid01.mdp.replay.Recorder
import io.github.vahid01.mdp.service.BookBuilder
import io.github.vahid01.mdp.service.MarketDataService
import io.grpc.ManagedChannelBuilder
import io.grpc.ServerBuilder
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import java.nio.file.Path
import java.time.Duration
import kotlin.system.exitProcess

private val log = LoggerFactory.getLogger("mdp")

private const val USAGE = """crypto-market-data-pipeline

  standalone  exchange -> order books -> gRPC, all in one process (no Kafka)
  ingest      exchange -> Kafka
  serve       Kafka -> order books -> gRPC
  top         gRPC client: print the live best bid/ask
  book        gRPC client: print the current book
  record      save raw exchange input to a file for replay
  bench       replay a recording and report throughput and latency

options (defaults in brackets)
  --exchanges binance,bybit      [binance]
  --symbols   BTCUSDT,ETHUSDT    [BTCUSDT]
  --kafka     host:port          [localhost:9092]
  --topic     name               [$DEFAULT_TOPIC]
  --port      gRPC port          [9090]
  --target    gRPC host:port     [localhost:9090]
  --exchange / --symbol          for top, book and record [binance / BTCUSDT]
  --depth     levels per side    [10]
  --count     quotes to print    [20]
  --seconds   recording length   [60]
  --file      recording path     [samples/binance-btcusdt.rec.gz]
"""

fun main(args: Array<String>) {
    if (args.isEmpty() || args[0] in setOf("-h", "--help", "help")) {
        println(USAGE)
        return
    }
    val options = parseOptions(args.drop(1))
    try {
        dispatch(args[0], options)
    } catch (e: io.grpc.StatusException) {
        System.err.println("${e.status.code}: ${e.status.description ?: "request failed"}")
        exitProcess(1)
    }
}

private fun dispatch(command: String, options: Map<String, String>) {
    when (command) {
        "standalone" -> runStandalone(options)
        "ingest" -> runIngest(options)
        "serve" -> runServe(options)
        "top" -> runTop(options)
        "book" -> runBook(options)
        "record" -> runRecord(options)
        "bench" -> Bench.run(Path.of(options["file"] ?: "samples/binance-btcusdt.rec.gz"))
        else -> {
            System.err.println("unknown command '$command'\n")
            println(USAGE)
            exitProcess(2)
        }
    }
}

private fun parseOptions(args: List<String>): Map<String, String> {
    val out = HashMap<String, String>()
    var i = 0
    while (i < args.size) {
        val name = args[i]
        require(name.startsWith("--") && i + 1 < args.size) { "expected --name value, got '$name'" }
        out[name.removePrefix("--")] = args[i + 1]
        i += 2
    }
    return out
}

private fun feeds(options: Map<String, String>, tap: RawTap? = null): List<Feed> {
    val symbols = (options["symbols"] ?: options["symbol"] ?: "BTCUSDT").split(",").map { it.trim().uppercase() }
    val config = FeedConfig(symbols = symbols, tap = tap)
    return (options["exchanges"] ?: options["exchange"] ?: "binance").split(",").map { name ->
        when (name.trim().lowercase()) {
            "binance" -> BinanceFeed(config)
            "bybit" -> BybitFeed(config)
            else -> throw IllegalArgumentException("unknown exchange '$name' (known: binance, bybit)")
        }
    }
}

private fun CoroutineScope.startFeeds(feeds: List<Feed>, sink: EventSink) {
    for (feed in feeds) launch(Dispatchers.Default) { feed.run(sink) }
}

private fun CoroutineScope.startBuilder(source: EventSource, port: Int): BookBuilder {
    val builder = BookBuilder()
    launch(Dispatchers.Default) { source.events().collect(builder::onEvent) }
    val server = ServerBuilder.forPort(port).addService(MarketDataService(builder)).build().start()
    Runtime.getRuntime().addShutdownHook(Thread { server.shutdown() })
    log.info("gRPC listening on :{}", port)
    launch {
        var applied = 0L
        while (true) {
            delay(10_000)
            val latency = builder.pipelineLatencyUs
            log.info(
                "books {} events/s, pipeline latency p50={}us p99={}us, gaps={}, instruments={}",
                (builder.eventsApplied - applied) / 10,
                latency.getValueAtPercentile(50.0), latency.getValueAtPercentile(99.0),
                builder.gaps, builder.instruments(),
            )
            applied = builder.eventsApplied
            latency.reset()
        }
    }
    return builder
}

private fun runStandalone(options: Map<String, String>) = runBlocking {
    val bus = InMemoryBus()
    startBuilder(bus, (options["port"] ?: "9090").toInt())
    startFeeds(feeds(options), bus)
}

private fun runIngest(options: Map<String, String>) = runBlocking {
    val sink = KafkaEventSink(options["kafka"] ?: "localhost:9092", options["topic"] ?: DEFAULT_TOPIC)
    Runtime.getRuntime().addShutdownHook(Thread { sink.close() })
    log.info("publishing to Kafka {} topic {}", options["kafka"] ?: "localhost:9092", options["topic"] ?: DEFAULT_TOPIC)
    startFeeds(feeds(options), sink)
}

private fun runServe(options: Map<String, String>) = runBlocking {
    val source = KafkaEventSource(options["kafka"] ?: "localhost:9092", options["topic"] ?: DEFAULT_TOPIC)
    startBuilder(source, (options["port"] ?: "9090").toInt())
}

private fun stub(options: Map<String, String>): MarketDataGrpcKt.MarketDataCoroutineStub {
    val channel = ManagedChannelBuilder.forTarget(options["target"] ?: "localhost:9090").usePlaintext().build()
    Runtime.getRuntime().addShutdownHook(Thread { channel.shutdownNow() })
    return MarketDataGrpcKt.MarketDataCoroutineStub(channel)
}

private fun instrument(options: Map<String, String>) =
    instrumentOf((options["exchange"] ?: "binance").lowercase(), (options["symbol"] ?: "BTCUSDT").uppercase())

private fun runTop(options: Map<String, String>) = runBlocking {
    val request = InstrumentRequest.newBuilder().setInstrument(instrument(options)).build()
    stub(options).streamTopOfBook(request).take((options["count"] ?: "20").toInt()).collect { top ->
        println(
            "%s:%s  bid %s x %s   ask %s x %s   spread %s".format(
                top.instrument.exchange, top.instrument.symbol,
                FixedPoint.format(top.bidPrice), FixedPoint.format(top.bidSize),
                FixedPoint.format(top.askPrice), FixedPoint.format(top.askSize),
                FixedPoint.format(top.askPrice - top.bidPrice),
            )
        )
    }
}

private fun runBook(options: Map<String, String>) = runBlocking {
    val request = BookRequest.newBuilder()
        .setInstrument(instrument(options))
        .setDepth((options["depth"] ?: "10").toInt())
        .build()
    val book = stub(options).getBook(request)
    println("${book.instrument.exchange}:${book.instrument.symbol}  update id ${book.lastId}")
    for (level in book.asksList.reversed()) {
        println("  %18s  %16s  ask".format(FixedPoint.format(level.price), FixedPoint.format(level.size)))
    }
    println("  " + "-".repeat(40))
    for (level in book.bidsList) {
        println("  %18s  %16s  bid".format(FixedPoint.format(level.price), FixedPoint.format(level.size)))
    }
}

private fun runRecord(options: Map<String, String>) {
    val path = Path.of(options["file"] ?: "samples/binance-btcusdt.rec.gz")
    val seconds = (options["seconds"] ?: "60").toLong()
    path.toAbsolutePath().parent?.toFile()?.mkdirs()
    Recorder(path).use { recorder ->
        val feed = feeds(options + ("exchanges" to "binance"), tap = recorder).single()
        log.info("recording {}s of binance input to {}", seconds, path)
        runBlocking {
            withTimeoutOrNull(Duration.ofSeconds(seconds).toMillis()) { feed.run { } }
        }
        log.info("wrote {} lines", recorder.lines)
    }
    exitProcess(0)
}

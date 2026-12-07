package io.github.vahid01.mdp.replay

import io.github.vahid01.mdp.bus.EventSink
import io.github.vahid01.mdp.feed.BinanceSession
import io.github.vahid01.mdp.proto.MarketEvent
import io.github.vahid01.mdp.service.BookBuilder
import org.HdrHistogram.Histogram
import java.nio.file.Path

/**
 * Replays a recording through the processing path and reports throughput and
 * per-message latency. No network and no Kafka: this measures the code in
 * this repository, not the machine's link to an exchange.
 *
 * Three stages are timed separately:
 *
 *   ingest   raw JSON frame -> parse -> sequence check -> apply to book -> event
 *   encode   event -> protobuf bytes (what is written to Kafka)
 *   consume  protobuf bytes -> event -> apply to the consumer's book
 */
object Bench {
    private class Collect : EventSink {
        val events = ArrayList<MarketEvent>()
        override fun publish(event: MarketEvent) {
            events.add(event)
        }
    }

    fun run(path: Path, warmupPasses: Int = 5, measuredPasses: Int = 10) {
        val inputs = Recording.load(path)
        val frames = inputs.count { it.kind == 'F' }
        val symbols = Recording.symbols(inputs)
        println("recording: $path")
        println("  ${inputs.size} inputs ($frames frames, ${inputs.size - frames} snapshots), symbols $symbols")

        val ingest = Histogram(3_600_000_000_000L, 3)
        val encode = Histogram(3_600_000_000_000L, 3)
        val consume = Histogram(3_600_000_000_000L, 3)
        var ingestNs = 0L
        var encodeNs = 0L
        var consumeNs = 0L
        var events = 0L
        var bytes = 0L
        var levels = 0L

        for (pass in 0 until warmupPasses + measuredPasses) {
            val measured = pass >= warmupPasses

            // stage 1: ingest
            val collect = Collect()
            val session = BinanceSession(symbols, collect) {}
            val passStart = System.nanoTime()
            for (input in inputs) {
                val t0 = System.nanoTime()
                if (input.kind == 'F') session.onFrame(input.payload, 0) else session.onSnapshotJson(input.symbol, input.payload, 0)
                if (measured && input.kind == 'F') ingest.recordValue(System.nanoTime() - t0)
            }
            if (measured) ingestNs += System.nanoTime() - passStart

            // stage 2: encode
            val encoded = ArrayList<ByteArray>(collect.events.size)
            val encodeStart = System.nanoTime()
            for (event in collect.events) {
                val t0 = System.nanoTime()
                val raw = event.toByteArray()
                if (measured) encode.recordValue(System.nanoTime() - t0)
                encoded.add(raw)
            }
            if (measured) encodeNs += System.nanoTime() - encodeStart

            // stage 3: consume
            val builder = BookBuilder()
            val consumeStart = System.nanoTime()
            for (raw in encoded) {
                val t0 = System.nanoTime()
                builder.onEvent(MarketEvent.parseFrom(raw))
                if (measured) consume.recordValue(System.nanoTime() - t0)
            }
            if (measured) {
                consumeNs += System.nanoTime() - consumeStart
                events += collect.events.size
                bytes += encoded.sumOf { it.size.toLong() }
                levels += collect.events.sumOf {
                    when (it.bodyCase) {
                        MarketEvent.BodyCase.DEPTH -> (it.depth.bidsCount + it.depth.asksCount).toLong()
                        else -> 0L
                    }
                }
            }
        }

        val measuredFrames = frames.toLong() * measuredPasses
        println("  per pass: ${events / measuredPasses} events out, ${levels / measuredPasses} level changes, " +
            "${bytes / measuredPasses / 1024} KiB of protobuf")
        println()
        println("stage      throughput        p50        p99      p99.9        max")
        row("ingest", measuredFrames, ingestNs, ingest)
        row("encode", events, encodeNs, encode)
        row("consume", events, consumeNs, consume)
        println()
        println("(${warmupPasses} warm-up passes discarded, $measuredPasses measured; single thread; " +
            "JVM ${System.getProperty("java.version")}, ${Runtime.getRuntime().availableProcessors()} logical CPUs)")
    }

    private fun row(name: String, count: Long, totalNs: Long, h: Histogram) {
        val perSecond = if (totalNs > 0) count * 1_000_000_000.0 / totalNs else 0.0
        println(
            "%-9s %9.0f msg/s %8.1f us %8.1f us %8.1f us %8.1f us".format(
                name, perSecond,
                h.getValueAtPercentile(50.0) / 1000.0, h.getValueAtPercentile(99.0) / 1000.0,
                h.getValueAtPercentile(99.9) / 1000.0, h.maxValue / 1000.0,
            )
        )
    }
}

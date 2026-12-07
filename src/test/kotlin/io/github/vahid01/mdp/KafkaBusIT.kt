package io.github.vahid01.mdp

import io.github.vahid01.mdp.bus.KafkaEventSink
import io.github.vahid01.mdp.bus.KafkaEventSource
import io.github.vahid01.mdp.bus.instrumentOf
import io.github.vahid01.mdp.proto.MarketEvent
import io.github.vahid01.mdp.replay.Recording
import io.github.vahid01.mdp.service.BookBuilder
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewTopic
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

/**
 * The same recording, but through a real Kafka broker: ingest side publishes,
 * a separate consumer rebuilds the book from the topic. Needs Docker; skipped
 * where there is none.
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaBusIT {
    companion object {
        @Container
        @JvmStatic
        val kafka: KafkaContainer = KafkaContainer("apache/kafka:3.9.0")
            // Kafka 3.9 also advertises the controller listener and refuses 0.0.0.0 there,
            // so bind the controller to localhost (it is only used inside the container).
            .withEnv(
                "KAFKA_LISTENERS",
                "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://localhost:9094",
            )
    }

    @Test
    fun `a book rebuilt from the Kafka topic equals the ingestor's book`() = runBlocking {
        val topic = "md.events.test"
        AdminClient.create(mapOf("bootstrap.servers" to kafka.bootstrapServers)).use {
            it.createTopics(listOf(NewTopic(topic, 3, 1.toShort()))).all().get()
        }

        val recording = Recording.load(Path.of("samples/binance-btcusdt.rec.gz"))
        val expectedEvents = ArrayList<MarketEvent>()
        Recording.replayBinance(recording) { expectedEvents.add(it) }

        val builder = BookBuilder()
        val ready = CompletableDeferred<Unit>()
        val seen = AtomicInteger()
        val source = KafkaEventSource(kafka.bootstrapServers, topic, onReady = { ready.complete(Unit) })
        val consumer = launch(Dispatchers.Default) {
            source.events().collect {
                builder.onEvent(it)
                seen.incrementAndGet()
            }
        }
        withTimeout(60_000) { ready.await() }

        val session = KafkaEventSink(kafka.bootstrapServers, topic).use { sink ->
            Recording.replayBinance(recording, sink)
        }

        try {
            withTimeout(60_000) { while (seen.get() < expectedEvents.size) delay(50) }
        } catch (e: TimeoutCancellationException) {
            throw AssertionError("consumer received ${seen.get()} of ${expectedEvents.size} events", e)
        } finally {
            consumer.cancel()
        }

        val btc = instrumentOf("binance", "BTCUSDT")
        val expected = session.synchronizers.getValue("BTCUSDT").book.toSnapshot(5000)
        assertEquals(expected, assertNotNull(builder.snapshot(btc, 5000)))
        assertEquals(0L, builder.gaps)
    }
}

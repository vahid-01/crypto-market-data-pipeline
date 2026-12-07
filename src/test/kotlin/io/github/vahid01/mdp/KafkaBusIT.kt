package io.github.vahid01.mdp

import io.github.vahid01.mdp.bus.KafkaEventSink
import io.github.vahid01.mdp.bus.KafkaEventSource
import io.github.vahid01.mdp.bus.instrumentOf
import io.github.vahid01.mdp.proto.MarketEvent
import io.github.vahid01.mdp.replay.Recording
import io.github.vahid01.mdp.service.BookBuilder
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.takeWhile
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewTopic
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import java.nio.file.Path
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
        val kafka = KafkaContainer("apache/kafka:3.9.0")
    }

    @Test
    fun `a book rebuilt from the Kafka topic equals the ingestor's book`() = runBlocking {
        val topic = "md.events.test"
        AdminClient.create(mapOf("bootstrap.servers" to kafka.bootstrapServers)).use {
            it.createTopics(listOf(NewTopic(topic, 3, 1.toShort()))).all().get()
        }

        val builder = BookBuilder()
        val source = KafkaEventSource(kafka.bootstrapServers, topic)
        var seen = 0
        val recording = Recording.load(Path.of("samples/binance-btcusdt.rec.gz"))
        val expectedEvents = ArrayList<MarketEvent>()
        Recording.replayBinance(recording) { expectedEvents.add(it) }

        val consumer = launch(Dispatchers.Default) {
            source.events().takeWhile { seen < expectedEvents.size }.collect {
                builder.onEvent(it)
                seen++
            }
        }
        delay(3000) // let the consumer reach the end of the (empty) topic before publishing

        val session = KafkaEventSink(kafka.bootstrapServers, topic).use { sink ->
            Recording.replayBinance(recording, sink)
        }

        withTimeout(60_000) { while (seen < expectedEvents.size) delay(50) }
        consumer.cancel()

        val btc = instrumentOf("binance", "BTCUSDT")
        val expected = session.synchronizers.getValue("BTCUSDT").book.toSnapshot(5000)
        assertEquals(expected, assertNotNull(builder.snapshot(btc, 5000)))
        assertEquals(0L, builder.gaps)
    }
}

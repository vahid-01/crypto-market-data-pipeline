package io.github.vahid01.mdp.bus

import io.github.vahid01.mdp.proto.MarketEvent
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.isActive
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import java.time.Duration
import java.util.Properties
import java.util.concurrent.atomic.AtomicLong

const val DEFAULT_TOPIC = "md.events"

/**
 * Publishes events to one topic, keyed by instrument.
 *
 * Keying by instrument puts each instrument on one partition, which is what
 * preserves the order a book needs. Idempotence keeps that order across
 * producer retries. A small linger trades a few milliseconds for batching and
 * compression; set it to 0 if latency matters more than throughput.
 */
class KafkaEventSink(
    bootstrapServers: String,
    private val topic: String = DEFAULT_TOPIC,
    lingerMs: Int = 2,
) : EventSink, AutoCloseable {
    private val log = LoggerFactory.getLogger(KafkaEventSink::class.java)
    val sendErrors = AtomicLong()

    private val producer = KafkaProducer<String, ByteArray>(Properties().apply {
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer::class.java.name)
        put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
        put(ProducerConfig.ACKS_CONFIG, "all")
        put(ProducerConfig.LINGER_MS_CONFIG, lingerMs)
        put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
        put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 8 * 1024 * 1024)
    })

    override fun publish(event: MarketEvent) {
        val record = ProducerRecord(topic, event.instrument().key(), event.toByteArray())
        producer.send(record) { _, error ->
            if (error != null && sendErrors.incrementAndGet() % 1000 == 1L) {
                log.warn("Kafka send failed: {}", error.toString())
            }
        }
    }

    override fun close() {
        producer.close(Duration.ofSeconds(5))
    }
}

/**
 * Reads every partition of the topic from its current end.
 *
 * A book builder is a stateful reader, not a worker sharing load, so it does
 * not join a consumer group: it assigns all partitions to itself and starts
 * at the latest offset. It then ignores depth updates for an instrument until
 * that instrument's next [io.github.vahid01.mdp.proto.BookSnapshot] arrives,
 * which the ingestor publishes periodically for exactly this reason.
 */
class KafkaEventSource(
    private val bootstrapServers: String,
    private val topic: String = DEFAULT_TOPIC,
    /** Called once the start position is fixed: everything published after this will be read. */
    private val onReady: () -> Unit = {},
) : EventSource {

    override fun events(): Flow<MarketEvent> = flow {
        val consumer = KafkaConsumer<String, ByteArray>(Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer::class.java.name)
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
            put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 20)
        })
        consumer.use {
            // The topic may not exist yet if the consumer starts before the ingestor.
            var partitions = emptyList<TopicPartition>()
            while (partitions.isEmpty() && currentCoroutineContext().isActive) {
                partitions = (it.partitionsFor(topic) ?: emptyList())
                    .map { p -> TopicPartition(p.topic(), p.partition()) }
                if (partitions.isEmpty()) delay(500)
            }
            it.assign(partitions)
            it.seekToEnd(partitions)
            // seekToEnd is lazy; asking for the position resolves it now, so "the end"
            // means the end at this moment rather than at the first poll.
            for (partition in partitions) it.position(partition)
            onReady()
            while (currentCoroutineContext().isActive) {
                for (record in it.poll(Duration.ofMillis(200))) {
                    emit(MarketEvent.parseFrom(record.value()))
                }
            }
        }
    }.flowOn(Dispatchers.IO.limitedParallelism(1))
}

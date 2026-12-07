package io.github.vahid01.mdp.bus

import io.github.vahid01.mdp.proto.Instrument
import io.github.vahid01.mdp.proto.MarketEvent
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow

/** Where the ingestor writes normalised events. Must not block the caller. */
fun interface EventSink {
    fun publish(event: MarketEvent)
}

/** Where a consumer reads them, in publish order per instrument. */
fun interface EventSource {
    fun events(): Flow<MarketEvent>
}

/**
 * Both ends in one process, for the single-binary `standalone` mode and for
 * tests. The Kafka implementation in [KafkaEventSink] / [KafkaEventSource] is
 * a drop-in replacement.
 */
class InMemoryBus : EventSink, EventSource {
    private val channel = Channel<MarketEvent>(Channel.UNLIMITED)

    override fun publish(event: MarketEvent) {
        channel.trySend(event)
    }

    override fun events(): Flow<MarketEvent> = channel.receiveAsFlow()

    fun close() {
        channel.close()
    }
}

fun instrumentOf(exchange: String, symbol: String): Instrument =
    Instrument.newBuilder().setExchange(exchange).setSymbol(symbol).build()

/** "binance:BTCUSDT" - the Kafka record key, and the lookup key everywhere else. */
fun Instrument.key(): String = "$exchange:$symbol"

fun MarketEvent.instrument(): Instrument = when (bodyCase) {
    MarketEvent.BodyCase.TRADE -> trade.instrument
    MarketEvent.BodyCase.DEPTH -> depth.instrument
    MarketEvent.BodyCase.SNAPSHOT -> snapshot.instrument
    else -> Instrument.getDefaultInstance()
}

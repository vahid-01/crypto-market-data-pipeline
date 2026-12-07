package io.github.vahid01.mdp.service

import io.github.vahid01.mdp.bus.key
import io.github.vahid01.mdp.proto.BookRequest
import io.github.vahid01.mdp.proto.BookSnapshot
import io.github.vahid01.mdp.proto.InstrumentRequest
import io.github.vahid01.mdp.proto.MarketDataGrpcKt
import io.github.vahid01.mdp.proto.TopOfBook
import io.github.vahid01.mdp.proto.Trade
import io.grpc.Status
import io.grpc.StatusException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.filterNotNull

/** gRPC façade over a [BookBuilder]. */
class MarketDataService(private val builder: BookBuilder) : MarketDataGrpcKt.MarketDataCoroutineImplBase() {

    override suspend fun getBook(request: BookRequest): BookSnapshot {
        val depth = if (request.depth > 0) request.depth.coerceAtMost(5000) else 20
        return builder.snapshot(request.instrument, depth)
            ?: throw StatusException(
                Status.NOT_FOUND.withDescription(
                    "no synchronised book for ${request.instrument.key()}; known: ${builder.instruments()}"
                )
            )
    }

    override fun streamTopOfBook(request: InstrumentRequest): Flow<TopOfBook> =
        builder.topOfBook(request.instrument).filterNotNull()

    override fun streamTrades(request: InstrumentRequest): Flow<Trade> {
        val wanted = request.instrument
        return builder.trades.filter { it.instrument == wanted }
    }
}

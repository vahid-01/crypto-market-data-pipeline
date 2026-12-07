package io.github.vahid01.mdp.book

import io.github.vahid01.mdp.proto.BookSnapshot
import io.github.vahid01.mdp.proto.DepthUpdate
import io.github.vahid01.mdp.proto.Instrument
import io.github.vahid01.mdp.proto.Level
import io.github.vahid01.mdp.proto.TopOfBook

/**
 * A price-aggregated (level 2) order book for one instrument.
 *
 * This class only applies what it is given. Deciding *whether* an update may
 * be applied (sequence checks, resynchronisation) is the job of
 * [io.github.vahid01.mdp.sync.BookSynchronizer].
 *
 * Not thread-safe.
 */
class OrderBook(val instrument: Instrument) {
    val bids = BookSide(isBid = true)
    val asks = BookSide(isBid = false)

    /** Sequence id of the last update or snapshot applied; -1 before the first. */
    var lastUpdateId: Long = -1
        private set

    fun applySnapshot(snapshot: BookSnapshot) {
        bids.clear()
        asks.clear()
        for (i in 0 until snapshot.bidsCount) {
            val level = snapshot.getBids(i)
            bids.set(level.price, level.size)
        }
        for (i in 0 until snapshot.asksCount) {
            val level = snapshot.getAsks(i)
            asks.set(level.price, level.size)
        }
        lastUpdateId = snapshot.lastId
    }

    fun apply(update: DepthUpdate) {
        for (i in 0 until update.bidsCount) {
            val level = update.getBids(i)
            bids.set(level.price, level.size)
        }
        for (i in 0 until update.asksCount) {
            val level = update.getAsks(i)
            asks.set(level.price, level.size)
        }
        lastUpdateId = update.lastId
    }

    /** True when the best bid is at or above the best ask, which a healthy book never is. */
    fun isCrossed(): Boolean =
        !bids.isEmpty() && !asks.isEmpty() && bids.bestPrice() >= asks.bestPrice()

    fun hasBothSides(): Boolean = !bids.isEmpty() && !asks.isEmpty()

    fun topOfBook(): TopOfBook {
        val builder = TopOfBook.newBuilder().setInstrument(instrument).setLastId(lastUpdateId)
        if (!bids.isEmpty()) builder.setBidPrice(bids.bestPrice()).setBidSize(bids.bestSize())
        if (!asks.isEmpty()) builder.setAskPrice(asks.bestPrice()).setAskSize(asks.bestSize())
        return builder.build()
    }

    /** The best `depth` levels per side, best first. */
    fun toSnapshot(depth: Int, recvTsUs: Long = 0): BookSnapshot {
        val builder = BookSnapshot.newBuilder()
            .setInstrument(instrument)
            .setLastId(lastUpdateId)
            .setRecvTsUs(recvTsUs)
        for (rank in 0 until minOf(depth, bids.size)) {
            builder.addBids(Level.newBuilder().setPrice(bids.priceAt(rank)).setSize(bids.sizeAt(rank)))
        }
        for (rank in 0 until minOf(depth, asks.size)) {
            builder.addAsks(Level.newBuilder().setPrice(asks.priceAt(rank)).setSize(asks.sizeAt(rank)))
        }
        return builder.build()
    }
}

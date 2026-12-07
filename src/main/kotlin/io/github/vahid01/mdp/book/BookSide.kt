package io.github.vahid01.mdp.book

/**
 * One side of an order book: price levels in two parallel primitive arrays.
 *
 * The arrays are sorted so that the **best price is last**: bids ascending,
 * asks descending. Almost every update on a live book lands at or near the
 * best price, so keeping that end at the tail means an insert or delete shifts
 * a handful of elements instead of the whole side. Lookup is a binary search.
 *
 * Compared with a `TreeMap<Long, Long>` this allocates nothing per update and
 * keeps the levels contiguous in memory.
 *
 * Not thread-safe.
 */
class BookSide(private val isBid: Boolean, initialCapacity: Int = 1024) {
    private var prices = LongArray(initialCapacity)
    private var sizes = LongArray(initialCapacity)

    var size: Int = 0
        private set

    /** Set the size at a price. A size of zero removes the level. */
    fun set(price: Long, quantity: Long) {
        val index = find(price)
        if (index >= 0) {
            if (quantity == 0L) removeAt(index) else sizes[index] = quantity
        } else if (quantity != 0L) {
            insertAt(-(index + 1), price, quantity)
        }
    }

    fun clear() {
        size = 0
    }

    /** Price at `rank`, where rank 0 is the best level. */
    fun priceAt(rank: Int): Long = prices[size - 1 - rank]

    fun sizeAt(rank: Int): Long = sizes[size - 1 - rank]

    fun bestPrice(): Long = prices[size - 1]

    fun bestSize(): Long = sizes[size - 1]

    fun isEmpty(): Boolean = size == 0

    /** Size resting at an exact price, or 0 if there is no such level. */
    fun sizeAtPrice(price: Long): Long {
        val index = find(price)
        return if (index >= 0) sizes[index] else 0L
    }

    private fun find(price: Long): Int {
        var low = 0
        var high = size - 1
        while (low <= high) {
            val mid = (low + high) ushr 1
            val p = prices[mid]
            if (p == price) return mid
            // "mid sorts before the target" depends on the storage order
            val before = if (isBid) p < price else p > price
            if (before) low = mid + 1 else high = mid - 1
        }
        return -(low + 1)
    }

    private fun insertAt(index: Int, price: Long, quantity: Long) {
        if (size == prices.size) {
            prices = prices.copyOf(size * 2)
            sizes = sizes.copyOf(size * 2)
        }
        val tail = size - index
        if (tail > 0) {
            System.arraycopy(prices, index, prices, index + 1, tail)
            System.arraycopy(sizes, index, sizes, index + 1, tail)
        }
        prices[index] = price
        sizes[index] = quantity
        size++
    }

    private fun removeAt(index: Int) {
        val tail = size - index - 1
        if (tail > 0) {
            System.arraycopy(prices, index + 1, prices, index, tail)
            System.arraycopy(sizes, index + 1, sizes, index, tail)
        }
        size--
    }
}

package io.github.vahid01.mdp

import io.github.vahid01.mdp.book.BookSide
import java.util.TreeMap
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class FixedPointTest {
    @Test
    fun `parses exchange decimals exactly`() {
        assertEquals(4_779_304_000_000L, FixedPoint.parse("47793.04000000"))
        assertEquals(1L, FixedPoint.parse("0.00000001"))
        assertEquals(150_000_000L, FixedPoint.parse("1.5"))
        assertEquals(4_700_000_000_000L, FixedPoint.parse("47000"))
        assertEquals(50_000_000L, FixedPoint.parse(".5"))
        assertEquals(-250_000_000L, FixedPoint.parse("-2.5"))
        assertEquals(0L, FixedPoint.parse("0.00000000"))
    }

    @Test
    fun `a value a double cannot hold survives the round trip`() {
        // 0.1 + 0.2 != 0.3 in binary floating point; here it is exact
        assertEquals(FixedPoint.parse("0.3"), FixedPoint.parse("0.1") + FixedPoint.parse("0.2"))
        assertEquals("47793.04", FixedPoint.format(FixedPoint.parse("47793.04000000")))
        assertEquals("0.00000001", FixedPoint.format(1L))
        assertEquals("100", FixedPoint.format(FixedPoint.parse("100")))
    }

    @Test
    fun `rejects what it cannot represent instead of rounding`() {
        assertFailsWith<IllegalArgumentException> { FixedPoint.parse("0.000000001") }
        assertFailsWith<IllegalArgumentException> { FixedPoint.parse("12a.5") }
        assertFailsWith<IllegalArgumentException> { FixedPoint.parse("") }
        assertFailsWith<IllegalArgumentException> { FixedPoint.parse(".") }
        assertFailsWith<ArithmeticException> { FixedPoint.parse("99999999999999") }
    }

    @Test
    fun `trailing zeros beyond eight places are harmless`() {
        assertEquals(150_000_000L, FixedPoint.parse("1.5000000000"))
    }
}

class BookSideTest {
    @Test
    fun `bids rank from the highest price down`() {
        val bids = BookSide(isBid = true, initialCapacity = 2)
        for (price in longArrayOf(100, 103, 101, 102)) bids.set(price, price * 10)
        assertEquals(listOf(103L, 102L, 101L, 100L), (0 until bids.size).map(bids::priceAt))
        assertEquals(103L, bids.bestPrice())
        assertEquals(1030L, bids.bestSize())
    }

    @Test
    fun `asks rank from the lowest price up`() {
        val asks = BookSide(isBid = false, initialCapacity = 2)
        for (price in longArrayOf(100, 103, 101, 102)) asks.set(price, 1)
        assertEquals(listOf(100L, 101L, 102L, 103L), (0 until asks.size).map(asks::priceAt))
    }

    @Test
    fun `zero size removes a level and an unknown level is ignored`() {
        val bids = BookSide(isBid = true)
        bids.set(100, 5)
        bids.set(101, 7)
        bids.set(101, 0)
        bids.set(999, 0)
        assertEquals(1, bids.size)
        assertEquals(100L, bids.bestPrice())
        assertEquals(0L, bids.sizeAtPrice(101))
    }

    @Test
    fun `setting an existing price replaces the size`() {
        val asks = BookSide(isBid = false)
        asks.set(100, 5)
        asks.set(100, 9)
        assertEquals(1, asks.size)
        assertEquals(9L, asks.sizeAtPrice(100))
    }

    @Test
    fun `matches a TreeMap over 200k random updates on both sides`() {
        for (isBid in listOf(true, false)) {
            val random = Random(42)
            val side = BookSide(isBid, initialCapacity = 4)
            val reference = TreeMap<Long, Long>(if (isBid) reverseOrder() else naturalOrder())
            repeat(200_000) {
                val price = 10_000L + random.nextInt(600)
                val size = if (random.nextInt(4) == 0) 0L else 1L + random.nextInt(1000)
                side.set(price, size)
                if (size == 0L) reference.remove(price) else reference[price] = size
            }
            assertTrue(reference.isNotEmpty())
            assertEquals(reference.size, side.size)
            assertEquals(reference.keys.toList(), (0 until side.size).map(side::priceAt))
            assertEquals(reference.values.toList(), (0 until side.size).map(side::sizeAt))
        }
    }
}

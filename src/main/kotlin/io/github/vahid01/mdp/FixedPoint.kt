package io.github.vahid01.mdp

import java.math.BigDecimal
import java.time.Instant

/**
 * Prices and sizes as 64-bit integers with 8 decimal places.
 *
 * Exchanges send decimals as strings ("47793.04000000"). Going through a
 * double would lose exactness and make price levels unreliable as map keys,
 * so the string is parsed straight into a scaled long.
 *
 * Range: about +/- 92 billion with 8 decimals, which covers every price and
 * the sizes of all but a few very low-priced tokens. Overflow throws rather
 * than wrapping.
 */
object FixedPoint {
    const val DECIMALS = 8
    const val SCALE = 100_000_000L

    fun parse(text: CharSequence): Long {
        val n = text.length
        require(n > 0) { "empty decimal" }
        var i = 0
        val negative = text[0] == '-'
        if (negative) i = 1

        var whole = 0L
        var digits = 0
        while (i < n && text[i] != '.') {
            val c = text[i]
            require(c in '0'..'9') { "not a decimal: '$text'" }
            whole = Math.addExact(Math.multiplyExact(whole, 10L), (c - '0').toLong())
            digits++
            i++
        }

        var fraction = 0L
        var fractionDigits = 0
        if (i < n) {
            i++ // skip '.'
            while (i < n) {
                val c = text[i]
                require(c in '0'..'9') { "not a decimal: '$text'" }
                if (fractionDigits < DECIMALS) {
                    fraction = fraction * 10 + (c - '0')
                    fractionDigits++
                } else {
                    require(c == '0') { "more than $DECIMALS decimal places: '$text'" }
                }
                i++
            }
        }
        require(digits + fractionDigits > 0) { "not a decimal: '$text'" }
        while (fractionDigits < DECIMALS) {
            fraction *= 10
            fractionDigits++
        }

        val value = Math.addExact(Math.multiplyExact(whole, SCALE), fraction)
        return if (negative) -value else value
    }

    fun format(value: Long): String {
        val plain = BigDecimal.valueOf(value, DECIMALS).stripTrailingZeros()
        return if (plain.scale() < 0) plain.setScale(0).toPlainString() else plain.toPlainString()
    }
}

object WallClock {
    /** Microseconds since the Unix epoch. */
    fun micros(): Long {
        val now = Instant.now()
        return now.epochSecond * 1_000_000L + now.nano / 1_000
    }
}

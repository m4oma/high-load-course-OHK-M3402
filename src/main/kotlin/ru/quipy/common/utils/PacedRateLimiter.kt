package ru.quipy.common.utils

import java.time.Duration
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.LockSupport

class PacedRateLimiter(rate: Long, window: Duration, spinTail: Duration = Duration.ZERO) {
    init { require(rate > 0); require(!window.isNegative && !window.isZero) }
    private val interval = (window.toNanos() - 1) / rate + 1
    private val spinNanos = spinTail.toNanos()
    private val minGap = if (spinNanos > 0) interval / 2 else 0
    private val resetAfter = if (spinNanos > 0) 4 * interval.coerceAtMost(Long.MAX_VALUE / 4) else interval
    private val turn = Semaphore(1, true)
    private var nextDispatch: Long? = null
    private var lastDispatch: Long? = null

    init {
        require(spinNanos in 0..1_000_000) { "Pacing spin tail must be between 0 and 1 ms" }
    }

    fun tickBlocking(timeout: Duration): Boolean {
        if (timeout.isNegative || timeout.isZero) return false
        val started = System.nanoTime()
        val budget = timeout.toNanos()
        if (!turn.tryAcquire(budget, TimeUnit.NANOSECONDS)) return false
        try {
            while (true) {
                val now = System.nanoTime()
                val remaining = budget - (now - started)
                if (remaining <= 0) return false
                val slot = nextDispatch ?: now
                val gapWait = lastDispatch?.let { minGap - (now - it) } ?: 0L
                val wait = maxOf(slot - now, gapWait)
                if (wait <= 0) {
                    nextDispatch = if (now - slot >= resetAfter) now + interval else slot + interval
                    lastDispatch = now
                    return true
                }
                if (wait >= remaining) return false
                if (spinNanos == 0L) {
                    TimeUnit.NANOSECONDS.sleep(wait)
                } else {
                    val park = wait - spinNanos
                    if (park > 0) LockSupport.parkNanos(park) else Thread.onSpinWait()
                    if (Thread.interrupted()) throw InterruptedException()
                }
            }
        } finally {
            turn.release()
        }
    }
}

package ru.quipy.common.utils

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withTimeoutOrNull
import java.time.Duration
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit.NANOSECONDS
import kotlin.coroutines.resume

class PacedRateLimiter(rate: Int, window: Duration, private val scheduler: ScheduledExecutorService) {
    init {
        require(rate > 0)
        require(!window.isNegative && !window.isZero)
    }

    private val interval = (window.toNanos() + rate - 1) / rate
    private val mutex = Mutex()
    private var lastDispatch: Long? = null

    suspend fun <T : Any> dispatchBefore(latestStart: Long, dispatch: () -> T?): T? {
        var locked = false
        try {
            val ready = withTimeoutOrNull(latestStart - System.currentTimeMillis()) {
                mutex.lock()
                locked = true
                val wait = lastDispatch?.let { interval - (System.nanoTime() - it) } ?: 0L
                if (wait > 0) {
                    suspendCancellableCoroutine { continuation ->
                        val wake = scheduler.schedule({ continuation.resume(Unit) }, wait, NANOSECONDS)
                        continuation.invokeOnCancellation { wake.cancel(false) }
                    }
                }
                true
            }
            if (ready != true || System.currentTimeMillis() >= latestStart) return null
            currentCoroutineContext().ensureActive()
            val result = dispatch() ?: return null
            lastDispatch = System.nanoTime()
            return result
        } finally {
            if (locked) mutex.unlock()
        }
    }
}

package ru.quipy.common.utils

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit

class PaymentAdmissionDispatcher(
    private val limiter: PaymentAdmissionLimiter,
) : AutoCloseable {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val scheduler = ScheduledThreadPoolExecutor(1, NamedThreadFactory("payment-admission-scheduler")).apply {
        removeOnCancelPolicy = true
    }
    val pendingCount: Int get() = scheduler.queue.size

    fun submit(maxWaitMillis: Long, processingAllowanceMillis: Long, task: suspend () -> Unit): Boolean {
        if (!scope.isActive) return false
        val at = limiter.reserve(maxWaitMillis, processingAllowanceMillis) ?: return false
        val job = scope.launch(start = CoroutineStart.LAZY) { task() }
        val scheduled = try {
            scheduler.schedule(Runnable { job.start() }, (at - System.nanoTime()).coerceAtLeast(0), TimeUnit.NANOSECONDS)
        } catch (_: RejectedExecutionException) {
            job.cancel()
            limiter.complete()
            return false
        }
        job.invokeOnCompletion {
            limiter.complete()
            scheduled.cancel(false)
        }
        return true
    }

    override fun close() {
        scheduler.shutdownNow()
        scope.cancel()
    }
}

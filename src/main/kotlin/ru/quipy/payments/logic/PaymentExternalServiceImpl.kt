package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.PacedRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit.MILLISECONDS
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.concurrent.atomic.AtomicInteger
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.time.Duration.Companion.nanoseconds

class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
    private val maxAttempts: Int,
    private val retryDelayMillis: Long,
    private val resultPersistenceReserveMillis: Long,
    private val client: HttpClient,
    scheduler: ScheduledExecutorService,
    private val providerTimeoutCapMillis: Long = 0,
    private val localTimeoutRetry: Boolean = false,
    localTimeoutRetryHosts: Set<String> = emptySet(),
) : PaymentExternalSystemAdapter {
    companion object {
        private val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)
        private val mapper = ObjectMapper().registerKotlinModule()
        private const val PROVIDER_RESPONSE_RESERVE_MILLIS = 100L
    }

    private data class AttemptResult(
        val success: Boolean,
        val processedAt: Long,
        val reason: String? = null,
        val retryable: Boolean = false,
    )

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val endpoint = "http://$paymentProviderHostPort/external/process" +
        "?serviceName=${encode(serviceName)}&token=${encode(token)}&accountName=${encode(accountName)}"
    private val rateLimiter = PacedRateLimiter(rateLimitPerSec, Duration.ofSeconds(1), scheduler)
    private val ongoingWindow = Semaphore(parallelRequests)

    private val tags = arrayOf("service", serviceName, "account", accountName)
    private val inFlight = AtomicInteger()
    private val waiters = AtomicInteger()
    private val responseHandler = HttpResponse.BodyHandlers.ofString()
    private val httpTimer = meterRegistry.timer("payment.provider.duration", *tags)
    private val successDuration = Timer.builder("payment.provider.success.duration")
        .tags(*tags).publishPercentileHistogram().register(meterRegistry)
    private val dispatchBudgets = listOf("success", "failure", "timeout", "provider_timeout", "unknown").associateWith { outcome ->
        Timer.builder("payment.provider.dispatch.budget")
            .tags(*tags, "outcome", outcome).publishPercentileHistogram().register(meterRegistry)
    }

    private fun recordWait(startedAt: Long, outcome: String) {
        meterRegistry.timer("payment.queue.wait", *tags, "outcome", outcome)
            .record(Duration.ofMillis((now() - startedAt).coerceAtLeast(0)))
    }

    init {
        require(maxAttempts > 0)
        require(retryDelayMillis >= 0)
        require(resultPersistenceReserveMillis >= 0)
        require(providerTimeoutCapMillis >= 0)
        if (localTimeoutRetry) {
            val providerHost = URI("http://$paymentProviderHostPort").host?.lowercase(Locale.ROOT)
            require(providerHost in localTimeoutRetryHosts) {
                "Provider host '$providerHost' is not listed in payment.provider.local-timeout-retry-hosts"
            }
            require(providerTimeoutCapMillis > 0)
            logger.info("[$accountName] Local simulator timeout retry enabled")
        }
        if (providerTimeoutCapMillis > 0) {
            logger.info("[$accountName] Provider timeout cap: ${providerTimeoutCapMillis}ms")
        }
        listOf("expired_before_send", "success_on_time", "success_after_deadline",
            "provider_failure", "provider_error_unknown").forEach {
            meterRegistry.counter("payment.attempts", *tags, "outcome", it)
        }
        meterRegistry.gauge("payment.provider.inflight", io.micrometer.core.instrument.Tags.of(*tags), inFlight)
        meterRegistry.gauge("payment.admission.waiters", io.micrometer.core.instrument.Tags.of(*tags), waiters)
    }

    private fun count(outcome: String) = meterRegistry.counter("payment.attempts", *tags, "outcome", outcome).increment()

    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val attemptLimit = if (localTimeoutRetry) maxAttempts.coerceAtMost(2) else maxAttempts
        for (attempt in 1..attemptLimit) {
            val retryable = performAttempt(paymentId, amount, paymentStartedAt, deadline, attempt > 1)
            if (!retryable || attempt == attemptLimit) return

            if (latestStart(deadline) - now() <= retryDelayMillis) return
            delay(retryDelayMillis)
            logger.debug("[$accountName] Retrying payment $paymentId")
        }
    }

    private suspend fun performAttempt(
        paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, isRetry: Boolean
    ): Boolean {
        val transactionId = UUID.randomUUID()
        val latestStart = latestStart(deadline)
        val windowAcquired = acquireSlot(latestStart)
        val result = try {
            val submittedAt = now()
            val canStart = windowAcquired && submittedAt < latestStart
            paymentESService.update(paymentId) {
                it.logSubmission(canStart, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
            }

            if (canStart) {
                sendAndAwait(paymentId, transactionId, amount, paymentStartedAt, deadline, isRetry)
            } else {
                expired(paymentStartedAt, "Outdated payment")
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("[$accountName] Payment submission failed for payment $paymentId, txId $transactionId", e)
            AttemptResult(false, now(), "Payment submission failed.")
        } finally {
            if (windowAcquired) ongoingWindow.release()
        }

        paymentESService.update(paymentId) {
            it.logProcessing(result.success, result.processedAt, transactionId, result.reason)
        }
        return result.retryable
    }

    private suspend fun acquireSlot(latestStart: Long): Boolean {
        val wait = latestStart - now()
        if (wait <= 0) return false
        if (ongoingWindow.tryAcquire()) return true

        waiters.incrementAndGet()
        var acquired = false
        try {
            withTimeoutOrNull(wait) {
                ongoingWindow.acquire()
                acquired = true
            }
            return acquired
        } catch (e: CancellationException) {
            if (acquired) ongoingWindow.release()
            throw e
        } finally {
            waiters.decrementAndGet()
        }
    }

    private suspend fun sendAndAwait(
        paymentId: UUID, transactionId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, isRetry: Boolean
    ): AttemptResult {
        val latestStart = latestStart(deadline)
        var httpStarted = 0L
        var dispatchBudgetNanos = 0L
        val sent = rateLimiter.dispatchBefore(latestStart) {
            val callStarted = System.nanoTime()
            val callBudget = deadline - now() - resultPersistenceReserveMillis
            val providerBudget = callBudget - PROVIDER_RESPONSE_RESERVE_MILLIS
            if (providerBudget <= 0) return@dispatchBefore null
            if (localTimeoutRetry && isRetry && providerBudget < providerTimeoutCapMillis) {
                return@dispatchBefore null
            }
            val providerTimeout = if (providerTimeoutCapMillis > 0) {
                minOf(providerBudget, providerTimeoutCapMillis)
            } else {
                providerBudget
            }
            val uri = URI("$endpoint&transactionId=$transactionId&paymentId=$paymentId&amount=$amount" +
                "&timeout=${Duration.ofMillis(providerTimeout)}")
            val request = HttpRequest.newBuilder(uri)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()
            httpStarted = System.nanoTime()
            dispatchBudgetNanos = MILLISECONDS.toNanos(callBudget) - (httpStarted - callStarted)
            if (now() >= latestStart || dispatchBudgetNanos <= 0) return@dispatchBefore null
            client.sendAsync(request, responseHandler)
        } ?: return expired(paymentStartedAt, "There is no time for payment")

        var httpOutcome = "unknown"
        inFlight.incrementAndGet()
        try {
            recordWait(paymentStartedAt, "sent")
            val response = awaitResponse(sent, httpStarted + dispatchBudgetNanos)
            val result = providerResult(paymentId, transactionId, deadline, isRetry, response)
            httpOutcome = when {
                response.statusCode() == 408 -> "provider_timeout"
                result.success -> "success"
                else -> "failure"
            }
            return result
        } catch (e: Exception) {
            if (e is TimeoutCancellationException) currentCoroutineContext().ensureActive()
            else if (e is CancellationException) throw e
            count("provider_error_unknown")
            logger.error("[$accountName] Provider request failed for payment $paymentId, txId $transactionId", e)
            if (e is TimeoutCancellationException || e is HttpTimeoutException) {
                httpOutcome = "timeout"
                return AttemptResult(false, now(), "Request timeout.")
            }
            return AttemptResult(false, now(), "Provider request failed. Payment outcome unknown.")
        } finally {
            inFlight.decrementAndGet()
            val elapsed = System.nanoTime() - httpStarted
            httpTimer.record(elapsed, NANOSECONDS)
            dispatchBudgets.getValue(httpOutcome).record(dispatchBudgetNanos, NANOSECONDS)
            if (httpOutcome == "success") successDuration.record(elapsed, NANOSECONDS)
        }
    }

    private fun providerResult(
        paymentId: UUID, transactionId: UUID, deadline: Long, isRetry: Boolean, response: HttpResponse<String>,
    ): AttemptResult {
        val status = response.statusCode()
        val body = try {
            mapper.readValue(response.body(), ExternalSysResponse::class.java)
        } catch (e: Exception) {
            logger.warn("[$accountName] Invalid provider response (HTTP $status) for payment $paymentId", e)
            null
        }
        val processedAt = now()
        if (status == 408) {
            logger.warn("[$accountName] Provider reported timeout for payment $paymentId, txId $transactionId")
            count("provider_error_unknown")
            val simulatorTimeout = body != null && !body.result && body.message == "Timeout" &&
                body.transactionId == transactionId.toString() && body.paymentId == paymentId.toString()
            val retryable = localTimeoutRetry && !isRetry && simulatorTimeout &&
                deadline - processedAt - retryDelayMillis - resultPersistenceReserveMillis -
                PROVIDER_RESPONSE_RESERVE_MILLIS >= providerTimeoutCapMillis
            return AttemptResult(false, processedAt, "Provider timeout. Payment outcome unknown.", retryable)
        }
        if (body?.result == true) {
            count(if (processedAt > deadline) "success_after_deadline" else "success_on_time")
            logger.debug("[{}] Payment {} succeeded, txId {}", accountName, paymentId, transactionId)
            return AttemptResult(true, processedAt)
        }
        count("provider_failure")
        logger.warn("[$accountName] Provider rejected payment $paymentId (HTTP $status): ${body?.message}")
        val temporary = body?.message?.trim()?.equals("Temporary error", ignoreCase = true) == true
        val reason = when {
            body == null -> "Invalid provider response (HTTP $status)"
            temporary -> "Temporary error"
            body.message == "rate_limit_breached" -> "rate_limit_breached"
            else -> "Provider rejected payment (HTTP $status)"
        }
        return AttemptResult(false, processedAt, reason, temporary)
    }

    private suspend fun awaitResponse(
        response: CompletableFuture<HttpResponse<String>>, timeoutAtNanos: Long,
    ): HttpResponse<String> = try {
        withTimeout((timeoutAtNanos - System.nanoTime()).nanoseconds) {
            suspendCancellableCoroutine { continuation ->
                continuation.invokeOnCancellation { response.cancel(true) }
                response.whenComplete { value, error ->
                    if (error == null) continuation.resume(value)
                    else continuation.resumeWithException((error as? CompletionException)?.cause ?: error)
                }
            }
        }
    } finally {
        if (!response.isDone) response.cancel(true)
    }

    private fun expired(paymentStartedAt: Long, reason: String): AttemptResult {
        recordWait(paymentStartedAt, "discarded")
        count("expired_before_send")
        return AttemptResult(false, now(), reason)
    }

    private fun encode(value: String) = URLEncoder.encode(value, UTF_8)

    override fun ratePerSecond(): Int = rateLimitPerSec

    override fun parallelCapacity(): Int = parallelRequests.coerceAtLeast(1)

    override fun latestStart(deadline: Long) = deadline - requestAverageProcessingTime.toMillis()

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()

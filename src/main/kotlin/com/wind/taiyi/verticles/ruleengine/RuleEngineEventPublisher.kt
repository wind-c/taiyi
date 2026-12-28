package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.utils.MetricsCollector
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.EventBus
import io.vertx.core.eventbus.Message
import io.vertx.core.json.JsonObject
import org.slf4j.LoggerFactory
import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicLong

/**
 * 将 MQTT 事件投递到本节点的规则引擎。
 *
 * 设计要点：
 * - 使用 request + localOnly：事件只由本节点的一个规则引擎消费者处理，避免集群/多实例重复执行；
 *   request 的 reply/fail 同时用于释放在途配额。
 * - 使用信号量限制在途事件数。规则引擎处理不过来时丢弃新事件，避免 EventBus 无界队列导致内存增长。
 * - 丢弃和失败通过指标与限频日志暴露，不在 MQTT 事件循环上阻塞或打印每条消息日志。
 */
class RuleEngineEventPublisher(
    private val eventBus: EventBus,
    private val maxInFlight: Int = DEFAULT_MAX_IN_FLIGHT,
    private val ruleCountProvider: () -> Int = { RuleFactory.ruleCount },
    private val metrics: MetricsCollector? = null,
    private val requestTimeoutMs: Long = DEFAULT_REQUEST_TIMEOUT_MS
) {
    init {
        require(maxInFlight > 0) { "maxInFlight must be positive" }
        require(requestTimeoutMs > 0) { "requestTimeoutMs must be positive" }
    }

    private val inFlight = Semaphore(maxInFlight)
    private val lifecycleLock = Any()
    private val closeCompletion = Promise.promise<Void>()
    private var accepting = true
    private val dropped = AtomicLong()
    private val failed = AtomicLong()

    /**
     * @return true 表示已投递；false 表示已关闭、无规则、达到在途上限或同步投递失败。
     */
    fun publish(event: JsonObject): Boolean {
        if (ruleCountProvider() == 0) return false
        return submit(event) != null
    }

    /** Let inputs with manual acknowledgments wait for the local pipeline's reply. */
    internal fun publishForProcessing(event: JsonObject): Future<Void> {
        if (ruleCountProvider() == 0) return Future.succeededFuture()
        return submit(event)?.mapEmpty() ?: Future.failedFuture("Rule event was not admitted")
    }

    private fun submit(event: JsonObject): Future<Message<Any>>? {
        val admitted = synchronized(lifecycleLock) {
            if (!accepting) return null
            inFlight.tryAcquire()
        }
        if (!admitted) {
            val total = dropped.incrementAndGet()
            metrics?.incrementRuleEventsDropped()
            if (total == 1L || total % DROP_LOG_INTERVAL == 0L) {
                logger.warn(
                    "Rule engine in-flight limit {} reached, dropping event (total dropped: {})",
                    maxInFlight,
                    total
                )
            }
            return null
        }

        val request = try {
            metrics?.setRuleEventsInFlight(inFlightCount().toLong())
            val options = DeliveryOptions()
                .setLocalOnly(true)
                .setSendTimeout(requestTimeoutMs)

            eventBus.request<Any>(EventBusAddress.RULE_ENGINE_EVENT, event, options)
        } catch (e: Exception) {
            try {
                recordFailure(e)
            } finally {
                finishRequest()
            }
            return null
        }

        request.onComplete { result ->
            try {
                if (result.failed()) recordFailure(result.cause())
            } finally {
                finishRequest()
            }
        }
        return request
    }

    /** Seal admission and wait for all accepted requests to reply, fail or time out. */
    fun close(): Future<Void> {
        val drained = synchronized(lifecycleLock) {
            accepting = false
            inFlightCount() == 0
        }
        if (drained) closeCompletion.tryComplete()
        return closeCompletion.future()
    }

    fun inFlightCount(): Int = maxInFlight - inFlight.availablePermits()

    fun droppedCount(): Long = dropped.get()

    fun failedCount(): Long = failed.get()

    private fun finishRequest() {
        val drained = synchronized(lifecycleLock) {
            inFlight.release()
            metrics?.setRuleEventsInFlight(inFlightCount().toLong())
            !accepting && inFlightCount() == 0
        }
        if (drained) closeCompletion.tryComplete()
    }

    private fun recordFailure(cause: Throwable?) {
        val total = failed.incrementAndGet()
        metrics?.incrementRuleEventsFailed()
        if (total == 1L || total % FAILURE_LOG_INTERVAL == 0L) {
            logger.warn(
                "Rule engine event delivery failed (total failures: {}): {}",
                total,
                cause?.message ?: "unknown"
            )
        }
    }

    companion object {
        const val DEFAULT_MAX_IN_FLIGHT = 8192
        const val DEFAULT_REQUEST_TIMEOUT_MS = 30_000L
        private const val DROP_LOG_INTERVAL = 10_000L
        private const val FAILURE_LOG_INTERVAL = 10_000L
        private val logger = LoggerFactory.getLogger(RuleEngineEventPublisher::class.java)
    }
}

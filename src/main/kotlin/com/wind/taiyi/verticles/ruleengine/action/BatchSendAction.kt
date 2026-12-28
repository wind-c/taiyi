package com.wind.taiyi.verticles.ruleengine.action

import com.wind.taiyi.Application
import com.wind.taiyi.verticles.ruleengine.ConnectorFactory
import com.wind.taiyi.verticles.ruleengine.MqttPublishEvent
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.util.ArrayDeque
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * 批量发送动作：将多条 MQTT 消息聚合成批量后通过连接器发送
 *
 * actionParams 配置项:
 * - batch.size: 批量大小，达到该数量时触发发送（默认 100）
 * - flush.interval.ms: 首条消息入队后，未满批次的等待时间（默认 5000 毫秒）
 * - max.buffer.size: 内存缓冲上限，防止下游故障时无限积压导致 OOM（默认 max(10000, batch.size * 10)）
 * - include.metadata: 是否包含事件元数据（默认 true）
 */
class BatchSendAction(
    override val config: ActionConfig,
    private val connector: Connector
) : Action {
    override val type = ActionType.BATCH_SEND

    private val logger = LoggerFactory.getLogger(javaClass)

    private val batchSize = (config.actionParams["batch.size"] ?: config.actionParams["batchSize"])
        ?.toIntOrNull()?.takeIf { it > 0 } ?: DEFAULT_BATCH_SIZE
    private val flushIntervalMs = (config.actionParams["flush.interval.ms"] ?: config.actionParams["intervalMs"])
        ?.toLongOrNull()?.takeIf { it > 0 } ?: DEFAULT_FLUSH_INTERVAL_MS
    private val maxBufferSize = (config.actionParams["max.buffer.size"] ?: config.actionParams["maxBufferSize"])
        ?.toIntOrNull()?.takeIf { it > 0 }?.let { maxOf(it, batchSize) }
        ?: maxOf(DEFAULT_MAX_BUFFER_SIZE, batchSize * 10)
    private val includeMetadata = config.actionParams["include.metadata"]?.toBoolean() ?: true

    private val batchBuffer = ArrayDeque<JsonObject>()
    private val droppedMessages = AtomicLong(0L)
    private val flushScope = CoroutineScope(Dispatchers.IO)
    private var flushTimer: Job? = null
    private var closed = false

    private val sendLock = ReentrantLock()
    private val producerTemplate = lazy { connector.camelContext.createProducerTemplate() }

    private companion object {
        const val DEFAULT_BATCH_SIZE = 100
        const val DEFAULT_FLUSH_INTERVAL_MS = 5_000L
        const val DEFAULT_MAX_BUFFER_SIZE = 10_000
    }

    override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
        return runCatching {
            val mqttEvent = context.mqttEvent as? MqttPublishEvent
                ?: return Result.failure(IllegalStateException("BATCH_SEND 仅支持 MqttPublishEvent"))

            val batchItem = buildBatchItem(mqttEvent, context)
            val shouldFlush = synchronized(batchBuffer) {
                check(!closed) { "Batch send action is closed" }
                if (batchBuffer.size >= maxBufferSize) {
                    droppedMessages.incrementAndGet()
                    Application.metricsCollector?.incrementActionsFailed()
                    scheduleFlushTimerLocked()
                    throw IllegalStateException("Batch buffer capacity ($maxBufferSize) reached for action ${config.id}")
                }
                batchBuffer.addLast(batchItem)
                scheduleFlushTimerLocked()
                batchBuffer.size >= batchSize
            }

            if (shouldFlush) {
                withContext(Dispatchers.IO) { flush(minimumSize = batchSize) }
            }

            "Ok" as T
        }.onFailure { e ->
            context.isSuccess = false
            logger.error("BatchSendAction 执行失败", e)
        }
    }

    private fun scheduleFlushTimerLocked() {
        if (!closed && flushTimer == null && batchBuffer.isNotEmpty()) {
            flushTimer = flushScope.launch {
                delay(flushIntervalMs)
                flush(minimumSize = 1, timer = coroutineContext.job)
            }
        }
    }

    private fun buildBatchItem(event: MqttPublishEvent, context: RuleContext): JsonObject {
        val item = JsonObject()
            .put("topic", event.topic)
            .put("payload", String(event.payloadBytes, Charsets.UTF_8))

        if (includeMetadata) {
            item.put("clientId", event.clientid)
                .put("qos", event.qos)
                .put("retain", event.retain)
                .put("node", event.node)
                .put("timestamp", event.timestamp)
                .put("ruleId", context.matchedRuleId)
        }
        return item
    }

    fun flush() = flush(minimumSize = 1)

    private fun flush(minimumSize: Int, timer: Job? = null): Unit = sendLock.withLock {
        val items = synchronized(batchBuffer) {
            if (closed || batchBuffer.size < minimumSize || (timer != null && timer !== flushTimer)) return
            if (timer == null) flushTimer?.cancel()
            flushTimer = null
            batchBuffer.toList().also { batchBuffer.clear() }
        }

        try {
            val endpointUri = connector.getCamelEndpointUri()
            val batch = JsonArray(items)
            val transformedMessage = connector.transformMessage(batch)
            val headers = connector.buildHeaders(batch)
            if (headers.isEmpty()) {
                producerTemplate.value.sendBody(endpointUri, transformedMessage)
            } else {
                producerTemplate.value.sendBodyAndHeaders(endpointUri, transformedMessage, headers)
            }
            ConnectorFactory.recordSuccess(connector.config.id)
            logger.debug("批量发送成功，数量: {}", items.size)
        } catch (e: Exception) {
            ConnectorFactory.recordFailure(connector.config.id)
            logger.error("批量发送失败，数量: {}", items.size, e)
            synchronized(batchBuffer) {
                if (!closed) {
                    val available = (maxBufferSize - batchBuffer.size).coerceAtLeast(0)
                    val toRestore = if (items.size <= available) items else {
                        val dropped = items.size - available
                        droppedMessages.addAndGet(dropped.toLong())
                        items.takeLast(available)
                    }
                    toRestore.asReversed().forEach(batchBuffer::addFirst)
                    scheduleFlushTimerLocked()
                }
            }
        }
    }

    /** Retires this instance on the configuration worker, before its connector is replaced. */
    internal fun close() {
        synchronized(batchBuffer) {
            if (closed) return
            closed = true
            flushTimer = null
            batchBuffer.clear()
        }
        flushScope.cancel()
        sendLock.withLock {
            if (!producerTemplate.isInitialized()) return
            runCatching { producerTemplate.value.stop() }
                .onFailure { logger.warn("Failed to stop batch send template for {}", config.id, it) }
        }
    }

    fun bufferSize(): Int = synchronized(batchBuffer) { batchBuffer.size }

    fun droppedCount(): Long = droppedMessages.get()
}

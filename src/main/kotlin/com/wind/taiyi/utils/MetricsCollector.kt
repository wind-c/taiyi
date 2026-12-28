package com.wind.taiyi.utils

import com.wind.taiyi.codec.EventBusResponse
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import java.util.concurrent.atomic.AtomicLong

/**
 * Metrics collector for MQTT broker observability
 */
class MetricsCollector(private val meterRegistry: MeterRegistry) {

    // Connection metrics
    private val activeConnections = AtomicLong(0)
    private val totalConnections = Counter.builder("mqtt.connections.total")
        .description("Total number of MQTT connections")
        .register(meterRegistry)

    private val connectionErrors = Counter.builder("mqtt.connections.errors")
        .description("Number of connection errors")
        .register(meterRegistry)

    // Message metrics
    private val messagesPublished = Counter.builder("mqtt.messages.published")
        .description("Total number of published messages")
        .register(meterRegistry)

    private val messagesReceived = Counter.builder("mqtt.messages.received")
        .description("Total number of received messages")
        .register(meterRegistry)

    private val clusterQos1DistributionFailures = listOf("timeout", "rejected", "error").associateWith { reason ->
        Counter.builder("taiyi.cluster.qos1.distribution.failures")
            .description("Terminal failures of confirmed cluster distribution for MQTT QoS 1 publications")
            .tag("reason", reason)
            .register(meterRegistry)
    }

    private val storageQuotaRejections = listOf(
        "retainedMessages", "publishAcl", "subscribeAcl", "rules", "actionConfigs", "connectorConfigs"
    ).associateWith { resource ->
        Counter.builder("taiyi.storage.quota.rejected")
            .description("Storage mutations rejected by the configured cluster-wide quota")
            .tag("resource", resource)
            .register(meterRegistry)
    }

    private val messageProcessingTime = Timer.builder("mqtt.message.processing.time")
        .description("Time taken to process messages")
        .register(meterRegistry)

    // Subscription metrics
    private val activeSubscriptions = AtomicLong(0)
    private val totalSubscriptions = Counter.builder("mqtt.subscriptions.total")
        .description("Total number of subscriptions")
        .register(meterRegistry)

    // Retained message metrics
    private val retainedMessages = AtomicLong(0)

    // Rule engine metrics
    private val rulesEvaluated = Counter.builder("rule.engine.evaluated")
        .description("Total number of rule evaluations")
        .register(meterRegistry)

    private val rulesMatched = Counter.builder("rule.engine.matched")
        .description("Total number of rule matches")
        .register(meterRegistry)

    private val actionsExecuted = Counter.builder("rule.engine.actions.executed")
        .description("Total number of action executions")
        .register(meterRegistry)

    private val actionsFailed = Counter.builder("rule.engine.actions.failed")
        .description("Total number of action execution failures")
        .register(meterRegistry)

    private val ruleProcessingTime = Timer.builder("rule.engine.processing.time")
        .description("Time taken to process rules per event")
        .register(meterRegistry)

    private val ruleEventsDropped = Counter.builder("rule.engine.events.dropped")
        .description("Rule engine events dropped because the in-flight limit was reached")
        .register(meterRegistry)

    private val ruleEventsFailed = Counter.builder("rule.engine.events.failed")
        .description("Rule engine events that failed to be delivered")
        .register(meterRegistry)

    private val ruleEventsInFlight = AtomicLong(0)

    init {
        // Register gauges
        Gauge.builder("mqtt.connections.active",activeConnections){it.get().toDouble()}
            .description("Number of active MQTT connections")
            .register(meterRegistry)

        Gauge.builder("mqtt.subscriptions.active",activeSubscriptions){ it.get().toDouble() }
            .description("Number of active subscriptions")
            .register(meterRegistry)

        Gauge.builder("mqtt.messages.retained",retainedMessages) { it.get().toDouble() }
            .description("Number of retained messages")
            .register(meterRegistry)

        Gauge.builder("rule.engine.events.inflight", ruleEventsInFlight) { it.get().toDouble() }
            .description("Rule engine events currently waiting for processing")
            .register(meterRegistry)
    }

    // Connection metrics methods
    fun incrementConnections() {
        activeConnections.incrementAndGet()
        totalConnections.increment()
    }

    fun decrementConnections() {
        activeConnections.decrementAndGet()
    }

    fun incrementConnectionErrors() {
        connectionErrors.increment()
    }

    // Message metrics methods
    fun incrementMessagesPublished() {
        messagesPublished.increment()
    }

    fun incrementMessagesReceived() {
        messagesReceived.increment()
    }

    fun recordStorageQuotaRejection(resource: String) {
        storageQuotaRejections[resource]?.increment()
    }

    internal fun incrementClusterQos1DistributionFailure(errorCode: Int?) {
        val reason = when (errorCode) {
            EventBusResponse.EVENTBUS_TIMEOUT -> "timeout"
            EventBusResponse.FORWARD_FAILED -> "rejected"
            else -> "error"
        }
        clusterQos1DistributionFailures.getValue(reason).increment()
    }

    /**
     * 记录消息处理耗时。
     *
     * 使用微秒精度：热路径处理耗时常在亚毫秒级，若以毫秒记录会全部归零，
     * 无法用于定位性能问题。
     */
    fun recordMessageProcessingTime(timeMicros: Long) {
        messageProcessingTime.record(timeMicros, java.util.concurrent.TimeUnit.MICROSECONDS)
    }

    // Subscription metrics methods
    fun incrementSubscriptions() {
        activeSubscriptions.incrementAndGet()
        totalSubscriptions.increment()
    }

    fun decrementSubscriptions() {
        activeSubscriptions.decrementAndGet()
    }

    // Retained message metrics methods
    fun incrementRetainedMessages() {
        retainedMessages.incrementAndGet()
    }

    fun decrementRetainedMessages() {
        retainedMessages.decrementAndGet()
    }

    // Rule engine metrics methods
    fun incrementRulesEvaluated() {
        rulesEvaluated.increment()
    }

    fun incrementRulesMatched() {
        rulesMatched.increment()
    }

    fun incrementActionsExecuted() {
        actionsExecuted.increment()
    }

    fun incrementActionsFailed() {
        actionsFailed.increment()
    }

    fun incrementRuleEventsDropped() {
        ruleEventsDropped.increment()
    }

    fun incrementRuleEventsFailed() {
        ruleEventsFailed.increment()
    }

    fun setRuleEventsInFlight(value: Long) {
        ruleEventsInFlight.set(value)
    }

    /**
     * 记录规则处理耗时（微秒精度）。
     */
    fun recordRuleProcessingTime(timeMicros: Long) {
        ruleProcessingTime.record(timeMicros, java.util.concurrent.TimeUnit.MICROSECONDS)
    }
}


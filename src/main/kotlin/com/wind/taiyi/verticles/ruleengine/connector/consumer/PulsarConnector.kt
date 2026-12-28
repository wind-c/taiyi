package com.wind.taiyi.verticles.ruleengine.connector.consumer

import com.wind.taiyi.Application
import com.wind.taiyi.verticles.ruleengine.RuleEngineEventPublisher
import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.RuleInputConnector
import io.vertx.core.Future
import io.vertx.core.json.JsonObject
import org.apache.camel.CamelContext
import org.apache.pulsar.client.api.Consumer
import org.apache.pulsar.client.api.Message
import org.apache.pulsar.client.api.PulsarClient
import org.apache.pulsar.client.api.SubscriptionInitialPosition
import org.apache.pulsar.client.api.SubscriptionType
import org.apache.pulsar.common.naming.TopicName
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

class PulsarConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : RuleInputConnector {
    override val type = ConnectorType.PULSAR_CONSUMER
    private val serviceUrl = requiredParam("serviceUrl")
    private val subscriptionName = requiredParam("subscriptionName")
    private val subscriptionType = enumOption("subscriptionType", SubscriptionType.Exclusive)
    private val initialPosition = enumOption("subscriptionInitialPosition", SubscriptionInitialPosition.Latest)
    private val topic = resolveTopic()
    private val consumerCount = config.configParams["numberOfConsumers"]?.toInt() ?: 1
    private val listenerThreads = config.configParams["numberOfConsumerThreads"]?.toInt() ?: 1
    private val sourceName = "taiyi-pulsar-input-${config.id}"

    // The rule configuration worker owns the client and its subscriptions.
    private var client: PulsarClient? = null

    init {
        require(consumerCount > 0) { "Pulsar consumer numberOfConsumers must be positive" }
    }

    override fun getCamelEndpointUri(): String = "pulsar:$topic"

    override fun toDataSourceRef(): String = sourceName

    override fun registerToCamelRegistry() = Unit

    override fun transformMessage(message: Any): Any = message

    override fun startRuleInput(accept: (JsonObject) -> Future<Void>) {
        if (client != null) return

        val newClient = createClient()
        try {
            val consumer = newClient.newConsumer()
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(subscriptionType)
                .subscriptionInitialPosition(initialPosition)
                .receiverQueueSize(1)
                .messageListener { subscribed, incoming -> deliver(subscribed, incoming, accept) }
            config.configParams["consumerName"]?.let { consumer.consumerName(it) }
            config.configParams["ackTimeoutMillis"]?.toLong()?.let {
                consumer.ackTimeout(it, TimeUnit.MILLISECONDS)
            }
            config.configParams["negativeAckRedeliveryDelayMicros"]?.toLong()?.let {
                consumer.negativeAckRedeliveryDelay(it, TimeUnit.MICROSECONDS)
            }
            repeat(consumerCount) { consumer.subscribe() }
            client = newClient
        } catch (failure: Exception) {
            runCatching { closeClient(newClient) }.onFailure { failure.addSuppressed(it) }
            throw failure
        }
    }

    private fun deliver(consumer: Consumer<ByteArray>, message: Message<ByteArray>, accept: (JsonObject) -> Future<Void>) {
        val event = JsonObject()
            .put("eventType", "message.receive")
            .put("clientid", config.id)
            .put("topic", TopicName.getPartitionedTopicName(message.topicName).toString())
            .put("payload", message.data.toString(Charsets.UTF_8))
            .put("node", Application.nodeId)
            .put("timestamp", System.currentTimeMillis())

        // The Pulsar listener serializes processing for each consumer.
        try {
            accept(event).toCompletionStage().toCompletableFuture().get(SETTLEMENT_TIMEOUT_MS, TimeUnit.MILLISECONDS)
        } catch (interrupted: InterruptedException) {
            Thread.currentThread().interrupt()
            return
        } catch (failure: Exception) {
            logger.debug("Rule input processing failed for {}", sourceName, failure)
            consumer.negativeAcknowledge(message)
            return
        }

        consumer.acknowledgeAsync(message).whenComplete { _, failure ->
            if (failure != null) logger.warn("Pulsar acknowledgment failed for {}", sourceName, failure)
        }
    }

    override fun stopRuleInput() {
        val current = client ?: return
        client = null
        closeClient(current)
    }

    override fun cleanup() = stopRuleInput()

    override fun testConnection(): ConnectionTestResult {
        val started = System.nanoTime()
        return try {
            val probe = createClient()
            try {
                probe.getPartitionsForTopic(topic, false).get(OPERATION_TIMEOUT_MS.toLong(), TimeUnit.MILLISECONDS)
            } finally {
                closeClient(probe)
            }
            ConnectionTestResult(true, "Pulsar topic metadata is available", elapsedMs(started))
        } catch (failure: Exception) {
            if (failure is InterruptedException) Thread.currentThread().interrupt()
            ConnectionTestResult(false, "Pulsar broker or topic is unavailable", elapsedMs(started), failure)
        }
    }

    private fun createClient(): PulsarClient = PulsarClient.builder()
        .serviceUrl(serviceUrl)
        .connectionTimeout(OPERATION_TIMEOUT_MS, TimeUnit.MILLISECONDS)
        .operationTimeout(OPERATION_TIMEOUT_MS, TimeUnit.MILLISECONDS)
        .lookupTimeout(OPERATION_TIMEOUT_MS, TimeUnit.MILLISECONDS)
        .ioThreads(1)
        .listenerThreads(listenerThreads)
        .build()

    private fun closeClient(client: PulsarClient) {
        try {
            client.closeAsync().get(CLOSE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
        } catch (failure: InterruptedException) {
            Thread.currentThread().interrupt()
            throw failure
        }
    }

    private fun resolveTopic(): String {
        val name = requiredParam("topic")
        if ("://" in name) return TopicName.get(name).toString()
        val persistence = config.configParams["persistence"] ?: "persistent"
        val tenant = config.configParams["tenant"] ?: "public"
        val namespace = config.configParams["namespace"] ?: "default"
        return TopicName.get(persistence, tenant, namespace, name).toString()
    }

    private fun requiredParam(name: String): String =
        requireNotNull(config.configParams[name]?.trim()?.takeIf { it.isNotEmpty() }) { "Pulsar consumer requires $name" }

    private inline fun <reified T : Enum<T>> enumOption(name: String, default: T): T {
        val value = config.configParams[name]?.trim() ?: return default
        return requireNotNull(enumValues<T>().firstOrNull { it.name.equals(value, ignoreCase = true) }) {
            "Invalid Pulsar consumer $name: $value"
        }
    }

    private fun elapsedMs(started: Long): Long = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)

    private companion object {
        const val OPERATION_TIMEOUT_MS = 5_000
        const val CLOSE_TIMEOUT_MS = 10_000L
        const val SETTLEMENT_TIMEOUT_MS = RuleEngineEventPublisher.DEFAULT_REQUEST_TIMEOUT_MS + 1_000L
        val logger = LoggerFactory.getLogger(PulsarConnector::class.java)
    }
}

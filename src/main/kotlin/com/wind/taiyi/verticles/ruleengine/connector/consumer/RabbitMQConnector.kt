package com.wind.taiyi.verticles.ruleengine.connector.consumer

import com.rabbitmq.client.AlreadyClosedException
import com.rabbitmq.client.BuiltinExchangeType
import com.rabbitmq.client.CancelCallback
import com.rabbitmq.client.Channel
import com.rabbitmq.client.Connection
import com.rabbitmq.client.ConnectionFactory
import com.rabbitmq.client.DeliverCallback
import com.rabbitmq.client.Delivery
import com.wind.taiyi.Application
import com.wind.taiyi.verticles.ruleengine.RuleEngineEventPublisher
import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.RuleInputConnector
import io.vertx.core.Future
import io.vertx.core.json.JsonObject
import org.apache.camel.CamelContext
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

class RabbitMQConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : RuleInputConnector {
    override val type = ConnectorType.RABBITMQ_CONSUMER

    private val exchange = requireNotNull(config.configParams["exchangeName"]) { "RabbitMQ consumer requires exchangeName" }
    private val queue = requiredParam("queueName")
    private val routingKey = requireNotNull(config.configParams["routingKey"]) { "RabbitMQ consumer requires routingKey" }
    private val hostname = requiredParam("hostname")
    private val portNumber = config.configParams["portNumber"]?.toInt() ?: ConnectionFactory.DEFAULT_AMQP_PORT
    private val autoDeclare = config.configParams["autoDeclare"].toBoolean()
    private val sourceName = "taiyi-rabbitmq-input-${config.id}"

    // The rule configuration worker owns this connection through start and stop.
    private var consumerConnection: Connection? = null

    init {
        require(portNumber in 1..65535) { "RabbitMQ consumer portNumber must be between 1 and 65535" }
        require(!autoDeclare || exchange.isNotBlank()) { "RabbitMQ autoDeclare requires a named exchange" }
    }

    override fun getCamelEndpointUri(): String = "spring-rabbitmq:$exchange?queues=$queue"

    override fun toDataSourceRef(): String = sourceName

    override fun registerToCamelRegistry() = Unit

    override fun transformMessage(message: Any): Any = message

    override fun startRuleInput(accept: (JsonObject) -> Future<Void>) {
        if (consumerConnection != null) return

        val connection = connectionFactory(automaticRecovery = true).newConnection(sourceName)
        try {
            val channel = checkNotNull(connection.createChannel()) { "No RabbitMQ channel available" }
            if (autoDeclare) {
                channel.exchangeDeclare(exchange, BuiltinExchangeType.DIRECT, true)
                channel.queueDeclare(queue, true, false, false, null)
                channel.queueBind(queue, exchange, routingKey)
            }
            channel.basicQos(1)
            channel.basicConsume(
                queue,
                false,
                DeliverCallback { _, delivery -> deliver(channel, delivery, accept) },
                CancelCallback { logger.warn("RabbitMQ cancelled consumer {} on queue {}", sourceName, queue) }
            )
            consumerConnection = connection
        } catch (failure: Exception) {
            connection.abort(CONNECTION_TIMEOUT_MS)
            throw failure
        }
    }

    private fun deliver(channel: Channel, delivery: Delivery, accept: (JsonObject) -> Future<Void>) {
        if (!channel.isOpen) return
        val envelope = delivery.envelope
        val event = JsonObject()
            .put("eventType", "message.receive")
            .put("clientid", config.id)
            .put("topic", envelope.routingKey)
            .put("payload", delivery.body.toString(Charsets.UTF_8))
            .put("node", Application.nodeId)
            .put("timestamp", System.currentTimeMillis())

        // Wait and settle on the RabbitMQ client callback thread.
        val processed = try {
            accept(event).toCompletionStage().toCompletableFuture().get(SETTLEMENT_TIMEOUT_MS, TimeUnit.MILLISECONDS)
            true
        } catch (failure: Exception) {
            if (failure is InterruptedException) Thread.currentThread().interrupt()
            logger.debug("Rule input processing failed for {}", sourceName, failure)
            false
        }

        try {
            if (processed) channel.basicAck(envelope.deliveryTag, false)
            else channel.basicReject(envelope.deliveryTag, false)
        } catch (failure: AlreadyClosedException) {
            logger.debug("RabbitMQ closed {} before delivery settlement", sourceName, failure)
        }
    }

    override fun stopRuleInput() {
        val connection = consumerConnection ?: return
        consumerConnection = null
        connection.abort(CONNECTION_TIMEOUT_MS)
    }

    override fun cleanup() {
        stopRuleInput()
        super.cleanup()
    }

    override fun testConnection(): ConnectionTestResult {
        val started = System.nanoTime()
        return try {
            val probe = connectionFactory(automaticRecovery = false).newConnection("$sourceName-probe")
            try {
                if (!autoDeclare) {
                    val channel = checkNotNull(probe.createChannel()) { "No RabbitMQ channel available" }
                    channel.queueDeclarePassive(queue)
                }
            } finally {
                probe.abort(CONNECTION_TIMEOUT_MS)
            }
            ConnectionTestResult(true, "RabbitMQ broker is reachable", elapsedMs(started))
        } catch (failure: Exception) {
            if (failure is InterruptedException) Thread.currentThread().interrupt()
            ConnectionTestResult(false, "RabbitMQ broker or queue is unavailable", elapsedMs(started), failure)
        }
    }

    private fun connectionFactory(automaticRecovery: Boolean): ConnectionFactory = ConnectionFactory().apply {
        host = hostname
        port = portNumber
        config.configParams["username"]?.let { username = it }
        config.configParams["password"]?.let { password = it }
        connectionTimeout = CONNECTION_TIMEOUT_MS
        handshakeTimeout = CONNECTION_TIMEOUT_MS
        channelRpcTimeout = CONNECTION_TIMEOUT_MS
        shutdownTimeout = CONNECTION_TIMEOUT_MS
        isAutomaticRecoveryEnabled = automaticRecovery
    }

    private fun requiredParam(name: String): String =
        requireNotNull(config.configParams[name]?.takeIf { it.isNotBlank() }) { "RabbitMQ consumer requires $name" }

    private fun elapsedMs(started: Long): Long = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)

    private companion object {
        const val CONNECTION_TIMEOUT_MS = 5_000
        const val SETTLEMENT_TIMEOUT_MS = RuleEngineEventPublisher.DEFAULT_REQUEST_TIMEOUT_MS + 1_000L
        val logger = LoggerFactory.getLogger(RabbitMQConnector::class.java)
    }
}

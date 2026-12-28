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
import org.apache.rocketmq.acl.common.AclClientRPCHook
import org.apache.rocketmq.acl.common.SessionCredentials
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently
import org.apache.rocketmq.common.consumer.ConsumeFromWhere
import org.apache.rocketmq.common.message.MessageExt
import org.apache.rocketmq.remoting.netty.NettyClientConfig
import org.apache.rocketmq.remoting.netty.NettyRemotingClient
import org.apache.rocketmq.remoting.protocol.RemotingCommand
import org.apache.rocketmq.remoting.protocol.RequestCode
import org.apache.rocketmq.remoting.protocol.ResponseCode
import org.apache.rocketmq.remoting.protocol.header.namesrv.GetRouteInfoRequestHeader
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

class RocketMQConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : RuleInputConnector {
    override val type = ConnectorType.ROCKETMQ_CONSUMER

    private val topic = requiredParam("topic")
    private val nameservers = requiredParam("namesrvAddr").split(';').map(String::trim).filter(String::isNotEmpty)
    private val consumerGroup = requiredParam("consumerGroup")
    private val subscribeTags = config.configParams["subscribeTags"]?.trim()?.takeIf { it.isNotEmpty() } ?: "*"
    private val accessKey = config.configParams["accessKey"]?.takeIf { it.isNotBlank() }
    private val secretKey = config.configParams["secretKey"]?.takeIf { it.isNotBlank() }
    private val sourceName = "taiyi-rocketmq-input-${config.id}"

    // The rule configuration worker owns the consumer.
    private var consumer: DefaultMQPushConsumer? = null

    init {
        require(nameservers.isNotEmpty()) { "RocketMQ consumer requires namesrvAddr" }
        require((accessKey == null) == (secretKey == null)) { "RocketMQ consumer requires both accessKey and secretKey for ACL" }
    }

    override fun getCamelEndpointUri(): String = "rocketmq:$topic"

    override fun toDataSourceRef(): String = sourceName

    override fun registerToCamelRegistry() = Unit

    override fun transformMessage(message: Any): Any = message

    override fun startRuleInput(accept: (JsonObject) -> Future<Void>) {
        if (consumer != null) return

        val newConsumer = DefaultMQPushConsumer(consumerGroup, aclHook()).apply {
            namesrvAddr = nameservers.joinToString(";")
            instanceName = "$sourceName-${ProcessHandle.current().pid()}"
            consumeFromWhere = ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET
            consumeMessageBatchMaxSize = 1
            mqClientApiTimeout = OPERATION_TIMEOUT_MS
            awaitTerminationMillisWhenShutdown = SETTLEMENT_TIMEOUT_MS
        }
        try {
            newConsumer.subscribe(topic, subscribeTags)
            newConsumer.registerMessageListener(MessageListenerConcurrently { messages, _ ->
                if (messages.all { deliver(it, accept) }) ConsumeConcurrentlyStatus.CONSUME_SUCCESS
                else ConsumeConcurrentlyStatus.RECONSUME_LATER
            })
            newConsumer.start()
            consumer = newConsumer
        } catch (failure: Exception) {
            runCatching { newConsumer.shutdown() }.onFailure { failure.addSuppressed(it) }
            throw failure
        }
    }

    private fun deliver(message: MessageExt, accept: (JsonObject) -> Future<Void>): Boolean {
        val event = JsonObject()
            .put("eventType", "message.receive")
            .put("clientid", config.id)
            .put("topic", message.topic)
            .put("payload", message.body.toString(Charsets.UTF_8))
            .put("node", Application.nodeId)
            .put("timestamp", System.currentTimeMillis())

        return try {
            // RocketMQ commits the consume result after its listener returns.
            accept(event).toCompletionStage().toCompletableFuture().get(SETTLEMENT_TIMEOUT_MS, TimeUnit.MILLISECONDS)
            true
        } catch (interrupted: InterruptedException) {
            Thread.currentThread().interrupt()
            false
        } catch (failure: Exception) {
            logger.debug("Rule input processing failed for {}", sourceName, failure)
            false
        }
    }

    override fun stopRuleInput() {
        val current = consumer ?: return
        consumer = null
        current.suspend()
        current.shutdown()
    }

    override fun cleanup() = stopRuleInput()

    override fun testConnection(): ConnectionTestResult {
        val started = System.nanoTime()
        return try {
            val client = NettyRemotingClient(NettyClientConfig().apply { connectTimeoutMillis = OPERATION_TIMEOUT_MS })
            try {
                aclHook()?.let { client.registerRPCHook(it) }
                client.updateNameServerAddressList(nameservers.toMutableList())
                client.start()
                val header = GetRouteInfoRequestHeader().also { it.topic = topic }
                val request = RemotingCommand.createRequestCommand(RequestCode.GET_ROUTEINFO_BY_TOPIC, header)
                val response = client.invokeSync(null, request, OPERATION_TIMEOUT_MS.toLong())
                check(response.code == ResponseCode.SUCCESS) { "RocketMQ topic route lookup failed (code ${response.code})" }
            } finally {
                client.shutdown()
            }
            ConnectionTestResult(true, "RocketMQ topic metadata is available", elapsedMs(started))
        } catch (failure: Exception) {
            if (failure is InterruptedException) Thread.currentThread().interrupt()
            ConnectionTestResult(false, "RocketMQ NameServer or topic is unavailable", elapsedMs(started), failure)
        }
    }

    private fun aclHook(): AclClientRPCHook? {
        val access = accessKey ?: return null
        return AclClientRPCHook(SessionCredentials(access, secretKey))
    }

    private fun requiredParam(name: String): String =
        requireNotNull(config.configParams[name]?.trim()?.takeIf { it.isNotEmpty() }) { "RocketMQ consumer requires $name" }

    private fun elapsedMs(started: Long): Long = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)

    private companion object {
        const val OPERATION_TIMEOUT_MS = 5_000
        const val SETTLEMENT_TIMEOUT_MS = RuleEngineEventPublisher.DEFAULT_REQUEST_TIMEOUT_MS + 1_000L
        val logger = LoggerFactory.getLogger(RocketMQConnector::class.java)
    }
}

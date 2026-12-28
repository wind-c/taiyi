package com.wind.taiyi.verticles.ruleengine.connector.consumer

import com.wind.taiyi.Application
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.RuleInputConnector
import com.wind.taiyi.verticles.ruleengine.connector.testKafkaTopicMetadata
import io.vertx.core.Future
import io.vertx.core.json.JsonObject
import org.apache.camel.CamelContext
import org.apache.camel.builder.RouteBuilder
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.utils.Utils
import java.net.URLEncoder

class KafkaConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : RuleInputConnector {
    override val type = ConnectorType.KAFKA_CONSUMER

    private val brokers = requiredParam("brokers").split(',').joinToString(",") { server ->
        val address = server.trim()
        val port = Utils.getPort(address)
        require(!Utils.getHost(address).isNullOrBlank() && port != null && port in 1..65535) {
            "Kafka brokers must be a comma-separated list of host:port addresses"
        }
        address
    }
    private val topic = requiredParam("topic").also {
        require(TOPIC_NAME.matches(it) && it != "." && it != "..") {
            "Kafka consumer requires one literal topic name"
        }
    }
    private val groupId = requiredParam("groupId")
    private val routeId = "taiyi-kafka-input-${config.id}"
    private val endpointUri = buildEndpointUri()

    override fun getCamelEndpointUri(): String = endpointUri

    override fun toDataSourceRef(): String = routeId

    override fun registerToCamelRegistry() = Unit

    override fun transformMessage(message: Any): Any = message

    override fun startRuleInput(accept: (JsonObject) -> Future<Void>) {
        if (camelContext.getRoute(routeId) != null) return
        camelContext.addRoutes(object : RouteBuilder() {
            override fun configure() {
                from(endpointUri).routeId(routeId).process { exchange ->
                    val payload = exchange.message.body as? String ?: return@process
                    accept(JsonObject()
                        .put("eventType", "message.receive")
                        .put("clientid", config.id)
                        .put("topic", topic)
                        .put("payload", payload)
                        .put("node", Application.nodeId)
                        .put("timestamp", System.currentTimeMillis()))
                }
            }
        })
    }

    override fun testConnection() = testKafkaTopicMetadata {
        topic to mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to brokers)
    }

    override fun stopRuleInput() {
        if (camelContext.getRoute(routeId) == null) return
        camelContext.routeController.stopRoute(routeId)
        camelContext.removeRoute(routeId)
    }

    override fun cleanup() {
        stopRuleInput()
        super.cleanup()
    }

    private fun requiredParam(name: String): String =
        requireNotNull(config.configParams[name]?.trim()?.takeIf { it.isNotEmpty() }) { "Kafka consumer requires $name" }

    private fun buildEndpointUri(): String {
        val params = mutableMapOf(
            "brokers" to brokers,
            "groupId" to groupId,
            "clientId" to routeId,
            "valueDeserializer" to StringDeserializer::class.java.name
        )
        for (name in listOf("autoOffsetReset", "maxPollRecords", "pollTimeoutMs", "consumersCount")) {
            config.configParams[name]?.let { params[name] = it }
        }
        (config.configParams["autoCommitEnable"] ?: config.configParams["autoCommit"])?.let {
            params["autoCommitEnable"] = it
        }
        val query = params.entries.joinToString("&") { (name, value) ->
            "$name=${URLEncoder.encode(value, Charsets.UTF_8)}"
        }
        return "kafka:$topic?$query"
    }

    private companion object {
        val TOPIC_NAME = Regex("[a-zA-Z0-9._-]{1,249}")
    }
}

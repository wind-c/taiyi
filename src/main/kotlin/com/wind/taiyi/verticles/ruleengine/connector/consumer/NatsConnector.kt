package com.wind.taiyi.verticles.ruleengine.connector.consumer

import com.wind.taiyi.Application
import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.RuleInputConnector
import io.nats.client.support.Validator
import io.vertx.core.Future
import io.vertx.core.json.JsonObject
import org.apache.camel.CamelContext
import org.apache.camel.builder.RouteBuilder
import org.apache.camel.component.nats.NatsConstants
import org.apache.camel.component.nats.NatsEndpoint
import org.apache.camel.support.DefaultHeaderFilterStrategy
import org.apache.camel.util.URISupport
import java.net.URLEncoder
import java.time.Duration

class NatsConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : RuleInputConnector {
    override val type = ConnectorType.NATS_CONSUMER

    private val routeId = "taiyi-nats-input-${config.id}"
    private val endpointUri = buildEndpointUri()

    override fun getCamelEndpointUri(): String = endpointUri

    override fun toDataSourceRef(): String = routeId

    override fun registerToCamelRegistry() = Unit

    override fun transformMessage(message: Any): Any = message

    override fun startRuleInput(accept: (JsonObject) -> Future<Void>) {
        if (camelContext.getRoute(routeId) != null) return
        val endpoint = camelContext.getEndpoint(endpointUri, NatsEndpoint::class.java)
        endpoint.headerFilterStrategy = DefaultHeaderFilterStrategy().apply {
            // Camel also copies external NATS headers to the exchange.
            setInFilter(setOf(NatsConstants.NATS_SUBJECT))
        }
        camelContext.addRoutes(object : RouteBuilder() {
            override fun configure() {
                from(endpoint).routeId(routeId).process { exchange ->
                    val message = exchange.message
                    val subject = message.getHeader(NatsConstants.NATS_SUBJECT, String::class.java) ?: return@process
                    val payload = message.body as? ByteArray ?: return@process
                    accept(JsonObject()
                        .put("eventType", "message.receive")
                        .put("clientid", config.id)
                        .put("topic", subject)
                        .put("payload", payload.toString(Charsets.UTF_8))
                        .put("node", Application.nodeId)
                        .put("timestamp", System.currentTimeMillis()))
                }
            }
        })
    }

    override fun testConnection(): ConnectionTestResult {
        val started = System.nanoTime()
        return try {
            val endpoint = camelContext.getEndpoint(endpointUri, NatsEndpoint::class.java)
            endpoint.connection.use { connection -> connection.flush(PROBE_TIMEOUT) }
            ConnectionTestResult(true, "NATS broker is reachable", Duration.ofNanos(System.nanoTime() - started).toMillis())
        } catch (e: Exception) {
            if (e is InterruptedException) Thread.currentThread().interrupt()
            ConnectionTestResult(false, "NATS broker connection failed", Duration.ofNanos(System.nanoTime() - started).toMillis(), e)
        }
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

    private fun buildEndpointUri(): String {
        val configParams = config.configParams
        val topic = Validator.validateSubject((configParams["topic"] ?: configParams["subject"]).orEmpty().trim(), true)
        require('?' !in topic && !topic.startsWith("//")) { "NATS consumer topic cannot contain '?' or start with '//'" }
        val servers = requireNotNull(configParams["servers"]?.trim()?.takeIf { it.isNotEmpty() }) {
            "NATS consumer requires servers"
        }
        val options = buildMap<String, Any> {
            put("servers", servers.split(',').joinToString(",") { it.trim() })
            put("replyToDisabled", true)
            put("flushConnection", false)
            configParams["queueName"]?.trim()?.takeIf { it.isNotEmpty() }?.let {
                put("queueName", Validator.validateQueueName(it, true))
            }
            configParams["maxMessages"]?.trim()?.takeIf { it.isNotEmpty() }?.let {
                require(it.toIntOrNull()?.let { limit -> limit > 0 } == true) { "NATS consumer maxMessages must be positive" }
                put("maxMessages", it)
            }
            for (name in listOf("poolSize", "connectionTimeout", "reconnectTimeWait", "maxReconnectAttempts", "pingInterval")) {
                configParams[name]?.toIntOrNull()?.let { put(name, it) }
            }
            for (name in listOf("pedantic", "verbose", "noEcho", "secure")) {
                configParams[name]?.toBooleanStrictOrNull()?.let { put(name, it) }
            }
        }
        val encodedTopic = URLEncoder.encode(topic, Charsets.UTF_8)
        return "nats:$encodedTopic?${URISupport.createQueryString(options)}"
    }

    private companion object {
        val PROBE_TIMEOUT: Duration = Duration.ofSeconds(2)
    }
}

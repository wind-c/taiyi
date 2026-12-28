package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.apache.camel.component.pulsar.PulsarComponent

class PulsarConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.PULSAR

    private data class ParsedParams(
        val serviceUrl: String,
        val topic: String,
        val persistence: String,
        val tenant: String,
        val namespace: String,
        val subscriptionName: String?,
        val subscriptionType: String?,
        val producerName: String?,
        val consumerName: String?,
        val sendTimeoutMs: Long?,
        val ackTimeoutMillis: Long?
    )

    private val parsedParams: ParsedParams by lazy {
        val serviceUrl = config.configParams["serviceUrl"] ?: throw IllegalArgumentException("配置缺失：serviceUrl参数未配置")
        val topic = config.configParams["topic"] ?: throw IllegalArgumentException("配置缺失：topic参数未配置")
        val persistence = config.configParams["persistence"] ?: "persistent"
        val tenant = config.configParams["tenant"] ?: "default"
        val namespace = config.configParams["namespace"] ?: "default"

        ParsedParams(
            serviceUrl = serviceUrl,
            topic = topic,
            persistence = persistence,
            tenant = tenant,
            namespace = namespace,
            subscriptionName = config.configParams["subscriptionName"],
            subscriptionType = config.configParams["subscriptionType"],
            producerName = config.configParams["producerName"],
            consumerName = config.configParams["consumerName"],
            sendTimeoutMs = config.configParams["sendTimeoutMs"]?.toLongOrNull(),
            ackTimeoutMillis = config.configParams["ackTimeoutMillis"]?.toLongOrNull()
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("pulsar:${parsedParams.persistence}://${parsedParams.tenant}/${parsedParams.namespace}/${parsedParams.topic}")
        // Pulsar核心参数
        parsedParams.subscriptionName?.let { uriBuilder.append("&subscriptionName=$it") }
        parsedParams.subscriptionType?.let { uriBuilder.append("&subscriptionType=$it") }
        parsedParams.producerName?.let { uriBuilder.append("&producerName=$it") }
        parsedParams.consumerName?.let { uriBuilder.append("&consumerName=$it") }
        parsedParams.sendTimeoutMs?.let { uriBuilder.append("&sendTimeoutMs=$it") }
        parsedParams.ackTimeoutMillis?.let { uriBuilder.append("&ackTimeoutMillis=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return "pulsar-${parsedParams.topic}"
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val pulsarComponent = PulsarComponent()
            pulsarComponent.configuration.serviceUrl = parsedParams.serviceUrl
            camelContext.registry.bind(toDataSourceRef(), pulsarComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "pulsar-test-message-${System.currentTimeMillis()}"
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            is String -> message.toByteArray()
            is ByteArray -> message
            else -> message.toString().toByteArray()
        }
    }

}

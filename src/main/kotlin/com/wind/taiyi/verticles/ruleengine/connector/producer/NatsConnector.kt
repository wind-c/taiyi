package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.apache.camel.component.nats.NatsComponent

class NatsConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.NATS

    private data class ParsedParams(
        val servers: String,
        val subject: String,
        val queueName: String?,
        val maxReconnectAttempts: Int?,
        val reconnectWait: Long?,
        val connectionTimeout: Long?,
        val pedantic: Boolean?,
        val verbose: Boolean?
    )

    private val parsedParams: ParsedParams by lazy {
        val servers = config.configParams["servers"] ?: throw IllegalArgumentException("配置缺失：servers参数未配置")
        val subject = config.configParams["subject"] ?: throw IllegalArgumentException("配置缺失：subject参数未配置")

        ParsedParams(
            servers = servers,
            subject = subject,
            queueName = config.configParams["queueName"],
            maxReconnectAttempts = config.configParams["maxReconnectAttempts"]?.toIntOrNull(),
            reconnectWait = config.configParams["reconnectWait"]?.toLongOrNull(),
            connectionTimeout = config.configParams["connectionTimeout"]?.toLongOrNull(),
            pedantic = config.configParams["pedantic"]?.toBoolean(),
            verbose = config.configParams["verbose"]?.toBoolean()
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("nats:${parsedParams.subject}?servers=${parsedParams.servers}")
        parsedParams.queueName?.let { uriBuilder.append("&queueName=$it") }
        parsedParams.maxReconnectAttempts?.let { uriBuilder.append("&maxReconnectAttempts=$it") }
        parsedParams.reconnectWait?.let { uriBuilder.append("&reconnectWait=$it") }
        parsedParams.connectionTimeout?.let { uriBuilder.append("&connectionTimeout=$it") }
        parsedParams.pedantic?.let { uriBuilder.append("&pedantic=$it") }
        parsedParams.verbose?.let { uriBuilder.append("&verbose=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return "nats-${parsedParams.subject}"
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val natsComponent = NatsComponent()
            natsComponent.servers = parsedParams.servers
            camelContext.registry.bind(toDataSourceRef(), natsComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "nats-test-message-${System.currentTimeMillis()}"
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            is String -> message.toByteArray()
            is ByteArray -> message
            else -> message.toString().toByteArray()
        }
    }

}

package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.apache.camel.coap.CoAPComponent

class CoAPConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.COAP

    private data class ParsedParams(
        val uri: String,
        val method: String?,
        val coapMethod: String?,
        val observe: Boolean?,
        val blockSize: Int?,
        val accept: String?
    )

    private val parsedParams: ParsedParams by lazy {
        val uri = config.configParams["uri"] ?: throw IllegalArgumentException("配置缺失：uri参数未配置")

        ParsedParams(
            uri = uri,
            method = config.configParams["method"],
            coapMethod = config.configParams["coapMethod"],
            observe = config.configParams["observe"]?.toBoolean(),
            blockSize = config.configParams["blockSize"]?.toIntOrNull(),
            accept = config.configParams["accept"]
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("coap:${parsedParams.uri}")
        parsedParams.method?.let { uriBuilder.append("&method=$it") }
        parsedParams.coapMethod?.let { uriBuilder.append("&coapMethod=$it") }
        parsedParams.observe?.let { uriBuilder.append("&observe=$it") }
        parsedParams.blockSize?.let { uriBuilder.append("&blockSize=$it") }
        parsedParams.accept?.let { uriBuilder.append("&accept=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return "coap-${parsedParams.uri}"
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val coapComponent = CoAPComponent()
            camelContext.registry.bind(toDataSourceRef(), coapComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "coap-test-message"
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            is String -> message
            is ByteArray -> String(message)
            else -> message.toString()
        }
    }

}

package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import io.vertx.core.json.JsonObject
import org.apache.camel.CamelContext
import org.apache.camel.component.http.HttpComponent

class HttpConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.HTTP

    private data class ParsedParams(
        val url: String,
        val method: String?,
        val contentType: String?,
        val acceptType: String?,
        val timeout: Int?,
        val followRedirects: Boolean?
    )

    private val parsedParams: ParsedParams by lazy {
        val url = config.configParams["url"] ?: throw IllegalArgumentException("配置缺失：url参数未配置")

        ParsedParams(
            url = url,
            method = config.configParams["method"],
            contentType = config.configParams["contentType"],
            acceptType = config.configParams["acceptType"],
            timeout = config.configParams["timeout"]?.toIntOrNull(),
            followRedirects = config.configParams["followRedirects"]?.toBoolean()
        )
    }

    private val endpointUri: String by lazy {
        val baseUrl = when {
            parsedParams.url.startsWith("http://") || parsedParams.url.startsWith("https://") -> parsedParams.url
            parsedParams.url.startsWith("//") -> "http:${parsedParams.url}"
            else -> "http://${parsedParams.url}"
        }

        val options = buildList {
            parsedParams.method?.let { add("httpMethod=$it") }
            parsedParams.contentType?.let { add("contentType=$it") }
            parsedParams.acceptType?.let { add("acceptType=$it") }
            parsedParams.timeout?.let { add("timeout=$it") }
            parsedParams.followRedirects?.let { add("followRedirects=$it") }
        }

        if (options.isEmpty()) baseUrl else "$baseUrl?${options.joinToString("&")}"
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return "http-${parsedParams.url}"
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val httpComponent = HttpComponent()
            camelContext.registry.bind(toDataSourceRef(), httpComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "http-test-request"
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            is String -> message
            is ByteArray -> String(message)
            is Map<*, *> -> JsonObject(message as Map<String, Any?>).encode()

            else -> message.toString()
        }
    }

}

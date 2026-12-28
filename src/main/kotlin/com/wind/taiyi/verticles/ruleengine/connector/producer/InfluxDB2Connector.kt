package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.apache.camel.component.influxdb2.InfluxDb2Component

class InfluxDB2Connector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.INFLUXDB2

    private data class ParsedParams(
        val url: String,
        val org: String,
        val bucket: String,
        val token: String,
        val operation: String?,
        val precision: String?
    )

    private val parsedParams: ParsedParams by lazy {
        val url = config.configParams["url"] ?: throw IllegalArgumentException("配置缺失：url参数未配置")
        val org = config.configParams["org"] ?: throw IllegalArgumentException("配置缺失：org参数未配置")
        val bucket = config.configParams["bucket"] ?: throw IllegalArgumentException("配置缺失：bucket参数未配置")
        val token = config.configParams["token"] ?: throw IllegalArgumentException("配置缺失：token参数未配置")

        ParsedParams(
            url = url,
            org = org,
            bucket = bucket,
            token = token,
            operation = config.configParams["operation"],
            precision = config.configParams["precision"]
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("influxdb2:${parsedParams.url}?org=${parsedParams.org}&bucket=${parsedParams.bucket}&token=${parsedParams.token}")
        parsedParams.operation?.let { uriBuilder.append("&operation=$it") }
        parsedParams.precision?.let { uriBuilder.append("&precision=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return "influxdb2-${parsedParams.bucket}"
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val influxDB2Component = InfluxDb2Component()
            camelContext.registry.bind(toDataSourceRef(), influxDB2Component)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "influxdb2-test-data"
    }

    override fun transformMessage(message: Any): Any {
        return when {
            parsedParams.operation?.uppercase() == "INSERT" -> {
                when (message) {
                    is Map<*, *> -> message  // InfluxDB expects Map format for point data
                    else -> mapOf("value" to message)
                }
            }

            else -> message
        }
    }

}

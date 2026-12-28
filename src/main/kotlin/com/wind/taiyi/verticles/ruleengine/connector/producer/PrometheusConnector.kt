package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.apache.camel.component.micrometer.prometheus.MicrometerPrometheus
import kotlin.collections.get

class PrometheusConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.PROMETHEUS

    private data class ParsedParams(
        val serverUrl: String,
        val metricName: String,
        val metricType: String?,
        val help: String?,
        val value: Double?,
        val labels: Map<String, String>?
    )

    private val parsedParams: ParsedParams by lazy {
        val serverUrl = config.configParams["serverUrl"] ?: throw IllegalArgumentException("配置缺失：serverUrl参数未配置")
        val metricName = config.configParams["metricName"] ?: throw IllegalArgumentException("配置缺失：metricName参数未配置")

        ParsedParams(
            serverUrl = serverUrl,
            metricName = metricName,
            metricType = config.configParams["metricType"],
            help = config.configParams["help"],
            value = config.configParams["value"]?.toDoubleOrNull(),
            labels = config.configParams["labels"]?.split(",")?.mapNotNull { label ->
                val parts = label.split("=")
                if (parts.size == 2) parts[0].trim() to parts[1].trim() else null
            }?.toMap()
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("prometheus://${parsedParams.serverUrl}")
        parsedParams.metricType?.let { uriBuilder.append("?metricType=$it") }
        parsedParams.help?.let { uriBuilder.append("&help=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return "prometheus"
    }

    override fun registerToCamelRegistry() {
        // Prometheus 组件通常不需要特殊配置，使用默认组件即可
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val prometheusComponent = MicrometerPrometheus()
            camelContext.registry.bind(toDataSourceRef(), prometheusComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return mapOf(
            "metricName" to "test_metric",
            "value" to 1.0,
            "labels" to mapOf("test" to "true"),
            "help" to "Test metric",
            "metricType" to "GAUGE"
        )
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            is Map<*, *> -> {
                // 合并配置的标签和消息中的标签
                val allLabels = (parsedParams.labels ?: emptyMap()) +
                        (message.filterKeys { it != "value" && it != "metricName" }.mapKeys { it.key.toString() })

                mapOf(
                    "metricName" to (message["metricName"] ?: parsedParams.metricName),
                    "value" to (message["value"] ?: parsedParams.value ?: 1.0),
                    "labels" to allLabels,
                    "help" to (message["help"] ?: parsedParams.help),
                    "metricType" to (message["metricType"] ?: parsedParams.metricType ?: "GAUGE")
                )
            }

            is Number -> {
                mapOf(
                    "metricName" to parsedParams.metricName,
                    "value" to message.toDouble(),
                    "labels" to (parsedParams.labels ?: emptyMap()),
                    "help" to parsedParams.help,
                    "metricType" to (parsedParams.metricType ?: "GAUGE")
                )
            }

            else -> {
                mapOf(
                    "metricName" to parsedParams.metricName,
                    "value" to (parsedParams.value ?: 1.0),
                    "labels" to (parsedParams.labels ?: emptyMap()),
                    "help" to parsedParams.help,
                    "metricType" to (parsedParams.metricType ?: "GAUGE")
                )
            }
        }
    }

}

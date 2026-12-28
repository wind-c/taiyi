package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.fasterxml.jackson.databind.ObjectMapper
import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.apache.camel.component.es.ElasticsearchComponent

class ElasticsearchConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.ELASTICSEARCH

    private data class ParsedParams(
        val clusterName: String,
        val indexName: String,
        val operation: String?,
        val documentId: String?,
        val hostAddresses: String,
        val username: String?,
        val password: String?,
        val enableSSL: Boolean?
    )

    private val parsedParams: ParsedParams by lazy {
        val clusterName = config.configParams["clusterName"] ?: throw IllegalArgumentException("配置缺失：clusterName参数未配置")
        val indexName = config.configParams["indexName"] ?: throw IllegalArgumentException("配置缺失：indexName参数未配置")
        val hostAddresses = config.configParams["hostAddresses"] ?: throw IllegalArgumentException("配置缺失：hostAddresses参数未配置")

        ParsedParams(
            clusterName = clusterName,
            indexName = indexName,
            operation = config.configParams["operation"],
            documentId = config.configParams["documentId"],
            hostAddresses = hostAddresses,
            username = config.configParams["username"],
            password = config.configParams["password"],
            enableSSL = config.configParams["enableSSL"]?.toBoolean()
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("elasticsearch://${parsedParams.clusterName}")
        parsedParams.operation?.let { uriBuilder.append("?operation=$it") }
        parsedParams.documentId?.let { uriBuilder.append("&documentId=$it") }
        parsedParams.enableSSL?.let { uriBuilder.append("&enableSSL=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return parsedParams.clusterName
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val elasticsearchComponent = ElasticsearchComponent()
            elasticsearchComponent.setHostAddresses(parsedParams.hostAddresses)
            parsedParams.username?.let { elasticsearchComponent.setUser(it) }
            parsedParams.password?.let { elasticsearchComponent.setPassword(it) }
            parsedParams.enableSSL?.let { elasticsearchComponent.setEnableSSL(it) }

            camelContext.registry.bind(toDataSourceRef(), elasticsearchComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return mapOf("query" to mapOf("match_all" to emptyMap<Any, Any>()))
    }

    override fun transformMessage(message: Any): Any {
        val operation = parsedParams.operation?.uppercase()

        return when (operation) {
            "INDEX", "UPDATE" -> {
                when (message) {
                    is Map<*, *> -> message
                    is String -> {
                        // 尝试解析为 JSON
                        try {
                            ObjectMapper().readValue(message, Map::class.java)
                        } catch (e: Exception) {
                            mapOf("message" to message)
                        }
                    }

                    else -> mapOf("data" to message.toString())
                }
            }

            "SEARCH" -> {
                when (message) {
                    is Map<*, *> -> message
                    is String -> {
                        try {
                            ObjectMapper().readValue(message, Map::class.java)
                        } catch (e: Exception) {
                            mapOf("query" to mapOf("match_all" to emptyMap<Any, Any>()))
                        }
                    }

                    else -> mapOf("query" to mapOf("match_all" to emptyMap<Any, Any>()))
                }
            }

            else -> message
        }
    }

}

package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.mongodb.client.MongoClients
import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.bson.Document
import kotlin.collections.get

class MongoDBConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.MONGODB

    private data class ParsedParams(
        val connectionUri: String,
        val database: String,
        val collection: String,
        val operation: String?,
        val username: String?,
        val password: String?
    )

    private val parsedParams: ParsedParams by lazy {
        val connectionUri = config.configParams["connectionUri"] ?: throw IllegalArgumentException("配置缺失：connectionUri参数未配置")
        val database = config.configParams["database"] ?: throw IllegalArgumentException("配置缺失：database参数未配置")
        val collection = config.configParams["collection"] ?: throw IllegalArgumentException("配置缺失：collection参数未配置")

        ParsedParams(
            connectionUri = connectionUri,
            database = database,
            collection = collection,
            operation = config.configParams["operation"],
            username = config.configParams["username"],
            password = config.configParams["password"]
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("mongodb:${parsedParams.database}?collection=${parsedParams.collection}")
        parsedParams.operation?.let { uriBuilder.append("&operation=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return parsedParams.database
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val mongoClient = MongoClients.create(parsedParams.connectionUri)
            camelContext.registry.bind(toDataSourceRef(), mongoClient)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "{\"test\": \"mongodb-test\"}"
    }

    override fun transformMessage(message: Any): Any {
        val operation = parsedParams.operation?.uppercase()

        return when {
            // INSERT 操作 - 转换为 Document
            operation == "INSERT" -> {
                when (message) {
                    is Map<*, *> -> {
                        // 使用 Camel 类型转换器
                        camelContext.getTypeConverter().mandatoryConvertTo(Document::class.java, message)
                    }

                    is List<*> -> {
                        // 批量插入
                        message.map { item ->
                            when (item) {
                                is Map<*, *> -> camelContext.getTypeConverter()
                                    .mandatoryConvertTo(Document::class.java, item)

                                else -> Document(mapOf("data" to item))
                            }
                        }
                    }

                    else -> Document(mapOf("data" to message))
                }
            }

            // UPDATE 操作 - 转换查询和更新文档
            operation == "UPDATE" -> {
                when (message) {
                    is Map<*, *> -> {
                        val updateDoc =
                            camelContext.getTypeConverter().mandatoryConvertTo(Document::class.java, message)
                        mapOf(
                            "query" to Document(mapOf("_id" to message["_id"])),
                            "update" to Document(mapOf("\$set" to updateDoc))
                        )
                    }

                    else -> message
                }
            }

            // FIND 操作 - 转换查询条件
            operation == "FIND" -> {
                when (message) {
                    is Map<*, *> -> camelContext.getTypeConverter()
                        .mandatoryConvertTo(Document::class.java, message)

                    else -> Document()
                }
            }

            // AGGREGATE 操作 - 转换管道
            operation == "AGGREGATE" -> {
                when (message) {
                    is List<*> -> {
                        message.map { pipeline ->
                            when (pipeline) {
                                is Map<*, *> -> camelContext.getTypeConverter()
                                    .mandatoryConvertTo(Document::class.java, pipeline)

                                else -> pipeline
                            }
                        }
                    }

                    else -> listOf(
                        camelContext.getTypeConverter().mandatoryConvertTo(Document::class.java, message)
                    )
                }
            }

            else -> message
        }
    }

}

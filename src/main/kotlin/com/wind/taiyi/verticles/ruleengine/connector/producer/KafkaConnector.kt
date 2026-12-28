package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.testKafkaTopicMetadata
import io.vertx.core.json.JsonObject
import org.apache.camel.CamelContext
import org.apache.camel.component.kafka.KafkaComponent
import org.apache.camel.component.kafka.KafkaConstants
import org.apache.camel.component.kafka.KafkaEndpoint
import org.apache.kafka.clients.admin.AdminClientConfig
import org.bson.Document

class KafkaConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.KAFKA_PRODUCER

    private data class ParsedParams(
        val brokers: String,
        val topic: String,
        val propertiesRef: String,
        val partitionKey: String?,
        val partitionId: String?,
        val acks: String?,
        val batchSize: String?,
        val lingerMs: String?,
        val retries: String?,
        val compressionType: String?
    )

    private val parsedParams: ParsedParams by lazy {
        val brokers = config.configParams["brokers"] ?: throw IllegalArgumentException("配置缺失：brokers参数未配置")
        val topic = config.configParams["topic"] ?: throw IllegalArgumentException("配置缺失：topic参数未配置")
        val propertiesRef = config.configParams["propertiesRef"] ?: throw IllegalArgumentException("配置缺失：propertiesRef参数未配置")

        ParsedParams(
            brokers = brokers,
            topic = topic,
            propertiesRef = propertiesRef,
            partitionKey = config.configParams["partitionKey"],
            partitionId = config.configParams["partitionId"],
            acks = config.configParams["acks"],
            batchSize = config.configParams["batchSize"],
            lingerMs = config.configParams["lingerMs"],
            retries = config.configParams["retries"],
            compressionType = config.configParams["compressionType"]
        )
    }

    private val endpointUri: String by lazy {
        // Camel 4.x Kafka component: brokers 参数直接放在 URI 中
        val uriBuilder = StringBuilder("kafka:${parsedParams.topic}?brokers=${parsedParams.brokers}")
        parsedParams.partitionId?.let { uriBuilder.append("&partitionKey=$it") }
        parsedParams.acks?.let { uriBuilder.append("&requestRequiredAcks=$it") }
        parsedParams.batchSize?.let { uriBuilder.append("&producerBatchSize=$it") }
        parsedParams.lingerMs?.let { uriBuilder.append("&lingerMs=$it") }
        parsedParams.retries?.let { uriBuilder.append("&retries=$it") }
        parsedParams.compressionType?.let { uriBuilder.append("&compressionCodec=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    // 修正：不需要注册组件，而是引用已存在的组件
    override fun toDataSourceRef(): String {
        return parsedParams.propertiesRef
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val kafkaComponent = KafkaComponent(camelContext)
            kafkaComponent.configuration.brokers = parsedParams.brokers

            camelContext.registry.bind(toDataSourceRef(), kafkaComponent)
        }
    }

    override fun testConnection() = testKafkaTopicMetadata {
        val endpoint = camelContext.getEndpoint(endpointUri, KafkaEndpoint::class.java)
        val configuration = endpoint.configuration
        val properties = configuration.createProducerProperties()
        endpoint.updateClassProperties(properties)
        val settings = properties.entries.associate { (name, value) -> name.toString() to value }.toMutableMap()
        endpoint.kafkaClientFactory.getBrokers(configuration)?.let { brokers ->
            settings[AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG] = brokers
        }
        configuration.topic to settings
    }

    override fun buildHeaders(message: Any): Map<String, Any> {
        val key = (message as? Map<*, *>)?.get("key") ?: parsedParams.partitionKey
        return key?.let { mapOf(KafkaConstants.KEY to it.toString()) } ?: emptyMap()
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            is Map<*, *> -> {
                val value = message["value"] ?: message.filterKeys { it != "key" }
                when (value) {
                    is Map<*, *> -> JsonObject(value as Map<String, Any?>).encode()
                    else -> value.toString()
                }
            }
            is ByteArray -> message
            is Document -> message.toJson()
            is JsonObject -> message.encode()
            else -> message.toString()
        }
    }

}

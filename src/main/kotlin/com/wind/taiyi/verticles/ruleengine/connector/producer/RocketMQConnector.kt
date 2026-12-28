package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.apache.camel.component.rocketmq.RocketMQComponent

class RocketMQConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.ROCKETMQ

    private data class ParsedParams(
        val topic: String,
        val namesrvAddr: String,
        val producerGroup: String?,
        val consumerGroup: String?,
        val sendTag: String?,
        val subscribeTags: String?,
        val accessKey: String?,
        val secretKey: String?
    )

    private val parsedParams: ParsedParams by lazy {
        val topic = config.configParams["topic"] ?: throw IllegalArgumentException("配置缺失：topic参数未配置")
        val namesrvAddr = config.configParams["namesrvAddr"] ?: throw IllegalArgumentException("配置缺失：namesrvAddr参数未配置")

        ParsedParams(
            topic = topic,
            namesrvAddr = namesrvAddr,
            producerGroup = config.configParams["producerGroup"],
            consumerGroup = config.configParams["consumerGroup"],
            sendTag = config.configParams["sendTag"],
            subscribeTags = config.configParams["subscribeTags"],
            accessKey = config.configParams["accessKey"],
            secretKey = config.configParams["secretKey"]
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("rocketmq:${parsedParams.topic}?namesrvAddr=${parsedParams.namesrvAddr}")
        parsedParams.producerGroup?.let { uriBuilder.append("&producerGroup=$it") }
        parsedParams.consumerGroup?.let { uriBuilder.append("&consumerGroup=$it") }
        parsedParams.sendTag?.let { uriBuilder.append("&sendTag=$it") }
        parsedParams.subscribeTags?.let { uriBuilder.append("&subscribeTags=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return "rocketmq-${parsedParams.topic}"
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val rocketMQComponent = RocketMQComponent()
            rocketMQComponent.setNamesrvAddr(parsedParams.namesrvAddr)
            parsedParams.accessKey?.let { rocketMQComponent.setAccessKey(it) }
            parsedParams.secretKey?.let { rocketMQComponent.setSecretKey(it) }

            camelContext.registry.bind(toDataSourceRef(), rocketMQComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "rocketmq-test-message-${System.currentTimeMillis()}"
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            is String -> message
            is ByteArray -> String(message)
            else -> message.toString()
        }
    }

}

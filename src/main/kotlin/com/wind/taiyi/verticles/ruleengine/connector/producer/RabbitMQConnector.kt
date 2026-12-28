package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory
import org.apache.camel.component.springrabbit.SpringRabbitMQComponent

class RabbitMQConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.RABBITMQ

    private data class ParsedParams(
        val exchangeName: String,
        val routingKey: String?,
        val queueName: String?,
        val hostname: String,
        val portNumber: Int,
        val username: String?,
        val password: String?,
        val autoDeclare: Boolean?
    )

    private val parsedParams: ParsedParams by lazy {
        val exchangeName = config.configParams["exchangeName"] ?: throw IllegalArgumentException("配置缺失：exchangeName参数未配置")
        val hostname = config.configParams["hostname"] ?: throw IllegalArgumentException("配置缺失：hostname参数未配置")
        val portNumber = config.configParams["portNumber"] ?: throw IllegalArgumentException("配置缺失：portNumber参数未配置")

        ParsedParams(
            exchangeName = exchangeName,
            routingKey = config.configParams["routingKey"],
            queueName = config.configParams["queueName"],
            hostname = hostname,
            portNumber = portNumber.toInt(),
            username = config.configParams["username"],
            password = config.configParams["password"],
            autoDeclare = config.configParams["autoDeclare"]?.toBoolean()
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("spring-rabbitmq:${parsedParams.exchangeName}?")  // 添加 ?
        parsedParams.routingKey?.let { uriBuilder.append("&routingKey=$it") }
        parsedParams.queueName?.let { uriBuilder.append("&queue=$it") }
        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return  endpointUri
    }

    override fun toDataSourceRef(): String {
        return "rabbitmq-${parsedParams.exchangeName}"
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName("rabbitmqConnectionFactory") == null) {
            val connectionFactory = CachingConnectionFactory()
            connectionFactory.host = parsedParams.hostname
            connectionFactory.port = parsedParams.portNumber
            parsedParams.username?.let { connectionFactory.username = it }
            parsedParams.password?.let { connectionFactory.setPassword(it) }

            camelContext.registry.bind("rabbitmqConnectionFactory", connectionFactory)

            val rabbitMQComponent = SpringRabbitMQComponent()
            rabbitMQComponent.isAutoDeclare = parsedParams.autoDeclare ?: false
            rabbitMQComponent.setConnectionFactory(connectionFactory)  // 设置 ConnectionFactory
            camelContext.registry.bind("spring-rabbitmq", rabbitMQComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "rabbitmq-test-message-${System.currentTimeMillis()}"
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            is String -> message.toByteArray()
            is ByteArray -> message
            else -> message.toString().toByteArray()
        }
    }

    override fun cleanup() {
        try {
            camelContext.registry.lookupByName("rabbitmqConnectionFactory")?.let {
                camelContext.registry.unbind("rabbitmqConnectionFactory")
                (it as? CachingConnectionFactory)?.destroy()
            }

            camelContext.registry.lookupByName("spring-rabbitmq")?.let {
                camelContext.registry.unbind("spring-rabbitmq")
            }
        } catch (e: Exception) {
            println("Cleanup error: ${e.message}")
        }
    }

}

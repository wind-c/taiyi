package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.apache.camel.component.paho.PahoComponent
import org.eclipse.paho.client.mqttv3.MqttAsyncClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttException
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import java.util.UUID
import java.util.concurrent.TimeUnit

class MqttConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.MQTT_FORWARD

    private data class ParsedParams(
        val brokerUrl: String,
        val topic: String,
        val clientId: String,
        val username: String?,
        val password: String?,
        val qos: Int?,
        val retained: Boolean?,
        val keepAliveInterval: Int?,
        val automaticReconnect: Boolean?
    )

    private val parsedParams: ParsedParams by lazy {
        val brokerUrl = config.configParams["brokerUrl"] ?: throw IllegalArgumentException("配置缺失：brokerUrl参数未配置")
        val topic = config.configParams["topic"] ?: throw IllegalArgumentException("配置缺失：topic参数未配置")
        val clientId = config.configParams["clientId"] ?: throw IllegalArgumentException("配置缺失：clientId参数未配置")

        ParsedParams(
            brokerUrl = brokerUrl,
            topic = topic,
            clientId = clientId,
            username = config.configParams["username"],
            password = config.configParams["password"],
            qos = config.configParams["qos"]?.toIntOrNull(),
            retained = config.configParams["retained"]?.toBoolean(),
            keepAliveInterval = config.configParams["keepAliveInterval"]?.toIntOrNull(),
            automaticReconnect = config.configParams["automaticReconnect"]?.toBoolean()
        )
    }

    private val endpointUri: String by lazy {
        val uriBuilder = StringBuilder("paho:${parsedParams.topic}?brokerUrl=${parsedParams.brokerUrl}&clientId=${parsedParams.clientId}")
        // MQTT核心参数
        parsedParams.qos?.let { uriBuilder.append("&qos=$it") }
        parsedParams.retained?.let { uriBuilder.append("&retained=$it") }
        parsedParams.keepAliveInterval?.let { uriBuilder.append("&keepAliveInterval=$it") }
        parsedParams.automaticReconnect?.let { uriBuilder.append("&automaticReconnect=$it") }
        parsedParams.username?.let { uriBuilder.append("&userName=$it") }
        parsedParams.password?.let { uriBuilder.append("&password=$it") }

        uriBuilder.toString()
    }

    override fun getCamelEndpointUri(): String {
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return parsedParams.brokerUrl
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val pahoComponent = PahoComponent(camelContext)
            // 配置基本属性
            pahoComponent.configuration.brokerUrl = parsedParams.brokerUrl
            parsedParams.username?.let { pahoComponent.configuration.userName = it }
            parsedParams.password?.let { pahoComponent.configuration.password = it }

            camelContext.registry.bind(toDataSourceRef(), pahoComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        val started = System.nanoTime()
        return try {
            val params = parsedParams
            val probeId = "probe${UUID.randomUUID().toString().replace("-", "").take(18)}"
            val options = MqttConnectOptions().apply {
                isCleanSession = true
                isAutomaticReconnect = false
                connectionTimeout = 3
                params.username?.let { userName = it }
                params.password?.let { password = it.toCharArray() }
            }
            MqttAsyncClient(params.brokerUrl, probeId, MemoryPersistence()).use { client ->
                try {
                    client.connect(options).waitForCompletion(5_000)
                } finally {
                    // A timed-out CONNECT can still own a socket. Tear it down before closing the client.
                    client.disconnectForcibly(0, 1_000, client.isConnected)
                }
            }
            ConnectionTestResult(true, "MQTT broker accepted a temporary client connection",
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started))
        } catch (e: Exception) {
            val message = if (e is MqttException) "MQTT connection test failed (code ${e.reasonCode})"
            else "MQTT connection test failed. Check the broker URL and credentials."
            ConnectionTestResult(false, message, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started), e)
        }
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            is String -> message.toByteArray()
            is ByteArray -> message
            else -> message.toString().toByteArray()
        }
    }

}

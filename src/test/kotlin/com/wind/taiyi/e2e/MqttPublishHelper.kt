package com.wind.taiyi.e2e

import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttClient
import io.vertx.mqtt.MqttClientOptions

/**
 * MQTT客户端发布辅助
 */
object MqttPublishHelper {

    fun createClient(vertx: Vertx, clientId: String): MqttClient {
        val options = MqttClientOptions().apply {
            setClientId(clientId)
        }
        return MqttClient.create(vertx, options)
    }

    suspend fun connect(
        vertx: Vertx,
        clientId: String,
        port: Int = E2eTestConfig.MQTT_TCP_PORT,
        host: String = E2eTestConfig.MQTT_HOST
    ): MqttClient {
        val client = createClient(vertx, clientId)
        client.connect(port, host).coAwait()
        return client
    }

    suspend fun publish(
        client: MqttClient,
        topic: String,
        payload: String,
        qos: MqttQoS = MqttQoS.AT_LEAST_ONCE,
        retain: Boolean = false
    ) {
        client.publish(
            topic,
            Buffer.buffer(payload),
            qos,
            false,
            retain
        ).coAwait()
    }

    suspend fun disconnect(client: MqttClient) {
        runCatching { client.disconnect().coAwait() }
    }

    /**
     * 一次性连接+发布+断开
     */
    suspend fun connectPublishDisconnect(
        vertx: Vertx,
        clientId: String,
        topic: String,
        payload: String,
        qos: MqttQoS = MqttQoS.AT_LEAST_ONCE
    ) {
        val client = connect(vertx, clientId)
        try {
            publish(client, topic, payload, qos)
        } finally {
            disconnect(client)
        }
    }
}

package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import io.netty.handler.codec.mqtt.MqttConnectReturnCode
import io.vertx.core.Vertx
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.camel.impl.DefaultCamelContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.util.concurrent.atomic.AtomicInteger

class MqttConnectorTest {
    @ParameterizedTest
    @CsvSource("probe-password, true", "wrong-password, false")
    @Timeout(15)
    fun `connection test reports broker authentication and does not publish`(password: String, accepted: Boolean): Unit = runBlocking {
        val vertx = Vertx.vertx()
        val camel = DefaultCamelContext()
        val connected = CompletableDeferred<MqttEndpoint>()
        val closed = CompletableDeferred<Unit>()
        val publications = AtomicInteger()
        val businessClientId = "production-forwarder"

        try {
            val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
                .endpointHandler { endpoint ->
                    connected.complete(endpoint)
                    val auth = endpoint.auth()
                    if (auth?.username == "probe-user" && auth.password == "probe-password") {
                        endpoint.closeHandler { closed.complete(Unit) }
                        endpoint.publishAutoAck(true).publishHandler { publications.incrementAndGet() }
                        endpoint.accept(false)
                    } else {
                        endpoint.reject(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD)
                    }
                }.listen().coAwait()
            val connector = MqttConnector(ConnectorConfig("forwarder", "Forwarder", ConnectorType.MQTT_FORWARD, mapOf(
                "brokerUrl" to "tcp://127.0.0.1:${server.actualPort()}",
                "topic" to "business/updates",
                "clientId" to businessClientId,
                "username" to "probe-user",
                "password" to password,
                "qos" to "1",
                "retained" to "true"
            )), camel)

            val result = connector.testConnection()

            assertEquals(accepted, result.success, result.message)
            val endpoint = withTimeout(5_000) { connected.await() }
            assertEquals(0, publications.get(), "A connection test must not publish to the retained business topic")
            assertNotEquals(businessClientId, endpoint.clientIdentifier())
            assertTrue(endpoint.isCleanSession)
            if (accepted) withTimeout(5_000) { closed.await() }
        } finally {
            try {
                camel.stop()
            } finally {
                vertx.close().coAwait()
            }
        }
    }
}

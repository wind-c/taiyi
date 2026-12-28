package com.wind.taiyi.verticles.transport.handler.publish

import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.utils.NoOpRateLimiter
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.Vertx
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.codes.MqttPubAckReasonCode
import io.vertx.mqtt.messages.codes.MqttPubRecReasonCode
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class PublishAuthHandlerTest {

    private val config = MqttServerConfig.fromJson(
        JsonObject().put("checkAuthorization", true)
    )

    @Test
    fun `denied QoS0 publish terminates chain and closes without PUBACK`() = runBlocking {
        val authManager = mockk<AuthManager>()
        val vertx = Vertx.vertx()
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        every { endpoint.clientIdentifier() } returns "client-1"
        every { endpoint.protocolVersion() } returns 5
        every { endpoint.connectProperties() } returns MqttProperties()
        every { endpoint.will() } returns null
        val client = MqttClient(endpoint, vertx, NoOpRateLimiter())
        val message = TestPublishMessage(topic = "sensitive/topic")
        val context: ChainContext<MqttPublishMessage> = ChainContext(client, message)
        var nextCalls = 0

        coEvery { authManager.checkPublishPermission("client-1", "sensitive/topic") } returns false

        try {
            PublishAuthHandler(authManager, config).handle(context) { nextCalls++ }

            assertTrue(context.isTerminated())
            assertEquals(0, nextCalls)
            verify(exactly = 1) { endpoint.close() }
            verify(exactly = 0) { endpoint.publishAcknowledge(any(), any(), any()) }
        } finally {
            client.closeResources()
            vertx.close().coAwait()
        }
    }

    @Test
    fun `alias-only publish authorizes against resolved actual topic`() = runBlocking {
        val authManager = mockk<AuthManager>()
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        val client = mockk<MqttClient>()
        val message = TestPublishMessage(topic = "")
        val context: ChainContext<MqttPublishMessage> = ChainContext(client, message)
        context.setAttribute("actualTopic", "resolved/topic")
        var nextCalls = 0

        every { client.clientId } returns "client-2"
        every { client.endpoint } returns endpoint
        every { client.refreshLastAccessTime() } returns Unit
        coEvery { authManager.checkPublishPermission("client-2", "resolved/topic") } returns true

        PublishAuthHandler(authManager, config).handle(context) { nextCalls++ }

        assertFalse(context.isTerminated())
        assertEquals(1, nextCalls)
        coVerify(exactly = 1) {
            authManager.checkPublishPermission("client-2", "resolved/topic")
        }
        verify(exactly = 0) { endpoint.publishAcknowledge(any(), any(), any()) }
    }

    @Test
    fun `MQTT5 denied QoS2 sends PUBREC not PUBACK`() = runBlocking {
        val authManager = mockk<AuthManager>()
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        val client = mockk<MqttClient>(relaxed = true)
        val context: ChainContext<MqttPublishMessage> = ChainContext(client, TestPublishMessage("restricted", MqttQoS.EXACTLY_ONCE))
        every { client.clientId } returns "denied"
        every { client.endpoint } returns endpoint
        every { client.protocolVersion } returns 5
        coEvery { authManager.checkPublishPermission("denied", "restricted") } returns false

        PublishAuthHandler(authManager, config).handle(context) { error("Rejected publish continued") }

        assertTrue(context.isTerminated())
        verify { endpoint.publishReceived(1, MqttPubRecReasonCode.NOT_AUTHORIZED, null) }
        verify(exactly = 0) { endpoint.publishAcknowledge(any(), any(), any()) }
    }

    @Test
    fun `space is a legal nonempty topic for authorization`() = runBlocking {
        val authManager = mockk<AuthManager>()
        val client = mockk<MqttClient>(relaxed = true)
        val context: ChainContext<MqttPublishMessage> = ChainContext(client, TestPublishMessage(" "))
        every { client.clientId } returns "spaces"
        coEvery { authManager.checkPublishPermission("spaces", " ") } returns true
        var continued = false

        PublishAuthHandler(authManager, config).handle(context) { continued = true }

        assertFalse(context.isTerminated())
        assertTrue(continued)
    }

    private class TestPublishMessage(private val topic: String, private val qos: MqttQoS = MqttQoS.AT_MOST_ONCE) : MqttPublishMessage {
        override fun messageId(): Int = 1
        override fun qosLevel(): MqttQoS = qos
        override fun isDup(): Boolean = false
        override fun isRetain(): Boolean = false
        override fun topicName(): String = topic
        override fun payload(): Buffer = Buffer.buffer("payload")
        override fun ack() = Unit
        override fun properties(): MqttProperties = MqttProperties()
    }
}

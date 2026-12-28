package com.wind.taiyi.verticles.transport

import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.verticles.transport.handler.connect.ConnectAuthHandler
import com.wind.taiyi.verticles.transport.handler.connect.ConnectMessage
import com.wind.taiyi.verticles.transport.handler.publish.PublishAuthHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeAuthHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeChainContext
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UnsubscribeAuthHandler
import io.mockk.coEvery
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttConnectReturnCode
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import io.vertx.mqtt.messages.codes.MqttPubAckReasonCode
import io.vertx.mqtt.messages.codes.MqttPubRecReasonCode
import io.vertx.mqtt.messages.codes.MqttSubAckReasonCode
import io.vertx.mqtt.messages.codes.MqttUnsubAckReasonCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource

class AuthOverloadProtocolTest {
    private val config = MqttServerConfig.fromJson(JsonObject()
        .put("allowAnonymous", false).put("checkAuthorization", true))

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `overloaded CONNECT rejects temporarily without continuing the chain`(protocol: Int) = runBlocking {
        val fixture = Fixture(protocol)
        val expected = if (protocol == 5) MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE_5
            else MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE
        every { fixture.auth.checkClientId("client", protocol) } returns
            (true to MqttConnectReturnCode.CONNECTION_ACCEPTED)
        every { fixture.auth.getServerUnavailableCode(protocol) } returns expected
        coEvery { fixture.auth.authenticateUser(fixture.endpoint) } throws BlockingTaskRejectedException()
        val context = ChainContext<ConnectMessage>(null, ConnectMessage(fixture.endpoint))
        var continued = false

        ConnectAuthHandler(fixture.auth, config).handle(context) { continued = true }

        assertTrue(context.isTerminated())
        assertTrue(context.message.rejected)
        assertFalse(continued)
        verify(exactly = 1) { fixture.endpoint.reject(expected) }
        verify(exactly = 0) { fixture.endpoint.accept(any<Boolean>()) }
    }

    @ParameterizedTest
    @ValueSource(strings = ["invalidClientId", "authenticationDenied"])
    fun `CONNECT rejection records ownership of its CONNACK`(reason: String) = runBlocking {
        val fixture = Fixture(5)
        val code = if (reason == "invalidClientId") {
            MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID
        } else {
            MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5
        }
        every { fixture.auth.checkClientId("client", 5) } returns
            ((reason != "invalidClientId") to code)
        coEvery { fixture.auth.authenticateUser(fixture.endpoint) } returns (false to code)
        val context = ChainContext<ConnectMessage>(null, ConnectMessage(fixture.endpoint))
        var continued = false

        ConnectAuthHandler(fixture.auth, config).handle(context) { continued = true }

        assertTrue(context.isTerminated())
        assertTrue(context.message.rejected)
        assertFalse(continued)
        verify(exactly = 1) { fixture.endpoint.reject(code) }
    }

    @ParameterizedTest
    @CsvSource("4,0", "4,1", "4,2", "5,0", "5,1", "5,2")
    fun `overloaded PUBLISH uses quota acknowledgement where supported`(protocol: Int, qos: Int) = runBlocking {
        val fixture = Fixture(protocol)
        val message = publish(qos)
        val context = ChainContext(fixture.client, message)
        coEvery { fixture.auth.checkPublishPermission("client", "sensor/value") } throws BlockingTaskRejectedException()
        var continued = false

        PublishAuthHandler(fixture.auth, config).handle(context) { continued = true }

        assertTrue(context.isTerminated())
        assertFalse(continued)
        when {
            protocol == 5 && qos == 1 -> {
                verify(exactly = 1) { fixture.endpoint.publishAcknowledge(7, MqttPubAckReasonCode.QUOTA_EXCEEDED, null) }
                verify(exactly = 0) { fixture.endpoint.publishReceived(any(), any(), any()) }
                verify(exactly = 0) { fixture.client.closeEndpoint() }
            }
            protocol == 5 && qos == 2 -> {
                verify(exactly = 1) { fixture.endpoint.publishReceived(7, MqttPubRecReasonCode.QUOTA_EXCEEDED, null) }
                verify(exactly = 0) { fixture.endpoint.publishAcknowledge(any(), any(), any()) }
                verify(exactly = 0) { fixture.client.closeEndpoint() }
            }
            else -> {
                verify(exactly = 1) { fixture.client.closeEndpoint() }
                verify(exactly = 0) { fixture.endpoint.publishAcknowledge(any(), any(), any()) }
                verify(exactly = 0) { fixture.endpoint.publishReceived(any(), any(), any()) }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `overloaded SUBSCRIBE rejects each filter without saving subscriptions`(protocol: Int) = runBlocking {
        val fixture = Fixture(protocol)
        coEvery { fixture.auth.checkSubscribePermission("client", any()) } throws BlockingTaskRejectedException()
        val context = SubscribeChainContext(fixture.client, subscribe("sensor/#", "other/#"))
        var continued = false

        SubscribeAuthHandler(fixture.auth, config).handle(context) { continued = true }

        assertTrue(context.isTerminated())
        assertFalse(continued)
        assertTrue(context.validSubscriptions.isEmpty())
        assertEquals(listOf(MqttQoS.FAILURE, MqttQoS.FAILURE), context.subAckQosList)
        assertEquals(listOf(MqttSubAckReasonCode.QUOTA_EXCEEDED, MqttSubAckReasonCode.QUOTA_EXCEEDED), context.subAckReasonCodes)
        if (protocol == 5) {
            verify(exactly = 1) { fixture.endpoint.subscribeAcknowledge(8, context.subAckReasonCodes, any()) }
            verify(exactly = 0) { fixture.endpoint.subscribeAcknowledge(any(), any<List<MqttQoS>>()) }
        } else {
            verify(exactly = 1) { fixture.endpoint.subscribeAcknowledge(8, listOf(MqttQoS.FAILURE, MqttQoS.FAILURE)) }
            verify(exactly = 0) { fixture.endpoint.subscribeAcknowledge(any(), any(), any()) }
        }
    }

    @Test
    fun `a temporary failure on one subscription does not discard an allowed filter`() = runBlocking {
        val fixture = Fixture(5)
        coEvery { fixture.auth.checkSubscribePermission("client", "sensor/#") } throws BlockingTaskRejectedException()
        coEvery { fixture.auth.checkSubscribePermission("client", "public/#") } returns true
        val context = SubscribeChainContext(fixture.client, subscribe("sensor/#", "public/#"))
        var continued = false

        SubscribeAuthHandler(fixture.auth, config).handle(context) { continued = true }

        assertFalse(context.isTerminated())
        assertTrue(continued)
        assertEquals(listOf("public/#"), context.validSubscriptions.map { it.topicName() })
        assertEquals(listOf(MqttQoS.FAILURE, MqttQoS.AT_LEAST_ONCE), context.subAckQosList)
        assertEquals(MqttSubAckReasonCode.QUOTA_EXCEEDED, context.subAckReasonCodes.first())
        verify(exactly = 0) { fixture.endpoint.subscribeAcknowledge(any(), any(), any()) }
    }

    @ParameterizedTest
    @CsvSource("4,1", "4,2", "5,1", "5,2")
    fun `overloaded UNSUBSCRIBE rejects the whole request without removing filters`(protocol: Int, count: Int) = runBlocking {
        val fixture = Fixture(protocol)
        val filters = listOf("sensor/#", "other/#").take(count)
        coEvery { fixture.auth.checkSubscribePermission("client", any()) } throws BlockingTaskRejectedException()
        val context = ChainContext(fixture.client, unsubscribe(*filters.toTypedArray()))
        var continued = false

        UnsubscribeAuthHandler(fixture.auth, config).handle(context) { continued = true }

        assertTrue(context.isTerminated())
        assertFalse(continued)
        assertNull(context.getAttribute<Set<String>>("validTopics"))
        verify(exactly = 0) { fixture.client.removeSubscription(any()) }
        verify(exactly = 0) { fixture.endpoint.unsubscribeAcknowledge(9) }
        if (protocol == 5) {
            verify(exactly = 1) {
                fixture.endpoint.unsubscribeAcknowledge(9, List(count) { MqttUnsubAckReasonCode.IMPLEMENTATION_SPECIFIC_ERROR }, null)
            }
            verify(exactly = 0) { fixture.client.closeEndpoint() }
        } else {
            verify(exactly = 1) { fixture.client.closeEndpoint() }
            verify(exactly = 0) { fixture.endpoint.unsubscribeAcknowledge(any(), any(), any()) }
        }
    }

    @Test
    fun `a mixed UNSUBSCRIBE overload rejects previously allowed filters before removal`() = runBlocking {
        val fixture = Fixture(5)
        coEvery { fixture.auth.checkSubscribePermission("client", "public/#") } returns true
        coEvery { fixture.auth.checkSubscribePermission("client", "sensor/#") } throws BlockingTaskRejectedException()
        val context = ChainContext(fixture.client, unsubscribe("public/#", "sensor/#"))
        var continued = false

        UnsubscribeAuthHandler(fixture.auth, config).handle(context) { continued = true }

        assertTrue(context.isTerminated())
        assertFalse(continued)
        assertNull(context.getAttribute<Set<String>>("validTopics"))
        verify(exactly = 0) { fixture.client.removeSubscription(any()) }
        verify(exactly = 1) {
            fixture.endpoint.unsubscribeAcknowledge(9, List(2) { MqttUnsubAckReasonCode.IMPLEMENTATION_SPECIFIC_ERROR }, null)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["connect", "publish", "subscribe", "unsubscribe"])
    fun `authentication handlers propagate cancellation without protocol success`(operation: String) = runBlocking {
        val fixture = Fixture(5)
        val cancelled = CancellationException("caller cancelled")
        val continued = java.util.concurrent.atomic.AtomicBoolean(false)
        every { fixture.auth.checkClientId("client", 5) } returns
            (true to MqttConnectReturnCode.CONNECTION_ACCEPTED)
        coEvery { fixture.auth.authenticateUser(fixture.endpoint) } throws cancelled
        coEvery { fixture.auth.checkPublishPermission("client", "sensor/value") } throws cancelled
        coEvery { fixture.auth.checkSubscribePermission("client", "sensor/#") } throws cancelled

        val failure = runCatching {
            when (operation) {
                "connect" -> ConnectAuthHandler(fixture.auth, config).handle(
                    ChainContext(null, ConnectMessage(fixture.endpoint))) { continued.set(true) }
                "publish" -> PublishAuthHandler(fixture.auth, config).handle(
                    ChainContext(fixture.client, publish(1))) { continued.set(true) }
                "subscribe" -> SubscribeAuthHandler(fixture.auth, config).handle(
                    SubscribeChainContext(fixture.client, subscribe("sensor/#"))) { continued.set(true) }
                "unsubscribe" -> UnsubscribeAuthHandler(fixture.auth, config).handle(
                    ChainContext(fixture.client, unsubscribe("sensor/#"))) { continued.set(true) }
                else -> error("Unknown operation: $operation")
            }
        }.exceptionOrNull()

        assertTrue(failure is CancellationException)
        assertFalse(continued.get())
        verify(exactly = 0) { fixture.endpoint.reject(any()) }
        verify(exactly = 0) { fixture.endpoint.publishAcknowledge(any(), any(), any()) }
        verify(exactly = 0) { fixture.endpoint.subscribeAcknowledge(any(), any(), any()) }
        verify(exactly = 0) { fixture.endpoint.unsubscribeAcknowledge(any()) }
        verify(exactly = 0) { fixture.endpoint.unsubscribeAcknowledge(any(), any(), any()) }
    }

    private fun publish(qos: Int): MqttPublishMessage = mockk<MqttPublishMessage>().also { message ->
        every { message.messageId() } returns 7
        every { message.qosLevel() } returns MqttQoS.valueOf(qos)
        every { message.topicName() } returns "sensor/value"
    }

    private fun subscribe(vararg filters: String): MqttSubscribeMessage = mockk<MqttSubscribeMessage>().also { message ->
        every { message.messageId() } returns 8
        every { message.topicSubscriptions() } returns filters.map { filter ->
            mockk<MqttTopicSubscription>().also { subscription ->
                every { subscription.topicName() } returns filter
                every { subscription.qualityOfService() } returns MqttQoS.AT_LEAST_ONCE
            }
        }
    }

    private fun unsubscribe(vararg filters: String): MqttUnsubscribeMessage = mockk<MqttUnsubscribeMessage>().also { message ->
        every { message.messageId() } returns 9
        every { message.topics() } returns filters.toList()
    }

    private class Fixture(protocol: Int) {
        val auth = mockk<AuthManager>()
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        val client = mockk<MqttClient>(relaxed = true)

        init {
            every { endpoint.clientIdentifier() } returns "client"
            every { endpoint.protocolVersion() } returns protocol
            every { client.clientId } returns "client"
            every { client.protocolVersion } returns protocol
            every { client.endpoint } returns endpoint
            every { client.session.subscriptionIds } returns mutableMapOf()
        }
    }
}

package com.wind.taiyi.verticles.transport

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.ClientEvent
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.verticles.transport.handler.connect.ClientCreateHandler
import com.wind.taiyi.verticles.transport.handler.connect.ConnectMessage
import io.mockk.mockk
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.Message
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttClientOptions
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.delay
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.util.UUID

class SessionConnectBarrierTest {
    @Test
    fun `CONNACK waits for session preparation and reports an absent session`() = withBroker {
        val request = CompletableDeferred<Message<String>>()
        vertx.eventBus().localConsumer<String>(EventBusAddress.MQTT_SESSION_PREPARE) {
            request.complete(it)
        }.completion().coAwait()
        start()
        val connecting = connect()
        val pending = withTimeout(5_000) { request.await() }
        assertNull(withTimeoutOrNull(150) { connecting.coAwait() }, "CONNACK must wait for the session service")
        completePreparation(pending, false)
        val connack = withTimeout(5_000) { connecting.coAwait() }
        assertFalse(connack.isSessionPresent, "Clean Session=false alone does not prove a stored session exists")
    }

    @Test
    fun `failed preparation rejects CONNECT and releases the pending client`() = withBroker {
        vertx.eventBus().localConsumer<String>(EventBusAddress.MQTT_SESSION_PREPARE) {
            pendingClient.complete(requireNotNull(manager.getClient(it.body())))
            it.fail(503, "session store unavailable")
        }.completion().coAwait()
        start()
        val connecting = connect()
        val result = runCatching { withTimeout(5_000) { connecting.coAwait() } }
        assertTrue(result.isFailure, "The broker must not accept a connection whose session could not be loaded")
        assertTrue(connecting.failed(), "A test deadline must not stand in for a rejected connection")
        assertEquals(0, manager.getActiveClientCount(), "Rejected connections must not remain in ClientManager")
        assertFalse(pendingClient.await().clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive ?: true)
    }

    @Test
    fun `TCP close during preparation releases the pending client before the service replies`() = withBroker {
        val request = CompletableDeferred<Message<String>>()
        vertx.eventBus().localConsumer<String>(EventBusAddress.MQTT_SESSION_PREPARE) {
            pendingClient.complete(requireNotNull(manager.getClient(it.body())))
            request.complete(it)
        }.completion().coAwait()
        start()
        val socket = openSocket()
        val clientId = "session-barrier"
        val connect = Buffer.buffer().appendByte(0x10).appendByte((12 + clientId.length).toByte())
            .appendShort(4).appendString("MQTT").appendByte(4).appendByte(0).appendShort(30)
            .appendShort(clientId.length.toShort()).appendString(clientId)
        socket.write(connect).coAwait()
        val pending = withTimeout(5_000) { request.await() }
        val original = pendingClient.await()
        socket.close().coAwait()
        withTimeout(1_000) {
            while (manager.getActiveClientCount() != 0) delay(10)
        }
        assertFalse(original.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive ?: true)
        completePreparation(pending, true)
    }

    @Test
    fun `session preparation timeout rejects CONNECT and releases its client`() = withBroker(timeoutMs = 150) {
        val request = CompletableDeferred<Message<String>>()
        vertx.eventBus().localConsumer<String>(EventBusAddress.MQTT_SESSION_PREPARE) {
            pendingClient.complete(requireNotNull(manager.getClient(it.body())))
            request.complete(it)
        }.completion().coAwait()
        start()
        val connecting = connect()
        val result = runCatching { withTimeout(5_000) { connecting.coAwait() } }
        assertTrue(result.isFailure)
        assertTrue(connecting.failed(), "A test deadline must not stand in for a rejected connection")
        assertEquals(0, manager.getActiveClientCount())
        assertFalse(pendingClient.await().clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive ?: true)
        completePreparation(request.await(), true) // A late reply cannot revive the rejected connection.
    }

    @Test
    fun `a superseded pending connection cannot remove or accept its replacement`() = withBroker {
        val requests = Channel<Message<String>>(2)
        vertx.eventBus().localConsumer<String>(EventBusAddress.MQTT_SESSION_PREPARE) {
            requests.trySend(it)
        }.completion().coAwait()
        start()
        val first = connect()
        val firstRequest = withTimeout(5_000) { requests.receive() }
        val original = requireNotNull(manager.getClient("session-barrier"))
        val second = connect()
        val secondRequest = withTimeout(5_000) { requests.receive() }
        val replacement = requireNotNull(manager.getClient("session-barrier"))
        assertNotSame(original, replacement)
        completePreparation(firstRequest, true)
        completePreparation(secondRequest, false)
        assertFalse(withTimeout(5_000) { second.coAwait() }.isSessionPresent)
        assertTrue(runCatching { withTimeout(5_000) { first.coAwait() } }.isFailure)
        assertTrue(first.failed(), "The superseded transport must actually close")
        assertEquals(1, manager.getActiveClientCount())
        assertSame(replacement, manager.getClient("session-barrier"))
        assertFalse(original.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isActive ?: true)
        requests.close()
    }

    @ParameterizedTest
    @CsvSource("4,false,true", "5,false,true", "4,true,false", "5,true,false")
    fun `CONNACK reflects restored session or completed clean start`(protocol: Int, clean: Boolean, present: Boolean) = withBroker {
        val address = EventBusAddress.MQTT_SESSION_PREPARE
        vertx.eventBus().localConsumer<String>(address) { completePreparation(it, present) }.completion().coAwait()
        start()
        assertEquals(present, withTimeout(5_000) { connect(clean, protocol).coAwait() }.isSessionPresent)
    }

    private fun withBroker(timeoutMs: Int = 5_000, test: suspend Broker.() -> Unit) = runBlocking {
        val previousManager = runCatching { Application.clientManager }.getOrNull()
        val previousMetrics = Application.metricsCollector
        val broker = Broker(timeoutMs)
        Application.clientManager = broker.manager
        Application.metricsCollector = null
        try {
            broker.test()
        } finally {
            broker.manager.getClients().forEach { it.cancelScope() }
            broker.scope.cancel()
            try {
                broker.vertx.close().coAwait()
            } finally {
                previousManager?.let { Application.clientManager = it }
                Application.metricsCollector = previousMetrics
            }
        }
    }

    private class Broker(timeoutMs: Int) {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + vertx.dispatcher())
        val config = MqttServerConfig.fromJson(JsonObject().put("connectionTimeout", timeoutMs))
        val manager = ClientManager(config)
        val pendingClient = CompletableDeferred<com.wind.taiyi.common.MqttClient>()
        private val storage = mockk<StorageManager>(relaxed = true)
        private val owned = mockk<OwnedSessionStorage>(relaxed = true)
        private val tree = SubscriptionTreeManager(storage)
        private val handler = ClientCreateHandler(vertx, AuthManager(storage), config, tree, clientManager = manager) { client, event ->
            if (event is ClientEvent.Disconnect || event == ClientEvent.Close) client.terminateOnce {
                client.closeEndpoint()
                client.awaitTransportClosed()
                manager.removeClient(client)
            }
        }
        private val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))

        fun completePreparation(message: Message<String>, present: Boolean) {
            manager.getClient(message.body())?.takeIf {
                it.connectionId == message.headers()["taiyi.connectionId"]
            }?.let { client ->
                if (client.sessionOwner == null) client.bindSessionOwner(SessionOwner(
                    client.clientId, UUID.randomUUID().toString(), 1, "barrier-broker", UUID.randomUUID(), client.connectionId
                ), owned)
            }
            message.reply(present)
        }

        suspend fun start() {
            server.endpointHandler { endpoint ->
                scope.launch {
                    handler.handle(ChainContext(null, ConnectMessage(endpoint))) {}
                }
            }.listen().coAwait()
        }

        fun connect(clean: Boolean = false, protocol: Int = 4) = io.vertx.mqtt.MqttClient.create(
            vertx, MqttClientOptions().setClientId("session-barrier").setCleanSession(clean).apply { version = protocol }
        ).connect(server.actualPort(), "127.0.0.1")

        suspend fun openSocket() = vertx.createNetClient().connect(server.actualPort(), "127.0.0.1").coAwait()
    }
}

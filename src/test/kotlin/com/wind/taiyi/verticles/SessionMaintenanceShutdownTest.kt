package com.wind.taiyi.verticles

import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.storage.ConnectedSession
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionConnectClaim
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionSnapshot
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttProperties
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class SessionMaintenanceShutdownTest {
    @ParameterizedTest
    @ValueSource(strings = ["begin", "activate"])
    fun `undeploy drains entered preparation and retains activated owner for CONNECT cleanup`(operation: String) = runBlocking {
        val vertx = Vertx.vertx()
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        every { endpoint.clientIdentifier() } returns "maintenance-client"
        every { endpoint.protocolVersion() } returns 4
        every { endpoint.isCleanSession } returns false
        every { endpoint.connectProperties() } returns MqttProperties()
        every { endpoint.will() } returns null
        val client = manager.createClient(endpoint, vertx)
        val storage = mockk<StorageManager>(relaxed = true)
        val owned = mockk<OwnedSessionStorage>(relaxed = true)
        val bootId = UUID.randomUUID()
        every { storage.ownedSessionStorage } returns owned
        every { storage.nodeBootId } returns bootId
        val claim = SessionConnectClaim("claim", client.connectRequest("node", bootId), null, Long.MAX_VALUE)
        val owner = SessionOwner(client.clientId, "session", 1, "node", bootId, client.connectionId)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val finished = AtomicBoolean(false)
        fun blockStorage() {
            entered.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS))
            finished.set(true)
        }
        every { owned.beginConnect(any()) } answers {
            if (operation == "begin") blockStorage()
            claim
        }
        every { owned.activate(claim) } answers {
            if (operation == "activate") blockStorage()
            ConnectedSession(true, SessionSnapshot(owner, true, emptyList()))
        }
        try {
            val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "node")).coAwait()
            val preparing = vertx.eventBus().request<Boolean>(
                EventBusAddress.MQTT_SESSION_PREPARE, client.clientId,
                DeliveryOptions().setSendTimeout(5_000).addHeader("taiyi.connectionId", client.connectionId)
            )
            withTimeout(5_000) { entered.await() }

            val undeploying = vertx.undeploy(deployment)

            assertNull(withTimeoutOrNull(150) { undeploying.coAwait(); true },
                "Undeploy must wait for the accepted physical storage operation")
            assertFalse(finished.get())
            release.countDown()
            withTimeout(5_000) { undeploying.coAwait() }
            assertTrue(finished.get())
            assertTrue(runCatching { preparing.coAwait() }.exceptionOrNull() is ReplyException)
            verify(exactly = 1) { owned.abandon(claim) }
            if (operation == "activate") {
                assertEquals(owner, client.sessionOwner, "CONNECT cleanup must be able to settle the activated owner")
            } else {
                assertNull(client.sessionOwner)
            }
            val rejected = runCatching {
                vertx.eventBus().request<Boolean>(EventBusAddress.MQTT_SESSION_PREPARE, client.clientId,
                    DeliveryOptions().setSendTimeout(1_000)).coAwait()
            }.exceptionOrNull()
            assertTrue(rejected is ReplyException)
            assertEquals(ReplyFailure.NO_HANDLERS, (rejected as ReplyException).failureType())
        } finally {
            release.countDown()
            client.cancelScope()
            vertx.close().coAwait()
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["mqtt.session.clear", "mqtt.session.load", "mqtt.session.save"])
    fun `retired legacy session addresses have no handlers`(address: String) = runBlocking {
        val vertx = Vertx.vertx()
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val storage = mockk<StorageManager>(relaxed = true)
        try {
            vertx.deployVerticle(SessionMaintainVerticle(manager, storage, "node")).coAwait()

            val failure = runCatching {
                vertx.eventBus().request<Boolean>(address, "client", DeliveryOptions().setSendTimeout(1_000)).coAwait()
            }.exceptionOrNull()

            assertTrue(failure is ReplyException)
            assertEquals(ReplyFailure.NO_HANDLERS, (failure as ReplyException).failureType())
        } finally {
            vertx.close().coAwait()
        }
    }
}

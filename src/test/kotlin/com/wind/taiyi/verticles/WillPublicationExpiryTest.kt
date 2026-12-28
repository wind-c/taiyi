package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.storage.SessionWillSpec
import com.wind.taiyi.storage.WillPublicationState
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import io.mockk.clearMocks
import io.mockk.every
import io.mockk.mockk
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttTopicSubscription
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList

class WillPublicationExpiryTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @ValueSource(longs = [3_000, 30_000])
    fun `reclaimed publication keeps its first publication expiry deadline`(ageMillis: Long) = runBlocking {
        val nodeId = "will-expiry"
        val previousCluster = Application.isCluster
        Application.isCluster = false
        withContext(Dispatchers.IO) { OwnedSessionTestStore(nodeId, directory) }.use { store ->
            val vertx = Vertx.vertx()
            val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
            val tree = SubscriptionTreeManager(store.storage)
            val deliveredIntervals = CopyOnWriteArrayList<Int>()
            val endpoint = mockk<MqttEndpoint>(relaxed = true)
            every { endpoint.clientIdentifier() } returns "will-expiry-subscriber"
            every { endpoint.protocolVersion() } returns 5
            every { endpoint.isConnected } returns true
            every { endpoint.connectProperties() } returns MqttProperties.NO_PROPERTIES
            every { endpoint.will() } returns null
            every { endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers {
                val properties = arg<MqttProperties>(6)
                deliveredIntervals += (properties.getProperty(2) as MqttProperties.IntegerProperty).value()
                Future.succeededFuture(0)
            }
            val subscriber = manager.createClient(endpoint, vertx)
            try {
                withContext(Dispatchers.IO) { store.activate(subscriber) }
                val subscription = mockk<MqttTopicSubscription>()
                every { subscription.topicName() } returns "will/expiry"
                every { subscription.qualityOfService() } returns MqttQoS.AT_MOST_ONCE
                every { subscription.subscriptionOption() } returns MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_MOST_ONCE)
                subscriber.addSubscription(subscription)
                tree.subscribe(requireNotNull(subscriber.sessionOwner), "will/expiry")
                val firstAttemptAt = System.currentTimeMillis() - ageMillis
                val connected = withContext(Dispatchers.IO) {
                    store.owned.activate(store.owned.beginConnect(SessionConnectRequest(
                        "will-expiry-publisher", nodeId, store.nodeBootId, UUID.randomUUID().toString(),
                        5, false, 60, SessionWillSpec(JsonPublishMessage(0, 0, false, false,
                            "will/expiry", byteArrayOf(1), JsonArray().add(JsonObject().put("id", 2).put("val", 10))))
                    ))).also {
                        store.owned.disconnect(it.owner, cause = SessionTerminationCause.CONNECTION_LOST)
                        store.owned.completeDisconnection(it.owner, firstAttemptAt)
                        store.owned.openMaintenance().use { maintenance ->
                            assertEquals(1, maintenance.claimDuePublications(firstAttemptAt, 64, 1, 1_000).items.size)
                        }
                    }
                }
                val willId = requireNotNull(connected.snapshot.willId)
                val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, store.storage, nodeId, null, tree)).coAwait()
                try {
                    withTimeout(10_000) {
                        while (withContext(Dispatchers.IO) {
                                store.owned.getWill(connected.owner, willId)?.publicationState
                            } != WillPublicationState.COMPLETED) delay(25)
                    }
                    if (ageMillis >= 10_000) {
                        assertTrue(deliveredIntervals.isEmpty(), "A publication expired during dispatcher downtime must not be forwarded")
                    } else {
                        assertEquals(1, deliveredIntervals.size)
                        assertTrue(deliveredIntervals.single() in 1..7,
                            "A recovered Will must carry remaining seconds, not a restarted interval: $deliveredIntervals")
                    }
                } finally {
                    vertx.undeploy(deployment).coAwait()
                }
            } finally {
                withContext(NonCancellable) {
                    subscriber.cancelScope()
                    subscriber.clientScope.coroutineContext.job.join()
                    vertx.close().coAwait()
                    clearMocks(endpoint)
                    Application.isCluster = previousCluster
                }
            }
        }
    }
}

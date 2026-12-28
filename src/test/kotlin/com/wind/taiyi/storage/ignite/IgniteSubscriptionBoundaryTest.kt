package com.wind.taiyi.storage.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.mockk.every
import io.mockk.mockk
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.impl.MqttTopicSubscriptionImpl
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.lang.IgniteFuture
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.UUID
import javax.cache.CacheException

class IgniteSubscriptionBoundaryTest {
    @Test
    fun `batch save exposes completed subscriptions before returning`() = withEnvironment {
        val fixture = fixture()
        val committed = mutableMapOf<String, SubscriptionRecord>()
        every { fixture.cache.putAll(any()) } answers { committed.putAll(firstArg<Map<String, SubscriptionRecord>>()) }
        every { fixture.cache.putAllAsync(any()) } answers {
            val accepted = firstArg<Map<String, SubscriptionRecord>>()
            mockk<IgniteFuture<Void>>().also { pending ->
                every { pending.get() } answers { committed.putAll(accepted); null }
            }
        }

        fixture.storage.batchAddSubscriptions("subscriber", listOf(subscription("sensor/#"), subscription("device/+")))

        assertEquals(setOf("subscriber:sensor/#", "subscriber:device/+"), committed.keys,
            "Submitting an async cache operation is insufficient to report a completed batch")
        assertEquals(setOf("sensor/#", "device/+"), committed.values.map { it.topicFilter }.toSet())
        assertEquals(setOf("subscription-boundary-node"), committed.values.map { it.nodeId }.toSet())
        assertEquals(setOf(1), committed.values.map { it.qos }.toSet())
    }

    @Test
    fun `remove exposes completed cache deletion before returning`() = withEnvironment {
        val fixture = fixture()
        val stored = SubscriptionRecord.from("subscriber", subscription("sensor/#"))
        val committed = mutableMapOf(stored.id to stored)
        every { fixture.cache.remove(any<String>()) } answers { committed.remove(firstArg<String>()) != null }
        every { fixture.cache.removeAsync(any<String>()) } answers {
            val key = firstArg<String>()
            mockk<IgniteFuture<Boolean>>().also { pending ->
                every { pending.get() } answers { committed.remove(key) != null }
            }
        }

        fixture.storage.removeSubscription("subscriber", "sensor/#")

        assertEquals(emptyMap<String, SubscriptionRecord>(), committed,
            "A successful return must observe the deletion rather than a pending async request")
    }

    @ParameterizedTest
    @ValueSource(strings = ["add", "batch", "remove"])
    fun `subscription mutations expose their storage failure`(operation: String) = withEnvironment {
        val fixture = fixture()
        val failure = CacheException("subscription cache unavailable")
        every { fixture.cache.put(any(), any()) } throws failure
        every { fixture.cache.putAll(any()) } throws failure
        every { fixture.cache.putAllAsync(any()) } throws failure
        every { fixture.cache.remove(any<String>()) } throws failure
        every { fixture.cache.removeAsync(any<String>()) } throws failure

        val thrown = assertThrows(CacheException::class.java) {
            when (operation) {
                "add" -> fixture.storage.addSubscription("subscriber", subscription("sensor/#"))
                "batch" -> fixture.storage.batchAddSubscriptions("subscriber", listOf(subscription("sensor/#")))
                "remove" -> fixture.storage.removeSubscription("subscriber", "sensor/#")
                else -> error("Unknown operation: $operation")
            }
        }

        assertSame(failure, thrown)
    }

    @Test
    fun `tree rebuild preserves every subscriber sharing one topic filter`() = withEnvironment {
        val nodeId = Application.nodeId
        val bootId = UUID.randomUUID()
        fun owner(clientId: String) = SessionOwner(clientId, "session-$clientId", 1, nodeId, bootId, "connection-$clientId")
        val first = owner("first-subscriber")
        val second = owner("second-subscriber")
        fun record(owner: SessionOwner, topic: String) = SubscriptionRecord(
            "${owner.clientId}:$topic", owner.clientId, topic, 1, nodeId, "sensor", sessionOwner = owner)
        val sessions = mockk<OwnedSessionStorage>()
        every { sessions.currentSubscriptions(nodeId, null, null, true) } returns listOf(
            record(first, "sensor/#"), record(second, "sensor/#"), record(first, "device/+"))
        every { sessions.persistentSubscriptionFilters(null) } returns emptyMap()
        val storage = mockk<StorageManager>()
        every { storage.ownedSessionStorage } returns sessions
        val tree = SubscriptionTreeManager(storage)

        tree.rebuildTopicTree()

        assertEquals(setOf("first-subscriber", "second-subscriber"), tree.findMatches("sensor/value").keys,
            "A topic filter must retain all clients when subscriptions are restored")
        assertEquals(setOf("first-subscriber"), tree.findMatches("device/value").keys)
        assertTrue(tree.matchesOwner(first, listOf("sensor/#")))
        assertTrue(tree.matchesOwner(first, listOf("device/+")))
        assertTrue(tree.matchesOwner(second, listOf("sensor/#")))
    }

    private fun fixture(): Fixture {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, SubscriptionRecord>>(relaxed = true)
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, SubscriptionRecord>>()) } returns cache
        return Fixture(IgniteSubscriptionStorage(ignite,
            CacheConfig.fromJson(JsonObject().put("name", "SUBSCRIPTIONS"))), cache)
    }

    private fun subscription(topic: String): MqttTopicSubscription = MqttTopicSubscriptionImpl(
        topic, MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_LEAST_ONCE))

    private fun withEnvironment(block: () -> Unit) {
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousGenerator = runCatching { Application.shardKeyGenerator }.getOrNull()
        Application.nodeId = "subscription-boundary-node"
        Application.shardKeyGenerator = ShardingKeyGenerator()
        try {
            block()
        } finally {
            previousNode?.let { Application.nodeId = it }
            previousGenerator?.let { Application.shardKeyGenerator = it }
        }
    }

    private data class Fixture(
        val storage: IgniteSubscriptionStorage,
        val cache: IgniteCache<String, SubscriptionRecord>
    )
}

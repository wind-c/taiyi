package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.storage.ignite.IgniteSubscriptionStorage
import io.vertx.mqtt.MqttTopicSubscription
import io.netty.handler.codec.mqtt.MqttQoS
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*
import org.mockito.Mockito.*

class IgniteSubscriptionStorageTest : AbstractIgniteTest()  {
  private lateinit var storage: IgniteSubscriptionStorage

  private val subscriptionsCache = CacheConfig(
    name = "SUBSCRIPTIONS",
    cacheMode = "PARTITIONED",
    backups = 0,
    atomicityMode = "TRANSACTIONAL",
    writeSynchronizationMode = "FULL_ASYNC",
    statisticsEnabled = true,
    indexedTypes = emptyList(),
    expiryPolicy = null,
    evictionPolicy = null
  )

  override fun getTestSuffix() = "subscription"

  override fun afterStart() {
    storage = IgniteSubscriptionStorage(ignite, subscriptionsCache)
  }

  override fun beforeCleanup() {
    storage.cache.clear()
  }

  @Test
  fun `test addSubscription with persistence`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val subscription = createMockSubscription("home/temperature",MqttQoS.AT_LEAST_ONCE)
        // Add subscription
        storage.addSubscription("client1", subscription)

        val nodeIds = storage.getNodeIdsByTopic("home/temperature")
        assertTrue(nodeIds.contains("test-node"))
      },
      verificationBlock = {
        val nodeIds = storage.getNodeIdsByTopic("home/temperature")
        assertEquals(1, nodeIds.size)
        assertTrue(nodeIds.contains("test-node"))
      }
    )
  }

  @Test
  fun `test removeSubscription with persistence`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val subscription = createMockSubscription("home/humidity", MqttQoS.EXACTLY_ONCE)
        // Add and then remove subscription
        storage.addSubscription("client2", subscription)
        storage.removeSubscription("client2", "home/humidity")
      },
      verificationBlock = {
        val nodeIds = storage.getNodeIdsByTopic("home/humidity")
        assertTrue(nodeIds.isEmpty())
      }
    )
  }

  @Test
  fun `test getSubscriptionsByShardKey with persistence`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val subscription1 = createMockSubscription("sensor/+/temperature", MqttQoS.AT_MOST_ONCE)
        val subscription2 = createMockSubscription("sensor/+/humidity", MqttQoS.AT_LEAST_ONCE)
        // Add subscriptions to same shard
        storage.addSubscription("client3", subscription1)
        storage.addSubscription("client4", subscription2)
      },
      verificationBlock = {
        val subscriptions = storage.getSubscriptionsByShardKey("sensor")
        assertEquals(2, subscriptions.size)

        val topicFilters = subscriptions.map { it.topicFilter }.toSet()
        assertTrue(topicFilters.contains("sensor/+/temperature"))
        assertTrue(topicFilters.contains("sensor/+/humidity"))
      }
    )
  }

  @Test
  fun `test getAllShardKeys with persistence`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val subscription = createMockSubscription("device/#", MqttQoS.AT_LEAST_ONCE)
        storage.addSubscription("client5", subscription)
      },
      verificationBlock = {
        val shardKeys = storage.getAllShardKeys()
        assertTrue(shardKeys.contains("device"))
      }
    )
  }

  @Test
  fun `test cache configuration creation and persistence`() {
    // Verify cache exists and is configured correctly
    assertNotNull(storage.cache)

    // Test that cache survives restart
    val testKey = "test-persistence-key"
    val testRecord = SubscriptionRecord(
      id = "test-record",
      clientId = "test-client",
      topicFilter = "test/topic",
      qos = 1,
      nodeId = "test-node",
      shardKey = "test-shard"
    )

    restartIgniteAndVerifyPersistence(
      setupBlock = {
        storage.cache!!.put(testKey, testRecord)
      },
      verificationBlock = {
        val retrievedRecord = storage.cache!!.get(testKey)
        assertNotNull(retrievedRecord)
        assertEquals("test-client", retrievedRecord.clientId)
        assertEquals("test/topic", retrievedRecord.topicFilter)
      }
    )
  }

  /**
   * Helper method to create mock MqttTopicSubscription
   */
  private fun createMockSubscription(topic: String, qos: MqttQoS): MqttTopicSubscription {
    return mock(MqttTopicSubscription::class.java).apply {
      `when`(topicName()).thenReturn(topic)
      `when`(qualityOfService()).thenReturn(qos)
    }
  }
}

package com.wind.taiyi.ignite

import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.ExpiryPolicyConfig
import com.wind.taiyi.storage.ignite.IgniteInflightMessageStorage
import com.wind.taiyi.storage.ignite.SerializableInflightMessage
import io.vertx.core.buffer.Buffer
import io.vertx.mqtt.messages.MqttPublishMessage
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttProperties
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*
import org.mockito.Mockito.*

class IgniteInflightMessageStorageTest : AbstractIgniteTest() {
  private lateinit var storage: IgniteInflightMessageStorage

  private val inflightMessagesCache = CacheConfig(
    name = "INFLIGHT_MESSAGES",
    cacheMode = "PARTITIONED",
    backups = 0,
    atomicityMode = "ATOMIC",
    writeSynchronizationMode = "FULL_ASYNC",
    statisticsEnabled = false,
    indexedTypes = emptyList(),
    expiryPolicy = ExpiryPolicyConfig(
      type = "CREATED",
      duration = 60000L
    ),
    evictionPolicy = null
  )

  override fun getTestSuffix() = "login-auth"

  override fun afterStart() {
    storage = IgniteInflightMessageStorage(ignite, inflightMessagesCache)
  }

  override fun beforeCleanup() {
    storage.cache.clear()
  }

  @Test
  fun `test saveInflightMessage`() {
    val inflightMessage = createTestInflightMessage("client1", 1)

    storage.saveInflightMessage("client1", 1, inflightMessage)

    val retrieved = storage.getInflightMessage("client1", 1)
    assertNotNull(retrieved)
    assertEquals(1, retrieved!!.messageId)
    assertEquals("client1", retrieved.message.topicName())
    assertEquals(MqttQoS.AT_LEAST_ONCE, retrieved.effectiveQos)
  }

  @Test
  fun `test getInflightMessage not found`() {
    val result = storage.getInflightMessage("nonexistent", 999)
    assertNull(result)
  }

  @Test
  fun `test removeInflightMessage`() {
    val inflightMessage = createTestInflightMessage("client1", 1)
    storage.saveInflightMessage("client1", 1, inflightMessage)

    val removed = storage.removeInflightMessage("client1", 1)
    assertTrue(removed)

    val retrieved = storage.getInflightMessage("client1", 1)
    assertNull(retrieved)
  }

  @Test
  fun `test removeInflightMessage not found`() {
    val removed = storage.removeInflightMessage("nonexistent", 999)
    assertFalse(removed)
  }

  @Test
  fun `test getClientInflightMessages`() {
    val message1 = createTestInflightMessage("client1", 1)
    val message2 = createTestInflightMessage("client1", 2)
    val message3 = createTestInflightMessage("client2", 1)

    storage.saveInflightMessage("client1", 1, message1)
    storage.saveInflightMessage("client1", 2, message2)
    storage.saveInflightMessage("client2", 1, message3)

    val client1Messages = storage.getInflightMessagesByClient("client1")
    assertEquals(2, client1Messages.size)
    assertTrue(client1Messages.any { it.messageId == 1 })
    assertTrue(client1Messages.any { it.messageId == 2 })
  }

  @Test
  fun `test getClientInflightMessages empty`() {
    val messages = storage.getInflightMessagesByClient("nonexistent")
    assertTrue(messages.isEmpty())
  }

  @Test
  fun `test clearClientInflightMessages`() {
    val message1 = createTestInflightMessage("client1", 1)
    val message2 = createTestInflightMessage("client1", 2)
    val message3 = createTestInflightMessage("client2", 1)

    storage.saveInflightMessage("client1", 1, message1)
    storage.saveInflightMessage("client1", 2, message2)
    storage.saveInflightMessage("client2", 1, message3)

    storage.removeInflightMessagesByClient("client1")

    val client1Messages = storage.getInflightMessagesByClient("client1")
    assertTrue(client1Messages.isEmpty())

    val client2Messages = storage.getInflightMessagesByClient("client2")
    assertEquals(1, client2Messages.size)
  }

  @Test
  fun `test persistence after restart`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val inflightMessage = createTestInflightMessage("client1", 1)
        storage.saveInflightMessage("client1", 1, inflightMessage)
      },
      verificationBlock = {
        val retrieved = storage.getInflightMessage("client1", 1)
        assertNotNull(retrieved)
        assertEquals(1, retrieved!!.messageId)
        assertEquals("client1", retrieved.message.topicName())
      }
    )
  }

  @Test
  fun `test serialization conversion`() {
    val originalMessage = createTestInflightMessage("client1", 1)
    originalMessage.status = com.wind.taiyi.common.InflightStatus.WAITING_FOR_PUBCOMP
    val serializable = SerializableInflightMessage.from(originalMessage)
    val converted = SerializableInflightMessage.to(serializable)

    assertEquals(originalMessage.messageId, converted.messageId)
    assertEquals(originalMessage.effectiveQos, converted.effectiveQos)
    assertEquals(originalMessage.actualTopic, converted.actualTopic)
    assertEquals(originalMessage.expiryInterval, converted.expiryInterval)
    assertEquals(originalMessage.retryCount, converted.retryCount)
    assertEquals(originalMessage.lastSendAt, converted.lastSendAt)
    assertEquals(originalMessage.createdAt, converted.createdAt)
    assertEquals(originalMessage.status, converted.status)
  }

  @Test
  fun `inbound and outbound use independent packet identifier namespaces`() {
    val outbound = createTestInflightMessage("outbound", 7)
    val inbound = createTestInflightMessage("inbound", 7).copy(
      effectiveQos = MqttQoS.EXACTLY_ONCE,
      status = com.wind.taiyi.common.InflightStatus.WAITING_FOR_PUBREL
    )

    assertTrue(storage.saveInflightMessage("duplex", 7, outbound))
    assertFalse(storage.hasInboundQos2Messages("duplex"))
    assertTrue(storage.saveInboundQos2Message("duplex", inbound))
    assertTrue(storage.hasInboundQos2Messages("duplex"))
    assertFalse(storage.hasInboundQos2Messages("other"))

    assertEquals("outbound", storage.getInflightMessage("duplex", 7)?.actualTopic)
    assertEquals("inbound", storage.getInboundQos2Message("duplex", 7)?.actualTopic)
    assertEquals(listOf("outbound"), storage.getInflightMessagesByClient("duplex").map { it.actualTopic })

    storage.removeOutboundInflightMessagesByClient("duplex")

    assertNull(storage.getInflightMessage("duplex", 7))
    assertNotNull(storage.getInboundQos2Message("duplex", 7))
    assertTrue(storage.hasInboundQos2Messages("duplex"))
    storage.removeInflightMessagesByClient("duplex")
    assertNull(storage.getInboundQos2Message("duplex", 7))
    assertFalse(storage.hasInboundQos2Messages("duplex"))
  }

  @Test
  fun `accepted inbound QoS2 state survives storage restart`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val inbound = createTestInflightMessage("persisted-inbound", 7).copy(
          effectiveQos = MqttQoS.EXACTLY_ONCE,
          status = com.wind.taiyi.common.InflightStatus.WAITING_FOR_PUBREL
        )
        assertTrue(storage.saveInboundQos2Message("persistent", inbound))
      },
      verificationBlock = {
        val restored = storage.getInboundQos2Message("persistent", 7)
        assertEquals(com.wind.taiyi.common.InflightStatus.WAITING_FOR_PUBREL, restored?.status)
        assertEquals("persisted-inbound", restored?.actualTopic)
        assertTrue(storage.getInflightMessagesByClient("persistent").isEmpty())
      }
    )
  }

  private fun createTestInflightMessage(clientId: String, messageId: Int): InflightMessage {
    val mqttMessage = mock(MqttPublishMessage::class.java).apply {
      `when`(topicName()).thenReturn(clientId)
      `when`(payload()).thenReturn(Buffer.buffer("test payload"))
      `when`(qosLevel()).thenReturn(MqttQoS.AT_LEAST_ONCE)
      `when`(isDup()).thenReturn(false)
      `when`(isRetain()).thenReturn(false)
      `when`(properties()).thenReturn(MqttProperties())
    }

    return InflightMessage(
      messageId = messageId,
      message = mqttMessage,
      effectiveQos = MqttQoS.AT_LEAST_ONCE,
      actualTopic = clientId,
      expiryInterval = 3600,
      retryCount = 0,
      lastSendAt = System.currentTimeMillis(),
      createdAt = System.currentTimeMillis()
    )
  }

}

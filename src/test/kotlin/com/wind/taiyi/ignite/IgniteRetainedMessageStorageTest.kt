package com.wind.taiyi.ignite

import com.wind.taiyi.storage.ignite.IgniteRetainedMessageStorage
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.support.collectRetainedPages
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.core.buffer.Buffer
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttProperties
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.function.Executable
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset

class IgniteRetainedMessageStorageTest : AbstractIgniteTest() {
  private lateinit var storage: IgniteRetainedMessageStorage

  // No cache TTL: MQTT 5 expiry is evaluated per publication, absent expiry remains permanent.
  private val retainedMessagesCache = CacheConfig(
    name = "RETAINED_MESSAGES",
    cacheMode = "PARTITIONED",
    backups = 0,
    atomicityMode = "ATOMIC",
    writeSynchronizationMode = "FULL_ASYNC",
    statisticsEnabled = false,
    indexedTypes = emptyList(),
    expiryPolicy = null,
    evictionPolicy = null
  )

  override fun getTestSuffix(): String = "retained"

  override fun afterStart() {
    storage = IgniteRetainedMessageStorage(ignite, retainedMessagesCache)
  }

  override fun beforeCleanup() {
    storage.cache.clear()
  }

  @Test
  fun `retained publication with zero expiry is absent from exact and wildcard replay`() {
    val properties = MqttProperties().apply { add(MqttProperties.IntegerProperty(0x02, 0)) }
    val message = MqttPublishMessage.create(-1, MqttQoS.AT_LEAST_ONCE, false, true,
      "expiry/zero", Buffer.buffer("expired"), properties)
    storage.saveRetainedMessage("expiry/zero", message)

    assertNull(storage.getRetainedMessage("expiry/zero"))
    assertTrue(storage.collectRetainedPages("expiry/#").isEmpty())
  }

  @Test
  fun `retained replay decrements unsigned expiry and excludes messages at the deadline`() {
    val clock = RetainedClock(10_000L)
    val timed = IgniteRetainedMessageStorage(ignite, retainedMessagesCache, clock)
    fun message(topic: String, expiry: Int): MqttPublishMessage = MqttPublishMessage.create(
      -1, MqttQoS.AT_LEAST_ONCE, false, true, topic, Buffer.buffer("retained"),
      MqttProperties().apply { add(MqttProperties.IntegerProperty(0x02, expiry)) })
    timed.saveRetainedMessageBatch(mapOf("expiry/finite" to message("expiry/finite", 10),
      "expiry/unsigned" to message("expiry/unsigned", -1)))

    clock.nowMillis = 12_500L
    val replay = timed.collectRetainedPages("expiry/#")
    fun expiryOf(message: MqttPublishMessage): Long = Integer.toUnsignedLong(
      (message.properties().getProperty(0x02) as MqttProperties.IntegerProperty).value())
    assertEquals(8L, expiryOf(requireNotNull(replay["expiry/finite"]).message))
    assertEquals(4_294_967_293L, expiryOf(requireNotNull(replay["expiry/unsigned"]).message))
    assertEquals(20_000L, requireNotNull(replay["expiry/finite"]).expiresAtMillis)
    assertEquals(4_294_967_305_000L, requireNotNull(replay["expiry/unsigned"]).expiresAtMillis)

    clock.nowMillis = 19_999L
    assertEquals(1L, expiryOf(requireNotNull(timed.getRetainedMessage("expiry/finite")).message))
    clock.nowMillis = 20_000L
    assertNull(timed.getRetainedMessage("expiry/finite"))
    assertEquals(setOf("expiry/unsigned"), timed.collectRetainedPages("expiry/#").keys)
  }

  @Test
  fun `expiry cleanup preserves a replacement retained publication`() {
    val clock = RetainedClock(10_000L)
    val timed = IgniteRetainedMessageStorage(ignite, retainedMessagesCache, clock)
    val expired = MqttPublishMessage.create(-1, MqttQoS.AT_LEAST_ONCE, false, true,
      "expiry/replaced", Buffer.buffer("old"),
      MqttProperties().apply { add(MqttProperties.IntegerProperty(0x02, 1)) })
    timed.saveRetainedMessage("expiry/replaced", expired)
    clock.nowMillis = 12_000L
    // Race a fresh write with the time check after observing the old value.
    clock.beforeRead = {
      timed.saveRetainedMessage("expiry/replaced",
        createMessage("expiry/replaced", "replacement", MqttQoS.AT_LEAST_ONCE, true))
    }

    timed.getRetainedMessage("expiry/replaced")

    assertEquals("replacement", requireNotNull(timed.getRetainedMessage("expiry/replaced")).message.payload().toString())
  }

  private class RetainedClock(var nowMillis: Long) : Clock() {
    var beforeRead: (() -> Unit)? = null
    override fun getZone(): ZoneId = ZoneOffset.UTC
    override fun withZone(zone: ZoneId): Clock = this
    override fun instant(): Instant = Instant.ofEpochMilli(millis())
    override fun millis(): Long {
      beforeRead?.also { beforeRead = null }?.invoke()
      return nowMillis
    }
  }

  @Test
  fun `test saveRetainedMessage`() {
    val topic = "test/topic"
    val message = createMessage(topic, "test payload", MqttQoS.AT_LEAST_ONCE, true)

    storage.saveRetainedMessage(topic, message)

    val retrieved = storage.getRetainedMessage(topic)?.message
    assertNotNull(retrieved)
    assertEquals(topic, retrieved!!.topicName())
    assertEquals("test payload", retrieved.payload().toString())
    assertTrue(retrieved.isRetain())
  }

  @Test
  fun `test saveRetainedMessageBatch`() {
    val messages = mapOf(
      "topic1" to createMessage("topic1", "payload1", MqttQoS.AT_MOST_ONCE, true),
      "topic2" to createMessage("topic2", "payload2", MqttQoS.EXACTLY_ONCE, true)
    )

    storage.saveRetainedMessageBatch(messages)

    val retrieved1 = storage.getRetainedMessage("topic1")?.message
    val retrieved2 = storage.getRetainedMessage("topic2")?.message

    assertNotNull(retrieved1)
    assertNotNull(retrieved2)
    assertEquals("payload1", retrieved1!!.payload().toString())
    assertEquals("payload2", retrieved2!!.payload().toString())
  }

  @Test
  fun `test removeRetainedMessage`() {
    val topic = "test/remove"
    val message = createMessage(topic, "test payload", MqttQoS.AT_LEAST_ONCE, true)

    storage.saveRetainedMessage(topic, message)
    assertTrue(storage.removeRetainedMessage(topic))

    assertNull(storage.getRetainedMessage(topic))
  }

  @Test
  fun `test removeRetainedMessageBatch`() {
    val messages = mapOf(
      "topic1" to createMessage("topic1", "payload1", MqttQoS.AT_MOST_ONCE, true),
      "topic2" to createMessage("topic2", "payload2", MqttQoS.EXACTLY_ONCE, true),
      "topic3" to createMessage("topic3", "payload3", MqttQoS.AT_LEAST_ONCE, true)
    )

    storage.saveRetainedMessageBatch(messages)
    storage.removeRetainedMessageBatch(setOf("topic1", "topic2"))

    assertNull(storage.getRetainedMessage("topic1"))
    assertNull(storage.getRetainedMessage("topic2"))
    assertNotNull(storage.getRetainedMessage("topic3"))
  }

  @Test
  fun `test retained replay exact match`() {
    val topic = "exact/topic"
    val message = createMessage(topic, "test payload", MqttQoS.AT_LEAST_ONCE, true)

    storage.saveRetainedMessage(topic, message)

    val result = storage.collectRetainedPages("exact/topic")
    assertEquals(1, result.size)
    assertTrue(result.containsKey("exact/topic"))
  }

  @Test
  fun `test retained replay with single level wildcard`() {
    val messages = mapOf(
      "home/living/temperature" to createMessage("home/living/temperature", "22.5", MqttQoS.AT_LEAST_ONCE, true),
      "home/living/humidity" to createMessage("home/living/humidity", "65", MqttQoS.AT_LEAST_ONCE, true),
      "home/bedroom/temperature" to createMessage("home/bedroom/temperature", "20.0", MqttQoS.AT_LEAST_ONCE, true),
      "office/temperature" to createMessage("office/temperature", "24.0", MqttQoS.AT_LEAST_ONCE, true)
    )

    storage.saveRetainedMessageBatch(messages)

    // single level wildcard: home/living/+
    val livingResult = storage.collectRetainedPages("home/living/+")
    assertEquals(2, livingResult.size)
    assertTrue(livingResult.containsKey("home/living/temperature"))
    assertTrue(livingResult.containsKey("home/living/humidity"))
  }

  @Test
  fun `test retained replay with multi level wildcard`() {
    val messages = mapOf(
      "home/living/temperature" to createMessage("home/living/temperature", "22.5", MqttQoS.AT_LEAST_ONCE, true),
      "home/living/humidity" to createMessage("home/living/humidity", "65", MqttQoS.AT_LEAST_ONCE, true),
      "home/bedroom/temperature" to createMessage("home/bedroom/temperature", "20.0", MqttQoS.AT_LEAST_ONCE, true),
      "office/temperature" to createMessage("office/temperature", "24.0", MqttQoS.AT_LEAST_ONCE, true)
    )

    storage.saveRetainedMessageBatch(messages)

    // multi level wildcard: home/#
    val homeResult = storage.collectRetainedPages("home/#")
    assertEquals(3, homeResult.size)
    assertTrue(homeResult.containsKey("home/living/temperature"))
    assertTrue(homeResult.containsKey("home/living/humidity"))
    assertTrue(homeResult.containsKey("home/bedroom/temperature"))
  }

  @Test
  fun `test retained replay with hash-only wildcard`() {
    val messages = mapOf(
      "sensor/temp" to createMessage("sensor/temp", "22.5", MqttQoS.AT_LEAST_ONCE, true),
      "device/status" to createMessage("device/status", "online", MqttQoS.AT_MOST_ONCE, true)
    )

    storage.saveRetainedMessageBatch(messages)

    // # matches all topics
    val allResult = storage.collectRetainedPages("#")
    assertEquals(2, allResult.size)
  }

  @Test
  // 用实际 Ignite 查询验证空层级和系统主题的回放边界。
  fun `retained root filters preserve empty levels and isolate dollar prefixes`() {
    val ordinaryTopics = setOf("weather", "sensor/temp", "/temp", "/", "/\$SYS/temp", "normal/\$SYS/temp")
    val dollarTopics = setOf("\$SYS", "\$SYS/temp", "\$custom/temp")
    storage.saveRetainedMessageBatch((ordinaryTopics + dollarTopics).associateWith {
      createMessage(it, "retained", MqttQoS.AT_LEAST_ONCE, true)
    })

    val expectedMatches = mapOf(
      "#" to ordinaryTopics,
      "+" to setOf("weather"),
      "+/temp" to setOf("sensor/temp", "/temp"),
      "/#" to setOf("/temp", "/", "/\$SYS/temp"),
      "/+" to setOf("/temp", "/"),
      "/temp" to setOf("/temp"),
      "\$SYS/#" to setOf("\$SYS", "\$SYS/temp"),
      "\$custom/+" to setOf("\$custom/temp")
    )
    assertAll("retained root filters", expectedMatches.map { (filter, topics) ->
      Executable { assertEquals(topics, storage.collectRetainedPages(filter).keys, filter) }
    })
  }

  @Test
  // 根通配符后超出索引范围的字面层级仍参与精确匹配。
  fun `retained root wildcard filters match literal levels beyond indexed columns`() {
    val slashRoot = "/1/2/3/4/5/6/7/target"
    val namedRoot = "ordinary/1/2/3/4/5/6/7/target"
    val differentTail = "/1/2/3/4/5/6/7/other"
    storage.saveRetainedMessageBatch(listOf(slashRoot, namedRoot, differentTail).associateWith {
      createMessage(it, "retained", MqttQoS.AT_LEAST_ONCE, true)
    })

    assertEquals(setOf(slashRoot, namedRoot), storage.collectRetainedPages("+/1/2/3/4/5/6/7/target").keys)
    assertEquals(setOf(slashRoot), storage.collectRetainedPages("/1/2/3/4/5/6/+/target").keys)
  }

  @Test
  // 系统主题和到期记录占用候选额度，空页仍能继续，并按主题顺序返回后续记录。
  fun readRetainedPage_SkippedRowsAndSmallBudget_ContinuesInTopicOrder() {
    val clock = RetainedClock(10_000L)
    val timed = IgniteRetainedMessageStorage(ignite, retainedMessagesCache, clock)
    val expiredTopic = "a/expired"
    val expired = MqttPublishMessage.create(-1, MqttQoS.AT_LEAST_ONCE, false, true,
      expiredTopic, Buffer.buffer("expired"), MqttProperties().apply {
        add(MqttProperties.IntegerProperty(0x02, 1))
      })
    timed.saveRetainedMessage(expiredTopic, expired)
    timed.saveRetainedMessageBatch(listOf("b/value", "\$SYS/status", "a/value", "c/value").associateWith {
      createMessage(it, it, MqttQoS.AT_LEAST_ONCE, true)
    })
    clock.nowMillis = 11_000L

    val first = timed.readRetainedPage("#", afterTopic = null, maxCandidates = 2)
    assertTrue(first.messages.isEmpty())
    assertEquals(expiredTopic, first.nextTopic)

    val second = timed.readRetainedPage("#", afterTopic = first.nextTopic, maxCandidates = 2)
    assertEquals(listOf("a/value", "b/value"), second.messages.map { it.message.topicName() })
    assertEquals("b/value", second.nextTopic)

    val third = timed.readRetainedPage("#", afterTopic = second.nextTopic, maxCandidates = 2)
    assertEquals(listOf("c/value"), third.messages.map { it.message.topicName() })
    assertNull(third.nextTopic)
  }

  @Test
  // 精确订阅通过一次查找回放，并保留消息的原始到期时间。
  fun readRetainedPage_ExactTopic_ReturnsDeadlineAndNoContinuation() {
    val clock = RetainedClock(10_000L)
    val timed = IgniteRetainedMessageStorage(ignite, retainedMessagesCache, clock)
    val topic = "exact/value"
    val message = MqttPublishMessage.create(-1, MqttQoS.AT_LEAST_ONCE, false, true,
      topic, Buffer.buffer("value"), MqttProperties().apply {
        add(MqttProperties.IntegerProperty(0x02, 10))
      })
    timed.saveRetainedMessage(topic, message)
    clock.nowMillis = 13_000L

    val page = timed.readRetainedPage(topic, afterTopic = null, maxCandidates = 2)

    assertEquals(topic, page.messages.single().message.topicName())
    assertEquals(20_000L, page.messages.single().expiresAtMillis)
    assertNull(page.nextTopic)
  }

  @Test
  // 前缀范围包含零层级匹配和尾部空层级，同时隔离相邻的字面主题。
  fun readRetainedPage_LiteralPrefix_PreservesParentAndEmptyLevels() {
    storage.saveRetainedMessageBatch(listOf("a", "a-", "a/", "a/x", "a0", "/a").associateWith {
      createMessage(it, it, MqttQoS.AT_LEAST_ONCE, true)
    })

    val parentAndChildren = storage.readRetainedPage("a/#", afterTopic = null, maxCandidates = 8)
    val childrenOnly = storage.readRetainedPage("a/+", afterTopic = null, maxCandidates = 8)

    assertEquals(listOf("a", "a/", "a/x"), parentAndChildren.messages.map { it.message.topicName() })
    assertEquals(listOf("a/", "a/x"), childrenOnly.messages.map { it.message.topicName() })
    assertNull(parentAndChildren.nextTopic)
    assertNull(childrenOnly.nextTopic)
  }

  @Test
  fun `test retained replay with leading wildcard`() {
    val messages = mapOf(
      "sensor/indoor/temp" to createMessage("sensor/indoor/temp", "22", MqttQoS.AT_LEAST_ONCE, true),
      "sensor/outdoor/temp" to createMessage("sensor/outdoor/temp", "18", MqttQoS.AT_LEAST_ONCE, true),
      "sensor/indoor/humidity" to createMessage("sensor/indoor/humidity", "55", MqttQoS.AT_LEAST_ONCE, true)
    )

    storage.saveRetainedMessageBatch(messages)

    // +/indoor/+ : match topics where level1=indoor
    val result = storage.collectRetainedPages("sensor/indoor/+")
    assertEquals(2, result.size)
    assertTrue(result.containsKey("sensor/indoor/temp"))
    assertTrue(result.containsKey("sensor/indoor/humidity"))
  }

  @Test
  fun `test retained replay no match`() {
    val message = createMessage("sensor/temp", "22.5", MqttQoS.AT_LEAST_ONCE, true)
    storage.saveRetainedMessage("sensor/temp", message)

    val result = storage.collectRetainedPages("device/#")
    assertTrue(result.isEmpty())
  }

  @Test
  fun `test persistence after restart`() {
    restartIgniteAndVerifyPersistence (
      setupBlock = {
        val topic = "persistent/topic"
        val message = createMessage(topic, "persistent data", MqttQoS.AT_LEAST_ONCE, true)

        storage.saveRetainedMessage(topic, message)
      }, verificationBlock = {
        val topic = "persistent/topic"
        val retrieved = storage.getRetainedMessage(topic)?.message
        assertNotNull(retrieved)
        assertEquals(topic, retrieved!!.topicName())
        assertEquals("persistent data", retrieved.payload().toString())
      }
    )
  }

  @Test
  fun `test batch operations persistence`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val messages = mapOf(
          "persist1" to createMessage("persist1", "data1", MqttQoS.AT_MOST_ONCE, true),
          "persist2" to createMessage("persist2", "data2", MqttQoS.EXACTLY_ONCE, true)
        )

        storage.saveRetainedMessageBatch(messages)
      },
      verificationBlock = {
        val retrieved1 = storage.getRetainedMessage("persist1")?.message
        val retrieved2 = storage.getRetainedMessage("persist2")?.message

        assertNotNull(retrieved1)
        assertNotNull(retrieved2)
        assertEquals("data1", retrieved1!!.payload().toString())
        assertEquals("data2", retrieved2!!.payload().toString())
      }
    )
  }

  private fun createMessage(topic: String, payload: String, qos: MqttQoS, retain: Boolean): MqttPublishMessage {
    return MqttPublishMessage.create(
      -1, qos, false, retain, topic, Buffer.buffer(payload), MqttProperties.NO_PROPERTIES
    )
  }
}

package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import io.mockk.every
import io.mockk.mockk
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

class IgniteRetainedMessageFailureTest {
    private lateinit var cache: IgniteCache<String, RetainedMessageRecord>
    private lateinit var storage: IgniteRetainedMessageStorage

    @BeforeEach
    fun setUp() {
        val ignite = mockk<Ignite>()
        cache = mockk(relaxed = true)
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, RetainedMessageRecord>>()) } returns cache
        storage = IgniteRetainedMessageStorage(ignite, CacheConfig.fromJson(JsonObject().put("name", "RETAINED_MESSAGES")))
    }

    @Test
    fun `failed retained save propagates storage failure to publication acceptance`() {
        every { cache.containsKey(any()) } returns false
        every { cache.put(any(), any()) } throws IgniteException("cache unavailable")
        val message = MqttPublishMessage.create(7, MqttQoS.EXACTLY_ONCE, false, true, "retained/topic", Buffer.buffer("payload"), MqttProperties())

        assertThrows(IgniteException::class.java) { storage.saveRetainedMessage("retained/topic", message) }
    }

    @Test
    fun `failed retained removal is distinguishable from an absent retained message`() {
        every { cache.remove("failed") } throws IgniteException("cache unavailable")
        every { cache.remove("absent") } returns false

        assertThrows(IgniteException::class.java) { storage.removeRetainedMessage("failed") }
        assertFalse(storage.removeRetainedMessage("absent"))
    }

    @Test
    fun `failed exact retained read is not reported as an absent message`() {
        every { cache.get("failed/read") } throws IgniteException("cache read unavailable")

        assertThrows(IgniteException::class.java) {
            storage.readRetainedPage("failed/read", afterTopic = null, maxCandidates = 16)
        }
    }

    @Test
    fun `failed wildcard retained query is not reported as an empty replay`() {
        every { cache.query(any<SqlFieldsQuery>()) } throws IgniteException("retained query unavailable")

        assertThrows(IgniteException::class.java) {
            storage.readRetainedPage("sensors/#", afterTopic = null, maxCandidates = 16)
        }
    }

    @Test
    fun `failed wildcard candidate read is not reported as a partial replay`() {
        val cursor = mockk<FieldsQueryCursor<List<*>>>()
        every { cache.query(any<SqlFieldsQuery>()) } returns cursor
        every { cursor.iterator() } returns mutableListOf<List<*>>(listOf("sensors/first"), listOf("sensors/second")).iterator()
        every { cursor.close() } answers { }
        val first = MqttPublishMessage.create(1, MqttQoS.AT_LEAST_ONCE, false, true,
            "sensors/first", Buffer.buffer("first retained message"), MqttProperties())
        every { cache.get("sensors/first") } returns RetainedMessageRecord.fromMessage("sensors/first", first)
        every { cache.get("sensors/second") } throws IgniteException("candidate read unavailable")

        assertThrows(IgniteException::class.java) {
            storage.readRetainedPage("sensors/#", afterTopic = null, maxCandidates = 16)
        }
    }
}

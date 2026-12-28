package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.storage.ignite.IgniteRetainedMessageStorage
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.configuration.SqlConfiguration
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test

class IgniteRetainedReplayCalciteTest : AbstractIgniteTest() {
    override fun getTestSuffix(): String = "retained-replay-calcite"

    override fun createIgniteConfiguration(): IgniteConfiguration = super.createIgniteConfiguration().apply {
        sqlConfiguration = SqlConfiguration().apply {
            setQueryEnginesConfiguration(
                IndexingQueryEngineConfiguration(),
                CalciteQueryEngineConfiguration().apply { isDefault = true }
            )
        }
    }

    @Test
    // 使用生产 SQL 引擎验证分页额度、字面前缀和排他的继续键。
    fun readRetainedPage_CalciteDefault_ResumesWithBoundedResults() {
        val storage = IgniteRetainedMessageStorage(ignite, CacheConfigurations.fromJson(JsonObject()).retainedMessages)
        val topicPrefix = "devices"
        val matching = listOf(topicPrefix, "devices/01", "devices/02")
        val topics = listOf("device/other", "devices0/other") + matching.reversed()
        storage.saveRetainedMessageBatch(topics.associateWith { topic ->
            MqttPublishMessage.create(-1, MqttQoS.AT_LEAST_ONCE, false, true,
                topic, Buffer.buffer(topic), MqttProperties.NO_PROPERTIES)
        })

        val first = storage.readRetainedPage("devices/#", afterTopic = null, maxCandidates = 2)
        assertEquals(matching.take(2), first.messages.map { it.message.topicName() })
        assertEquals("devices/01", first.nextTopic)

        val last = storage.readRetainedPage("devices/#", afterTopic = first.nextTopic, maxCandidates = 2)
        assertEquals(matching.drop(2), last.messages.map { it.message.topicName() })
        assertNull(last.nextTopic)
    }
}

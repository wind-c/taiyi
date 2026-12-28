package com.wind.taiyi.support

import com.wind.taiyi.codec.expiresAtMillis
import com.wind.taiyi.storage.RetainedMessage
import com.wind.taiyi.storage.RetainedMessageStorage
import com.wind.taiyi.storage.RetainedMaintenance
import com.wind.taiyi.storage.RetainedMaintenanceResult
import com.wind.taiyi.storage.RetainedReplayPage
import com.wind.taiyi.utils.TopicMatcher
import io.vertx.mqtt.messages.MqttPublishMessage
import java.util.concurrent.ConcurrentSkipListMap

/**
 * 测试用内存 retained 消息存储。
 *
 * mock 的 StorageManager 无法真正保存 retained 消息，订阅时永远取不到，
 * 导致保留消息投递用例必然超时。这里提供与生产语义一致的最小实现：
 * topic 覆盖写、按 MQTT 通配符匹配查询。
 */
class InMemoryRetainedMessageStorage : RetainedMessageStorage {

    override fun openMaintenance(): RetainedMaintenance = object : RetainedMaintenance {
        private var iterator: Iterator<String>? = null
        private var closed = false

        override fun step(maxScanned: Int): RetainedMaintenanceResult {
            check(!closed) { "Retained maintenance is closed" }
            require(maxScanned in 1..1000) { "Retained scan budget must be between 1 and 1000" }
            val current = iterator ?: messages.keys.iterator().also { iterator = it }
            var scanned = 0
            var removed = 0
            val nowMillis = System.currentTimeMillis()
            while (scanned < maxScanned && current.hasNext()) {
                val topic = current.next()
                scanned++
                val retained = messages[topic] ?: continue
                if (retained.expiresAtMillis?.let { nowMillis >= it } == true && messages.remove(topic, retained)) {
                    removed++
                }
            }
            val incomplete = current.hasNext()
            if (!incomplete) iterator = null
            return RetainedMaintenanceResult(scanned, removed, 0, incomplete)
        }

        override fun close() {
            closed = true
            iterator = null
        }
    }

    private val messages = ConcurrentSkipListMap<String, RetainedMessage>()

    override fun saveRetainedMessage(topic: String, message: MqttPublishMessage, receivedAtMillis: Long?) {
        messages[topic] = RetainedMessage(message, message.expiresAtMillis(receivedAtMillis ?: System.currentTimeMillis()))
    }

    override fun saveRetainedMessageBatch(messages: Map<String, MqttPublishMessage>) {
        val nowMillis = System.currentTimeMillis()
        this.messages.putAll(messages.mapValues { (_, message) -> RetainedMessage(message, message.expiresAtMillis(nowMillis)) })
    }

    override fun getRetainedMessage(topic: String): RetainedMessage? {
        val nowMillis = System.currentTimeMillis()
        return messages.computeIfPresent(topic) { _, retained ->
            retained.takeUnless { it.expiresAtMillis?.let { deadline -> nowMillis >= deadline } == true }
        }
    }

    override fun removeRetainedMessage(topic: String): Boolean = messages.remove(topic) != null

    override fun removeRetainedMessageBatch(topics: Set<String>) {
        topics.forEach { messages.remove(it) }
    }

    override fun readRetainedPage(topicPattern: String, afterTopic: String?, maxCandidates: Int): RetainedReplayPage {
        require(maxCandidates in 1..1000) { "Retained replay page budget must be between 1 and 1000" }
        if ('+' !in topicPattern && '#' !in topicPattern) {
            val message = if (afterTopic == null || topicPattern > afterTopic) getRetainedMessage(topicPattern) else null
            return RetainedReplayPage(listOfNotNull(message), null)
        }

        val keys = if (afterTopic == null) messages.keys else messages.tailMap(afterTopic, false).keys
        val candidates = keys.asSequence().take(maxCandidates).toList()
        val matching = candidates.mapNotNull { topic ->
            if (TopicMatcher.matches(topicPattern, topic)) getRetainedMessage(topic) else null
        }
        val nextTopic = if (candidates.size == maxCandidates) candidates.last() else null
        return RetainedReplayPage(matching, nextTopic)
    }
}

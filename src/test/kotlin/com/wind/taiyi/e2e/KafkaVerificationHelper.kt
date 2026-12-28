package com.wind.taiyi.e2e

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import java.time.Duration
import java.util.Properties
import java.util.UUID

/**
 * Kafka消费者验证辅助
 *
 * 使用kafka-clients消费者验证消息到达目标Topic。
 * 每次创建使用唯一groupId + earliest offset，确保能读到测试消息。
 */
class KafkaVerificationHelper(
    brokers: String,
    topic: String,
    autoOffsetReset: String = "earliest"
) {
    private val consumer: KafkaConsumer<String, String>

    init {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
            put(ConsumerConfig.GROUP_ID_CONFIG, "taiyi-e2e-${UUID.randomUUID()}")
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset)
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true")
            put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "500")
        }
        consumer = KafkaConsumer<String, String>(props)
        consumer.subscribe(listOf(topic))
    }

    /**
     * 等待消息到达，返回第一条消息的value
     */
    fun awaitMessage(timeoutMs: Long = E2eTestConfig.TEST_TIMEOUT_MS): String? {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            val records = consumer.poll(Duration.ofMillis(E2eTestConfig.POLL_INTERVAL_MS))
            for (record in records) {
                return record.value()
            }
        }
        return null
    }

    /**
     * 等待匹配条件的消息
     */
    fun awaitMessageMatching(
        timeoutMs: Long = E2eTestConfig.TEST_TIMEOUT_MS,
        predicate: (ConsumerRecord<String, String>) -> Boolean
    ): ConsumerRecord<String, String>? {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            val records = consumer.poll(Duration.ofMillis(E2eTestConfig.POLL_INTERVAL_MS))
            for (record in records) {
                if (predicate(record)) {
                    return record
                }
            }
        }
        return null
    }

    /**
     * 等待N条消息
     */
    fun awaitMessages(
        count: Int,
        timeoutMs: Long = E2eTestConfig.TEST_TIMEOUT_MS
    ): List<String> {
        val results = mutableListOf<String>()
        val deadline = System.currentTimeMillis() + timeoutMs
        while (results.size < count && System.currentTimeMillis() < deadline) {
            val records = consumer.poll(Duration.ofMillis(E2eTestConfig.POLL_INTERVAL_MS))
            for (record in records) {
                results.add(record.value())
            }
        }
        return results
    }

    fun close() {
        runCatching { consumer.close() }
    }
}

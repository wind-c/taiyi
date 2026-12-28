package com.wind.taiyi.verticles.ruleengine.connector

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import java.time.Duration
import java.util.concurrent.TimeUnit

private const val KAFKA_TEST_TIMEOUT_MS = 5_000

internal fun testKafkaTopicMetadata(
    configure: () -> Pair<String, Map<String, Any>>
): ConnectionTestResult {
    val started = System.nanoTime()
    return try {
        val (topic, settings) = configure()
        val admin = Admin.create(settings + mapOf(
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG to KAFKA_TEST_TIMEOUT_MS,
            AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG to KAFKA_TEST_TIMEOUT_MS
        ))
        try {
            admin.describeTopics(listOf(topic)).allTopicNames()
                .get(KAFKA_TEST_TIMEOUT_MS.toLong(), TimeUnit.MILLISECONDS)
        } finally {
            admin.close(Duration.ofSeconds(1))
        }
        ConnectionTestResult(true, "Kafka topic metadata received", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started))
    } catch (failure: Exception) {
        if (failure is InterruptedException) Thread.currentThread().interrupt()
        ConnectionTestResult(false, "Kafka topic metadata unavailable",
            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started), failure)
    }
}

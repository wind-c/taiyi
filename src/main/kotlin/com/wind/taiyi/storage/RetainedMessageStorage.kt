package com.wind.taiyi.storage

import io.vertx.mqtt.messages.MqttPublishMessage

/** A retained snapshot preserves its original deadline across asynchronous replay. */
data class RetainedMessage(val message: MqttPublishMessage, val expiresAtMillis: Long?)

/** Replay results in topic order. An empty page can still have a continuation. */
data class RetainedReplayPage(val messages: List<RetainedMessage>, val nextTopic: String?)

/**
 * Retained message storage interface
 * Defines core operations for MQTT retained messages: add, delete, query, and pattern matching query
 */
interface RetainedMessageStorage {

    /** Own a bounded, resumable physical expiry scan until the caller closes it. */
    fun openMaintenance(): RetainedMaintenance

    /**
     * Save retained message
     * @param topic Message topic (used as storage key, ensuring uniqueness)
     * @param message MQTT retained message object to be saved
     * @param receivedAtMillis Original message receipt time; null uses the storage clock
     * @throws RuntimeException if storage cannot accept the mutation
     */
    fun saveRetainedMessage(topic: String, message: MqttPublishMessage, receivedAtMillis: Long? = null)

    /**
     * Batch save retained messages
     * @param messages Retained messages map to be saved: key=topic, value=corresponding retained message
     */
    fun saveRetainedMessageBatch(messages: Map<String, MqttPublishMessage>)

    /**
     * Get retained message for specified topic
     * @param topic Target topic
     * @return Retained message matching the topic, returns null if not exists
     */
    fun getRetainedMessage(topic: String): RetainedMessage?

    /**
     * Remove retained message for specified topic
     * @param topic Target topic
     * @return Removal result: true indicates message exists and was successfully deleted, false indicates message does not exist
     * @throws RuntimeException if storage fails; failure must not be reported as an absent message
     */
    fun removeRetainedMessage(topic: String): Boolean

    /**
     * Batch remove retained messages for specified topics
     * @param topics List of retained message topics to be deleted
     */
    fun removeRetainedMessageBatch(topics: Set<String>)

    /**
     * Inspect up to [maxCandidates] topics (1..1000), strictly after [afterTopic].
     * Continue with [RetainedReplayPage.nextTopic] from the last scanned key.
     * Each call reads current records and releases its query resources before returning.
     */
    fun readRetainedPage(topicPattern: String, afterTopic: String?, maxCandidates: Int): RetainedReplayPage

}

/** One caller serializes steps and closes the native scan after its last physical operation. */
interface RetainedMaintenance : AutoCloseable {
    /** Consume at most [maxScanned] rows (1..1000), including permanent and failed records. */
    fun step(maxScanned: Int): RetainedMaintenanceResult
}

data class RetainedMaintenanceResult(
    val scanned: Int,
    val removed: Int,
    val failedRecords: Int,
    val scanIncomplete: Boolean
)

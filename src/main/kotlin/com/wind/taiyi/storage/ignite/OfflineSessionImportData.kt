package com.wind.taiyi.storage.ignite

import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.OfflineSessionImport
import com.wind.taiyi.storage.OfflineSessionImportReceipt
import com.wind.taiyi.storage.SubscriptionRecord
import io.netty.handler.codec.mqtt.MqttProperties
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.io.DataOutputStream
import java.io.OutputStream
import java.security.DigestOutputStream
import java.security.MessageDigest
import java.util.Base64
import java.util.HexFormat

internal data class OfflineSessionImportData(
    val client: ClientRecord,
    val sessionId: String?,
    val protocolVersion: Int,
    val expiryIntervalSeconds: Long,
    val closedAtMillis: Long,
    val expiresAtMillis: Long?,
    val subscriptions: List<SubscriptionRecord>,
    val inbound: List<SerializableInflightMessage>,
    val outbound: List<SerializableInflightMessage>,
    val receipt: OfflineSessionImportReceipt
)

private const val NEVER_EXPIRE_SECONDS = 0xFFFFFFFFL
private const val MAX_IMPORT_CHILDREN = 1000
private const val MAX_IMPORT_BYTES = 16 * 1024 * 1024

private fun <T> snapshotImportChildren(records: List<T>): List<T> {
    val snapshot = ArrayList<T>()
    val iterator = records.iterator()
    while (iterator.hasNext()) {
        require(snapshot.size < MAX_IMPORT_CHILDREN) { "Offline import exceeds the $MAX_IMPORT_CHILDREN child limit" }
        snapshot.add(iterator.next())
    }
    return snapshot
}

internal fun prepareOfflineSessionImport(request: OfflineSessionImport): OfflineSessionImportData {
    require(request.inbound.isEmpty()) {
        "Legacy inbound QoS 2 import requires a source exchange identity and is not supported; no UUID may be inferred"
    }
    require(request.importId.isNotBlank() && validMqttString(request.importId)) { "Invalid offline import identity" }
    require(request.sourceDigest.matches(Regex("[0-9a-f]{64}"))) { "Source digest must be lowercase SHA-256 hex" }
    require(request.client.id.isNotBlank() && validMqttString(request.client.id)) { "Invalid imported client identity" }
    require(request.sessionId == null || request.sessionId.isNotBlank() && validMqttString(request.sessionId)) {
        "Invalid imported session identity"
    }
    require(request.protocolVersion == 4 || request.protocolVersion == 5) { "Unsupported imported MQTT protocol" }
    require(request.expiryIntervalSeconds in 0..NEVER_EXPIRE_SECONDS) { "Invalid imported session expiry" }
    require(request.closedAtMillis >= 0) { "Imported close time must not be negative" }
    // This marker is a precondition only; it cannot authenticate the caller's independent Will evidence.
    require(request.willSettled) { "Legacy Will settlement must be verified before import" }
    val subscriptionInputs = snapshotImportChildren(request.subscriptions)
    val inboundInputs = snapshotImportChildren(request.inbound)
    val outboundInputs = snapshotImportChildren(request.outbound)
    val childCount = subscriptionInputs.size.toLong() + inboundInputs.size + outboundInputs.size
    require(childCount <= MAX_IMPORT_CHILDREN) { "Offline import exceeds the $MAX_IMPORT_CHILDREN child limit" }
    require(request.sessionId != null || request.expiryIntervalSeconds == 0L && childCount == 0L) {
        "Metadata-only import must have zero expiry and no session children"
    }
    require(request.protocolVersion != 4 || request.sessionId == null || request.expiryIntervalSeconds == NEVER_EXPIRE_SECONDS) {
        "Imported MQTT 3.1.1 persistent sessions require permanent expiry"
    }
    val expiresAt = if (request.sessionId == null || request.expiryIntervalSeconds == NEVER_EXPIRE_SECONDS) null else {
        val intervalMillis = Math.multiplyExact(request.expiryIntervalSeconds, 1000L)
        require(request.closedAtMillis <= Long.MAX_VALUE - intervalMillis) { "Imported expiry deadline overflows Long" }
        Math.addExact(request.closedAtMillis, intervalMillis)
    }
    val digest = ImportDigest()
    digest.value("taiyi.offline-session-import")
    digest.value(request.importId)
    digest.value(request.sourceDigest)
    digest.value(request.sessionId)
    digest.value(request.protocolVersion)
    digest.value(request.expiryIntervalSeconds)
    digest.value(request.closedAtMillis)
    digest.value(expiresAt)
    val client = request.client.copy(isConnected = false, nodeId = null, sessionOwner = null,
        lastLeavedAt = request.closedAtMillis)
    val clientCreatedAt = client.createdAt
    require(client.lastLoginAt >= 0 && (clientCreatedAt == null || clientCreatedAt >= 0)) {
        "Imported client timestamps must not be negative"
    }
    digest.value(client.id)
    digest.value(client.isConnected)
    digest.value(client.nodeId)
    digest.value(client.deviceType)
    digest.value(client.deviceModel)
    digest.value(client.firmwareVersion)
    digest.value(client.lastLoginAt)
    digest.value(client.lastLeavedAt)
    digest.value(client.createdAt)
    digest.value(null) // No connection owner is imported.
    val filters = hashSetOf<String>()
    digest.value(subscriptionInputs.size)
    val subscriptions = subscriptionInputs.sortedBy { it.topicFilter }.map { input ->
        val original = input.copy()
        require(original.clientId == client.id) { "Imported subscription belongs to another client" }
        require(validTopicFilter(original.topicFilter)) { "Invalid imported subscription filter" }
        require(filters.add(original.topicFilter)) { "Duplicate imported subscription filter" }
        require(original.qos in 0..2 && original.retainHandling in 0..2 &&
            (original.subscriptionIdentifier == null || original.subscriptionIdentifier in 1..268435455)) {
            "Invalid imported subscription options"
        }
        require(!original.topicFilter.startsWith("\$share/") || !original.noLocal) {
            "Shared subscriptions cannot use No Local"
        }
        require(request.protocolVersion != 4 || !original.noLocal && !original.retainAsPublished &&
            original.retainHandling == 0 && original.subscriptionIdentifier == null) {
            "MQTT 3.1.1 subscriptions cannot contain MQTT 5 options"
        }
        val record = original.copy(id = SubscriptionRecord.generateId(client.id, original.topicFilter),
            nodeId = "", sessionOwner = null)
        digest.value(record.id)
        digest.value(record.clientId)
        digest.value(record.topicFilter)
        digest.value(record.qos)
        digest.value(record.nodeId)
        digest.value(record.shardKey)
        digest.value(record.noLocal)
        digest.value(record.retainAsPublished)
        digest.value(record.retainHandling)
        digest.value(record.createdAt)
        digest.value(null)
        digest.value(record.subscriptionIdentifier)
        record
    }
    fun inflight(records: List<InflightMessage>, inbound: Boolean): List<SerializableInflightMessage> {
        digest.value(records.size)
        val packetIds = hashSetOf<Int>()
        return records.sortedBy { it.messageId }.map { input ->
            val original = input.copy()
            require(original.messageId in 1..65535 && packetIds.add(original.messageId)) {
                "Invalid or duplicate imported packet identifier within one direction"
            }
            val qos = original.effectiveQos.value()
            val status = original.status
            val validState = if (inbound) qos == 2 && status in setOf(
                InflightStatus.WAITING_FOR_PUBREL, InflightStatus.COMPLETED
            ) else when (qos) {
                1 -> status in setOf(InflightStatus.PENDING, InflightStatus.WAITING_FOR_PUBACK, InflightStatus.FAILED)
                2 -> status in setOf(InflightStatus.PENDING, InflightStatus.WAITING_FOR_PUBREC,
                    InflightStatus.WAITING_FOR_PUBCOMP, InflightStatus.FAILED)
                else -> false
            }
            require(validState) { "Imported inflight QoS and status are inconsistent with its direction" }
            val source = original.message
            val publicationId = source.messageId()
            val publicationQos = source.qosLevel().value()
            val duplicate = source.isDup
            val retain = source.isRetain
            val topicName = source.topicName()
            val buffer = source.payload()
            val sourceProperties = source.properties()
            require(publicationId in 1..65535 && publicationQos in 1..2 && qos <= publicationQos &&
                (!inbound || publicationQos == 2 && publicationId == original.messageId)) {
                "Invalid imported PUBLISH identity or QoS"
            }
            require(validTopicName(original.actualTopic) && validTopicName(topicName)) {
                "Imported publications require resolved valid topic names"
            }
            require(original.expiryInterval >= 0 && original.retryCount >= 0 &&
                original.lastSendAt >= 0 && original.createdAt >= 0) {
                "Invalid imported inflight millisecond expiry or retry metadata"
            }
            digest.value(original.messageId)
            digest.value(qos)
            digest.value(original.actualTopic)
            digest.value(original.expiryInterval)
            digest.value(original.retryCount)
            digest.value(original.lastSendAt)
            digest.value(original.createdAt)
            digest.value(status.name)
            digest.value(publicationId)
            digest.value(publicationQos)
            digest.value(duplicate)
            digest.value(retain)
            digest.value(topicName)
            val payload = digest.copiedBytes(buffer.length()) { buffer.bytes }
            val properties = importedProperties(sourceProperties, request.protocolVersion, inbound, digest)
            SerializableInflightMessage(original.messageId,
                JsonPublishMessage(publicationId, publicationQos, duplicate, retain,
                    topicName, payload, properties), original.effectiveQos, original.actualTopic,
                original.expiryInterval, original.retryCount, original.lastSendAt, original.createdAt, status)
        }
    }
    val inbound = inflight(inboundInputs, true)
    val outbound = inflight(outboundInputs, false)
    return OfflineSessionImportData(client, request.sessionId, request.protocolVersion, request.expiryIntervalSeconds,
        request.closedAtMillis, expiresAt, subscriptions, inbound, outbound,
        OfflineSessionImportReceipt(request.importId, request.sourceDigest, digest.finish()))
}

private fun importedProperties(properties: MqttProperties?, protocolVersion: Int, inbound: Boolean,
    digest: ImportDigest): JsonArray? {
    // Netty can expose a live values view; detach its membership before counting and encoding.
    val raw = ArrayList<MqttProperties.MqttProperty<*>>()
    properties?.listAll()?.forEach { property ->
        digest.requireAvailable((raw.size.toLong() + 1) * 5)
        raw.add(property)
    }
    if (raw.isEmpty()) {
        digest.value(null)
        return null
    }
    require(protocolVersion == 5) { "Imported MQTT 3.1.1 PUBLISH cannot contain properties" }
    val count = raw.sumOf { if (it is MqttProperties.UserProperties) it.value().size.toLong() else 1L }
    require(count <= Int.MAX_VALUE) { "Too many imported PUBLISH properties" }
    digest.arrayStart(count.toInt())
    val result = JsonArray()
    val singletonIds = hashSetOf<Int>()
    fun add(id: Int, value: Any, key: String? = null) {
        require(id == 0x26 || id == 0x0B || singletonIds.add(id)) { "Duplicate imported PUBLISH property" }
        val property = JsonObject().put("id", id).put("val", value)
        if (key != null) property.put("key", key)
        digest.value(property)
        result.add(property)
    }
    raw.forEach { property ->
        val id = property.propertyId()
        require(id != 0x23) { "Topic Alias must be removed after independently resolving the legacy topic" }
        when (property) {
            is MqttProperties.IntegerProperty -> {
                val value = property.value()
                require(when (id) {
                    0x01 -> value in 0..1
                    0x02 -> true // Preserve the unsigned 32-bit wire representation.
                    0x0B -> !inbound && value in 1..268435455
                    else -> false
                }) { "Invalid imported integer PUBLISH property" }
                add(id, value)
            }
            is MqttProperties.StringProperty -> {
                val value = property.value()
                require(id in setOf(0x03, 0x08) && validMqttString(value) &&
                    (id != 0x08 || validTopicName(value))) { "Invalid imported string PUBLISH property" }
                add(id, value)
            }
            is MqttProperties.BinaryProperty -> {
                val value = property.value()
                require(id == 0x09 && value.size <= 65535) { "Invalid imported binary PUBLISH property" }
                // Check the expanded Base64 size before allocating its immutable representation.
                digest.requireAvailable(4L * ((value.size.toLong() + 2) / 3) + 32)
                add(id, Base64.getEncoder().encodeToString(value))
            }
            is MqttProperties.UserProperties -> {
                require(id == 0x26) { "Invalid imported user property identifier" }
                property.value().forEach { pair ->
                    require(validMqttString(pair.key) && validMqttString(pair.value)) { "Invalid imported user property" }
                    add(id, pair.value, pair.key)
                }
            }
            is MqttProperties.UserProperty -> {
                val pair = property.value()
                require(id == 0x26 && validMqttString(pair.key) && validMqttString(pair.value)) {
                    "Invalid imported user property"
                }
                add(id, pair.value, pair.key)
            }
            else -> throw IllegalArgumentException("Unsupported imported PUBLISH property type")
        }
    }
    return result
}

private fun validMqttString(value: String): Boolean = '\u0000' !in value && utf8Length(value) in 0L..65535L

private fun validTopicName(value: String): Boolean = value.isNotEmpty() &&
    '+' !in value && '#' !in value && validMqttString(value)

private fun validTopicFilter(value: String): Boolean {
    if (value.isEmpty() || !validMqttString(value)) return false
    val filter = if (value.startsWith("\$share/")) {
        val groupEnd = value.indexOf('/', 7)
        if (groupEnd < 8) return false
        val group = value.substring(7, groupEnd)
        if ('+' in group || '#' in group) return false
        value.substring(groupEnd + 1).takeIf { it.isNotEmpty() } ?: return false
    } else value
    val levels = filter.split('/')
    return levels.withIndex().all { (index, level) ->
        when {
            level == "#" -> index == levels.lastIndex
            level == "+" -> true
            else -> '+' !in level && '#' !in level
        }
    }
}

/** Returns -1 for malformed UTF-16, rather than silently encoding replacement characters. */
private fun utf8Length(value: String): Long {
    var bytes = 0L
    var index = 0
    while (index < value.length) {
        val character = value[index++]
        bytes += when {
            character.code < 0x80 -> 1
            character.code < 0x800 -> 2
            Character.isHighSurrogate(character) -> {
                if (index == value.length || !Character.isLowSurrogate(value[index++])) return -1
                4
            }
            Character.isLowSurrogate(character) -> return -1
            else -> 3
        }
    }
    return bytes
}

/** Fixed ordered fields with typed, length-delimited values; JSON object keys alone are sorted. */
private class ImportDigest {
    private val digest = MessageDigest.getInstance("SHA-256")
    private val output = DataOutputStream(DigestOutputStream(OutputStream.nullOutputStream(), digest))
    private var remaining = MAX_IMPORT_BYTES.toLong()

    fun requireAvailable(bytes: Long) {
        require(bytes in 0..remaining) { "Offline import exceeds the $MAX_IMPORT_BYTES byte limit" }
    }

    private fun reserve(bytes: Long) {
        requireAvailable(bytes)
        remaining -= bytes
    }

    fun arrayStart(size: Int) {
        reserve(5)
        output.writeByte(6)
        output.writeInt(size)
        // Each property object needs at least its type tag and field count.
        requireAvailable(size.toLong() * 5)
    }

    fun copiedBytes(size: Int, copy: () -> ByteArray): ByteArray {
        reserve(5L + size)
        output.writeByte(5)
        output.writeInt(size)
        return copy().also {
            require(it.size == size) { "Imported payload changed while being copied" }
            output.write(it)
        }
    }

    fun value(entry: Any?) {
        when (entry) {
            null -> { reserve(1); output.writeByte(0) }
            is Boolean -> { reserve(2); output.writeByte(1); output.writeBoolean(entry) }
            is Int -> { reserve(5); output.writeByte(2); output.writeInt(entry) }
            is Long -> { reserve(9); output.writeByte(3); output.writeLong(entry) }
            is String -> {
                val size = utf8Length(entry)
                require(size >= 0) { "Imported text contains malformed Unicode" }
                reserve(5 + size)
                output.writeByte(4)
                output.writeInt(size.toInt())
                output.write(entry.toByteArray(Charsets.UTF_8))
            }
            is ByteArray -> { reserve(5L + entry.size); output.writeByte(5); output.writeInt(entry.size); output.write(entry) }
            is JsonArray -> { arrayStart(entry.size()); entry.forEach(::value) }
            is JsonObject -> {
                reserve(5)
                output.writeByte(7)
                val keys = entry.fieldNames().sorted()
                output.writeInt(keys.size)
                keys.forEach { key -> value(key); value(entry.getValue(key)) }
            }
            else -> throw IllegalArgumentException("Unsupported imported property value type")
        }
    }

    fun finish(): String {
        output.flush()
        return HexFormat.of().formatHex(digest.digest())
    }
}

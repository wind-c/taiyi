package com.wind.taiyi.e2e.session

import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.OfflineSessionImport
import com.wind.taiyi.storage.OfflineSessionImportInventory
import com.wind.taiyi.storage.OfflineSessionImportReceipt
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.storage.ignite.IgniteOwnedSessionStorage
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import java.nio.file.Path

/** Real storage transaction crash boundaries, followed by a fresh broker CONNECT. */
object OfflineSessionImportTestNode {
    enum class KillPoint(val committed: Boolean) {
        BEFORE_COMMIT(false),
        AFTER_COMMIT_BEFORE_RETURN(true),
        AFTER_RECEIPT(true)
    }

    @JvmStatic
    fun main(args: Array<String>) {
        require(args.size == 6) { "Expected mode, kill point, directory, nonce and two ports" }
        val mode = args[0]
        require(mode == "write" || mode == "recover")
        val point = KillPoint.valueOf(args[1])
        val directory = Path.of(args[2])
        val nonce = args[3]
        val configuration = SessionProcessTestSupport.configuration(
            directory.resolve("ignite-work"), args[4].toInt(), args[5].toInt(), "offline-import-process")
        val result = Ignition.start(configuration).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            val request = request()
            if (mode == "write") {
                // Finish cache creation before the target write; no completed checkpoint can hide WAL replay.
                storage(ignite)
                SessionProcessTestSupport.disableCheckpoints(ignite)
                val gate = { SessionProcessTestSupport.awaitKill(directory, point.name, nonce) }
                when (point) {
                    KillPoint.BEFORE_COMMIT -> storage(SessionProcessTestSupport.atCommit(ignite, before = gate))
                        .importOfflineSession(request)
                    KillPoint.AFTER_COMMIT_BEFORE_RETURN -> storage(ignite, afterImportDurabilityHook = gate)
                        .importOfflineSession(request)
                    KillPoint.AFTER_RECEIPT -> {
                        val receipt = storage(ignite).importOfflineSession(request)
                        SessionProcessTestSupport.awaitKill(directory, point.name, nonce, receiptJson(receipt))
                    }
                }
                error("Writer must be killed while the real import commit gate is held")
            }
            recover(ignite, request, point)
                .put("pid", ProcessHandle.current().pid()).put("nonce", nonce).put("point", point.name)
                .put("walMode", configuration.dataStorageConfiguration.walMode.name)
        }
        // A successful close is part of recovery; never publish success before the physical node exits.
        SessionProcessTestSupport.publish(directory.resolve("recovered.json"), result)
    }

    private fun recover(ignite: Ignite, request: OfflineSessionImport, point: KillPoint): JsonObject {
        val store = storage(ignite)
        val recoveredReceipt = if (point.committed) store.verifyOfflineSessionImport(request) else {
            val failure = runCatching { store.verifyOfflineSessionImport(request) }.exceptionOrNull()
            check(failure is IllegalStateException) { "An uncommitted import must have no verifiable header: $failure" }
            null
        }
        val initial = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite,
            recoveredReceipt?.let { mapOf(request.client.id to it) } ?: emptyMap())
        checkInventory(initial, point.committed)

        // An uncommitted transaction can be retried; committed transactions return the original provenance.
        val receipt = store.importOfflineSession(request)
        check(recoveredReceipt == null || recoveredReceipt == receipt) { "Retry changed the recovered receipt" }
        checkReceipt(receipt, request)
        check(store.verifyOfflineSessionImport(request) == receipt)
        val beforeRetry = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))
        checkInventory(beforeRetry, true)
        check(store.importOfflineSession(request) == receipt) { "Retry must be idempotent" }
        check(store.verifyOfflineSessionImport(request) == receipt) { "Retry must preserve every imported field" }
        val afterRetry = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))
        check(afterRetry == beforeRetry) { "Retry changed the physical inventory" }

        val conflict = runCatching {
            store.importOfflineSession(request.copy(sourceDigest = "cd".repeat(32)))
        }.exceptionOrNull()
        check(conflict is IllegalStateException) { "Conflicting provenance must be rejected: $conflict" }
        check(store.verifyOfflineSessionImport(request) == receipt) { "Conflicting retry changed imported fields" }
        val afterConflict = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, mapOf(request.client.id to receipt))
        check(afterConflict == beforeRetry) { "Conflicting retry changed physical inventory" }

        val network = OfflineSessionImportNetworkRecovery.verify(ignite, request)
        return JsonObject().put("committed", point.committed).put("initialInventory", inventoryJson(initial))
            .put("receipt", receiptJson(receipt)).put("beforeRetryInventory", inventoryJson(beforeRetry))
            .put("afterRetryInventory", inventoryJson(afterRetry)).put("afterConflictInventory", inventoryJson(afterConflict))
            .put("retryIdempotent", true).put("conflictRejected", true).put("cleanupRecords", 0L).put("willRecords", 0L)
            .put("network", network)
    }

    private fun storage(ignite: Ignite, afterImportDurabilityHook: (() -> Unit)? = null): IgniteOwnedSessionStorage =
        CacheConfigurations.fromJson(JsonObject()).ownedSessions.let { config ->
            IgniteOwnedSessionStorage(ignite, config.headers, config.subscriptions, config.inflight, config.cleanup,
                config.publications, afterImportDurabilityHook = afterImportDurabilityHook)
        }

    private fun checkInventory(inventory: OfflineSessionImportInventory, imported: Boolean) {
        check(inventory.headers == if (imported) 1L else 0L)
        check(inventory.subscriptions == if (imported) 2L else 0L)
        check(inventory.inbound == 0L)
        check(inventory.outbound == if (imported) 2L else 0L)
    }

    private fun checkReceipt(receipt: OfflineSessionImportReceipt, request: OfflineSessionImport) {
        check(receipt.importId == request.importId && receipt.sourceDigest == request.sourceDigest)
        check(receipt.dataDigest.matches(Regex("[0-9a-f]{64}")))
    }

    fun receiptJson(receipt: OfflineSessionImportReceipt) = JsonObject().put("importId", receipt.importId)
        .put("sourceDigest", receipt.sourceDigest).put("dataDigest", receipt.dataDigest)

    private fun inventoryJson(inventory: OfflineSessionImportInventory) = JsonObject()
        .put("headers", inventory.headers).put("subscriptions", inventory.subscriptions)
        .put("inbound", inventory.inbound).put("outbound", inventory.outbound).put("topologyVersion", inventory.topologyVersion)

    fun request(): OfflineSessionImport {
        val clientId = "offline-import-process-client"
        return OfflineSessionImport(
            importId = "offline-import-process", sourceDigest = "ab".repeat(32),
            client = ClientRecord(clientId, false, "legacy-node", "sensor", "wal-fixture", "1.2.3",
                lastLoginAt = 1_700_000_000_000, lastLeavedAt = 1_700_000_000_500, createdAt = 1_600_000_000_000),
            sessionId = "offline-import-process-session", protocolVersion = 5,
            expiryIntervalSeconds = 0xFFFFFFFFL, closedAtMillis = 1_700_000_001_000, willSettled = true,
            subscriptions = listOf(
                SubscriptionRecord("legacy-a", clientId, "process/recovery/+", 1, "legacy-node", "process",
                    noLocal = true, retainAsPublished = true, retainHandling = 1, createdAt = 1_700_000_000_100,
                    subscriptionIdentifier = 17),
                SubscriptionRecord("legacy-b", clientId, "process/secondary/#", 2, "legacy-node", "process",
                    createdAt = 1_700_000_000_200, subscriptionIdentifier = 23)),
            outbound = listOf(
                message(7, MqttQoS.AT_LEAST_ONCE, InflightStatus.WAITING_FOR_PUBACK,
                    "source/outbound/qos1", "process/recovery/replayed", byteArrayOf(7, 0, -7), 3),
                message(12, MqttQoS.EXACTLY_ONCE, InflightStatus.WAITING_FOR_PUBCOMP,
                    "source/outbound/qos2", "process/secondary/qos2", byteArrayOf(12, 0, -12), 4)))
    }

    private fun message(id: Int, qos: MqttQoS, status: InflightStatus, sourceTopic: String,
                        actualTopic: String, payload: ByteArray, retryCount: Int) = InflightMessage(
        messageId = id,
        message = MqttPublishMessage.create(id, qos, false, true, sourceTopic, Buffer.buffer(payload),
            MqttProperties().apply {
                add(MqttProperties.StringProperty(MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "application/octet-stream"))
            }),
        effectiveQos = qos, actualTopic = actualTopic, expiryInterval = 60_000, retryCount = retryCount,
        lastSendAt = 1_700_000_000_600 + id, createdAt = 1_700_000_000_300 + id, status = status)
}

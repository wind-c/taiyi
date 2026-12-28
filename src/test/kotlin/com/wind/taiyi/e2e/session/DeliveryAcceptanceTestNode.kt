package com.wind.taiyi.e2e.session

import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION
import com.wind.taiyi.config.PublicationCapacityConfig
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.PublicationDeliveryIdentity
import com.wind.taiyi.storage.PublicationDeliveryResult
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionOutboundCapacityExceededException
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.storage.ignite.IgniteOwnedSessionStorage
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import java.nio.file.Files
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.atomic.AtomicBoolean

/** Native target-acceptance transaction gates; the recovery JVM uses only public storage operations. */
object DeliveryAcceptanceTestNode {
    enum class KillPoint(val committed: Boolean) {
        BEFORE_COMMIT(false),
        AFTER_COMMIT_BEFORE_RETURN(true)
    }

    const val SOURCE_ID = "delivery-process-source"
    const val TARGET_A_ID = "delivery-process-target-a"
    const val TARGET_B_ID = "delivery-process-target-b"
    const val TARGET_B_PACKET_ID = 202
    private const val NODE_ID = "delivery-acceptance-process"
    private const val TOPIC = "delivery/process/value"
    private const val LEASE_MILLIS = 10_000L

    @JvmStatic
    fun main(args: Array<String>) {
        require(args.size == 6 || args.size == 7 && args[6] == "outbound-budget") {
            "Expected mode, kill point, directory, nonce, two ports and optional outbound-budget scenario"
        }
        val budgeted = args.size == 7
        val mode = args[0]
        require(mode == "write" || mode == "recover")
        val point = KillPoint.valueOf(args[1])
        val directory = Path.of(args[2])
        val nonce = args[3]
        val configuration = SessionProcessTestSupport.configuration(directory.resolve("ignite-work"),
            args[4].toInt(), args[5].toInt(), NODE_ID)
        val result = Ignition.start(configuration).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            if (mode == "write") write(ignite, directory, nonce, point, budgeted)
            recover(ignite, directory, nonce, point, budgeted)
                .put("pid", ProcessHandle.current().pid()).put("nonce", nonce).put("point", point.name)
                .put("walMode", configuration.dataStorageConfiguration.walMode.name)
        }
        SessionProcessTestSupport.publish(directory.resolve("recovered.json"), result)
    }

    private fun write(ignite: Ignite, directory: Path, nonce: String, point: KillPoint, budgeted: Boolean): Nothing {
        val now = System.currentTimeMillis()
        val clock = fixedClock(now)
        val store = storage(ignite, clock, budgeted)
        SessionProcessTestSupport.disableCheckpoints(ignite)
        val source = connect(store, ignite, SOURCE_ID, "write-$nonce")
        val targetAOwner = connect(store, ignite, TARGET_A_ID, "write-$nonce")
        val targetBOwner = connect(store, ignite, TARGET_B_ID, "write-$nonce")
        subscribe(store, targetAOwner, 17)
        subscribe(store, targetBOwner, 23)
        val publication = releaseAndClaim(store, source, 42, nonce, now)
        val targetA = PublicationDeliveryTarget(TARGET_A_ID, targetAOwner.sessionId, 1, false, listOf(17))
        val targetB = PublicationDeliveryTarget(TARGET_B_ID, targetBOwner.sessionId, 1, false, listOf(23))
        check(store.preparePublicationDeliveries(publication, listOf(targetA, targetB)) == listOf(targetA, targetB))
        check(store.acceptPublicationDelivery(publication, targetA, targetAOwner,
            outbound(publication, targetA, 101)) == PublicationDeliveryResult.ACCEPTED)
        check(store.removeInflight(targetAOwner, InflightDirection.OUTBOUND, 101))
        check(store.snapshot(targetAOwner).outbound.isEmpty())
        val provenance = JsonObject().put("publicationId", publication.publicationId)
            .put("claimId", publication.claimId).put("attempt", publication.attempt)
            .put("leaseUntilMillis", publication.leaseUntilMillis)
            .put("sourceOwner", SessionOwnerJson.encode(source))
            .put("targetAOwner", SessionOwnerJson.encode(targetAOwner))
            .put("targetBOwner", SessionOwnerJson.encode(targetBOwner))
            .put("targetA", targetJson(targetA)).put("targetB", targetJson(targetB))
        if (budgeted) provenance.put("maxOutboundBytesPerSession", 1024L)
        SessionProcessTestSupport.publish(directory.resolve("delivery.json"), provenance)

        // Cache/control initialization also commits; arm only the target B operation itself.
        val armed = AtomicBoolean(false)
        val gate = {
            if (armed.get()) SessionProcessTestSupport.awaitKill(directory, point.name, nonce, provenance)
        }
        val instrumented = when (point) {
            KillPoint.BEFORE_COMMIT -> SessionProcessTestSupport.atCommit(ignite, before = gate)
            KillPoint.AFTER_COMMIT_BEFORE_RETURN -> SessionProcessTestSupport.atCommit(ignite, after = gate)
        }
        val gatedStore = storage(instrumented, clock, budgeted)
        armed.set(true)
        gatedStore.acceptPublicationDelivery(publication, targetB, targetBOwner,
            outbound(publication, targetB, TARGET_B_PACKET_ID))
        error("The parent must terminate the writer while the native target B commit gate is held")
    }

    private fun recover(ignite: Ignite, directory: Path, nonce: String, point: KillPoint, budgeted: Boolean): JsonObject {
        val provenance = JsonObject(Files.readString(directory.resolve("delivery.json")))
        if (budgeted) check(provenance.getLong("maxOutboundBytesPerSession") == 1024L)
        // Advance the injected storage clock beyond the crashed dispatcher's lease without a wall-clock wait.
        val now = provenance.getLong("leaseUntilMillis") + 1
        val store = storage(ignite, fixedClock(now), budgeted)
        val sourceBefore = SessionOwnerJson.decode(provenance.getJsonObject("sourceOwner"))
        val targetABefore = SessionOwnerJson.decode(provenance.getJsonObject("targetAOwner"))
        val targetBBefore = SessionOwnerJson.decode(provenance.getJsonObject("targetBOwner"))
        val targetA = target(provenance.getJsonObject("targetA"))
        val targetB = target(provenance.getJsonObject("targetB"))
        check(store.snapshot(targetABefore).outbound.isEmpty()) { "The committed target A ACK was lost" }
        val beforeReconnect = store.snapshot(targetBBefore).outbound
        check(beforeReconnect.map { it.messageId } == if (point.committed) listOf(TARGET_B_PACKET_ID) else emptyList<Int>()) {
            "Target B progress and outbound did not recover atomically at $point"
        }
        val source = reconnect(store, ignite, sourceBefore, nonce, now)
        val targetAOwner = reconnect(store, ignite, targetABefore, nonce, now)
        val targetBOwner = reconnect(store, ignite, targetBBefore, nonce, now)
        val publication = claim(store, now)
        check(publication.publicationId == provenance.getString("publicationId"))
        check(publication.claimId != provenance.getString("claimId"))
        check(publication.attempt > provenance.getInteger("attempt"))

        subscribe(store, targetAOwner, 97)
        subscribe(store, targetBOwner, 99)
        val changedCandidates = listOf(targetA.copy(subscriptionIdentifiers = listOf(97)),
            targetB.copy(effectiveQos = 2, isRetain = true, subscriptionIdentifiers = listOf(99)))
        val pending = requireNotNull(store.preparePublicationDeliveries(publication, changedCandidates))
        check(pending == if (point.committed) emptyList<PublicationDeliveryTarget>() else listOf(targetB)) {
            "Recovery must retain the original plan and only retry targets without a committed acceptance"
        }
        check(store.acceptPublicationDelivery(publication, targetA, targetAOwner,
            outbound(publication, targetA, 301)) == PublicationDeliveryResult.ALREADY_ACCEPTED)
        check(store.snapshot(targetAOwner).outbound.isEmpty()) { "The ACKed target A was admitted twice" }
        if (point.committed) {
            check(store.acceptPublicationDelivery(publication, targetB, targetBOwner,
                outbound(publication, targetB, 302)) == PublicationDeliveryResult.ALREADY_ACCEPTED)
        } else {
            check(!store.completePublication(publication, now)) { "An unfinished target must block completion" }
            check(store.acceptPublicationDelivery(publication, pending.single(), targetBOwner,
                outbound(publication, targetB, TARGET_B_PACKET_ID)) == PublicationDeliveryResult.ACCEPTED)
        }
        val accepted = requireNotNull(store.getInflight(targetBOwner, InflightDirection.OUTBOUND, TARGET_B_PACKET_ID))
        verifyOutbound(accepted, publication, targetB, nonce)
        check(store.snapshot(targetBOwner).outbound.size == 1) { "Recovery allocated an extra target B packet identifier" }
        val budgetReport = if (budgeted) {
            val beforeRefusal = outboundObservations(store, targetBOwner)
            val fullBudget = ordinaryOutbound(401, ByteArray(958) { 'A'.code.toByte() }, now)
            val refused = runCatching { store.saveInflight(targetBOwner, InflightDirection.OUTBOUND, fullBudget) }.exceptionOrNull()
            check(refused is SessionOutboundCapacityExceededException) {
                "Recovered target acceptance must still consume capacity before its ACK; got $refused"
            }
            val afterRefusal = outboundObservations(store, targetBOwner)
            check(afterRefusal == beforeRefusal) { "A refused ordinary outbound changed accepted work" }
            val duplicate = store.acceptPublicationDelivery(publication, targetB, targetBOwner,
                outbound(publication, targetB, 303))
            check(duplicate == PublicationDeliveryResult.ALREADY_ACCEPTED)
            val afterDuplicate = outboundObservations(store, targetBOwner)
            check(afterDuplicate == beforeRefusal) { "Duplicate delivery charged or replaced the recovered outbound" }
            JsonObject().put("maxOutboundBytesPerSession", 1024L)
                .put("beforeReconnect", JsonArray(beforeReconnect.map(::outboundObservation)))
                .put("acceptedBeforeRefusal", beforeRefusal)
                .put("refusedPacketId", fullBudget.messageId).put("refusedPayloadBytes", 958)
                .put("refusalType", refused.javaClass.simpleName).put("afterRefusal", afterRefusal)
                .put("duplicateResult", duplicate.name).put("afterDuplicate", afterDuplicate)
        } else null
        check(store.preparePublicationDeliveries(publication, changedCandidates) == emptyList<PublicationDeliveryTarget>())
        check(store.completePublication(publication, now))
        check(store.preparePublicationDeliveries(publication, changedCandidates) == null)
        check(store.acceptPublicationDelivery(publication, targetB, targetBOwner, accepted) == PublicationDeliveryResult.STALE)
        val afterCompletion = requireNotNull(store.getInflight(targetBOwner, InflightDirection.OUTBOUND, TARGET_B_PACKET_ID))
        verifyOutbound(afterCompletion, publication, targetB, nonce)

        // Two slots per source bucket: a second two-target plan proves completion released its progress quota.
        val following = releaseAndClaim(store, source, 43, nonce, now)
        val followingTargets = listOf(targetA, targetB).map { it.copy(effectiveQos = 0) }
        check(store.preparePublicationDeliveries(following, followingTargets) == followingTargets)
        check(store.acceptPublicationDelivery(following, followingTargets[0], targetAOwner, null) == PublicationDeliveryResult.ACCEPTED)
        check(store.acceptPublicationDelivery(following, followingTargets[1], targetBOwner, null) == PublicationDeliveryResult.ACCEPTED)
        check(store.completePublication(following, now))
        verifyOutbound(requireNotNull(store.getInflight(targetBOwner, InflightDirection.OUTBOUND, TARGET_B_PACKET_ID)),
            publication, targetB, nonce)
        check(store.removeInflight(targetBOwner, InflightDirection.OUTBOUND, TARGET_B_PACKET_ID))
        check(store.snapshot(targetBOwner).outbound.isEmpty())
        budgetReport?.let { report ->
            report.put("afterAcceptedACK", outboundObservations(store, targetBOwner))
            // This independent literal record costs exactly 1024 logical bytes: 958 payload,
            // one-byte original/effective topics and the contract's 64-byte fixed charge.
            val fullBudget = ordinaryOutbound(401, ByteArray(958) { 'A'.code.toByte() }, now)
            store.saveInflight(targetBOwner, InflightDirection.OUTBOUND, fullBudget)
            val fullBudgetRecords = outboundObservations(store, targetBOwner)
            check(fullBudgetRecords == JsonArray(listOf(outboundObservation(fullBudget))))
            val extra = ordinaryOutbound(402, byteArrayOf(), now)
            val refused = runCatching { store.saveInflight(targetBOwner, InflightDirection.OUTBOUND, extra) }.exceptionOrNull()
            check(refused is SessionOutboundCapacityExceededException) { "An exact-full session admitted another record: $refused" }
            val afterRefusal = outboundObservations(store, targetBOwner)
            check(afterRefusal == fullBudgetRecords)
            check(store.removeInflight(targetBOwner, InflightDirection.OUTBOUND, fullBudget.messageId))
            val finalRecords = outboundObservations(store, targetBOwner)
            check(finalRecords.size() == 0)
            report.put("fullBudgetRecords", fullBudgetRecords).put("extraPacketId", extra.messageId)
                .put("extraPayloadBytes", 0).put("extraRefusalType", refused.javaClass.simpleName)
                .put("afterFullBudgetRefusal", afterRefusal).put("finalRecords", finalRecords)
        }
        return JsonObject().put("committed", point.committed)
            .put("publicationId", publication.publicationId).put("attempt", publication.attempt)
            .put("pending", JsonArray(pending.map(::targetJson)))
            .put("initialBPacketIds", JsonArray(beforeReconnect.map { it.messageId }))
            .put("targetAOutboundCount", store.snapshot(targetAOwner).outbound.size)
            .put("targetBPacketId", afterCompletion.messageId)
            .put("targetBIdentity", identityJson(requireNotNull(afterCompletion.deliveryIdentity)))
            .put("targetBOwner", SessionOwnerJson.encode(targetBOwner))
            .put("completionPreservedOutbound", true).put("targetSlotsReused", true)
            .apply { budgetReport?.let { put("outboundBudget", it) } }
    }

    private fun reconnect(store: OwnedSessionStorage, ignite: Ignite, previous: SessionOwner, nonce: String,
        now: Long): SessionOwner {
        check(store.compensateOwnerFailure(previous, now))
        val connected = store.activate(store.beginConnect(request(ignite, previous.clientId, "recover-$nonce")))
        check(connected.sessionPresent && connected.owner.sessionId == previous.sessionId)
        check(connected.owner.epoch > previous.epoch && connected.owner.nodeBootId != previous.nodeBootId)
        return connected.owner
    }

    private fun connect(store: OwnedSessionStorage, ignite: Ignite, clientId: String, connection: String) =
        store.activate(store.beginConnect(request(ignite, clientId, connection))).owner

    private fun request(ignite: Ignite, clientId: String, connection: String) = SessionConnectRequest(
        clientId, NODE_ID, ignite.cluster().localNode().id(), "$connection-$clientId", 5, false, 0xFFFFFFFFL)

    private fun subscribe(store: OwnedSessionStorage, owner: SessionOwner, identifier: Int) =
        store.subscribe(owner, listOf(SubscriptionRecord("${owner.clientId}:$TOPIC", owner.clientId, TOPIC, 1,
            NODE_ID, "delivery", subscriptionIdentifier = identifier)))

    private fun releaseAndClaim(store: OwnedSessionStorage, owner: SessionOwner, packetId: Int, nonce: String,
        now: Long): DurablePublication {
        val receipt = store.receiveInboundQos2(owner, packetId,
            JsonPublishMessage(packetId, 2, false, false, TOPIC, payload(nonce)), PublicationExtensions.EMPTY)
        val released = requireNotNull(store.releaseInboundQos2(owner, packetId, receipt.exchangeId))
        return claim(store, now).also { check(it.publicationId == released.publicationId) }
    }

    private fun claim(store: OwnedSessionStorage, now: Long) = store.openMaintenance().use {
        it.claimDuePublications(now, 1_000, 8, LEASE_MILLIS).items.single()
    }

    private fun outbound(publication: DurablePublication, target: PublicationDeliveryTarget, packetId: Int) = InflightMessage(
        packetId, MqttPublishMessage.create(packetId, MqttQoS.valueOf(target.effectiveQos), false, target.isRetain,
            TOPIC, Buffer.buffer(publication.publication.payload), MqttProperties().apply {
                target.subscriptionIdentifiers.forEach { add(MqttProperties.IntegerProperty(0x0B, it)) }
            }), MqttQoS.valueOf(target.effectiveQos), TOPIC, status = InflightStatus.WAITING_FOR_PUBACK,
        createdAt = publication.expiryStartedAtMillis, lastSendAt = publication.firstPublishedAtMillis,
        deliveryIdentity = PublicationDeliveryIdentity(publication.publicationId, target.clientId, target.sessionId))

    private fun verifyOutbound(message: InflightMessage, publication: DurablePublication, target: PublicationDeliveryTarget,
        nonce: String) {
        check(message.messageId == TARGET_B_PACKET_ID && message.effectiveQos == MqttQoS.AT_LEAST_ONCE)
        check(message.status == InflightStatus.WAITING_FOR_PUBACK && message.actualTopic == TOPIC)
        check(message.message.payload().bytes.contentEquals(payload(nonce)))
        check(message.deliveryIdentity == PublicationDeliveryIdentity(publication.publicationId, TARGET_B_ID, target.sessionId))
        check(message.message.properties().listAll().filter { it.propertyId() == 0x0B }
            .map { (it as MqttProperties.IntegerProperty).value() } == listOf(23))
    }

    private fun ordinaryOutbound(packetId: Int, payload: ByteArray, now: Long) = InflightMessage(
        packetId, MqttPublishMessage.create(packetId, MqttQoS.AT_LEAST_ONCE, false, false,
            "a", Buffer.buffer(payload), null), MqttQoS.AT_LEAST_ONCE, "a",
        createdAt = now, lastSendAt = now, status = InflightStatus.WAITING_FOR_PUBACK)

    private fun outboundObservations(store: OwnedSessionStorage, owner: SessionOwner) =
        JsonArray(store.snapshot(owner).outbound.map(::outboundObservation))

    private fun outboundObservation(message: InflightMessage) = JsonObject()
        .put("packetId", message.messageId).put("qos", message.effectiveQos.value())
        .put("status", message.status.name).put("topic", message.message.topicName()).put("actualTopic", message.actualTopic)
        .put("payload", message.message.payload().toString(Charsets.UTF_8))
        .put("properties", JsonPublishMessage.from(message.message).properties)
        .put("deliveryIdentity", message.deliveryIdentity?.let(::identityJson))
        .put("createdAt", message.createdAt).put("lastSendAt", message.lastSendAt).put("retryCount", message.retryCount)
        .put("expiresAtMillis", message.expiresAtMillis)

    private fun storage(ignite: Ignite, clock: Clock, budgeted: Boolean): IgniteOwnedSessionStorage =
        CacheConfigurations.fromJson(JsonObject()).ownedSessions.let { config ->
            IgniteOwnedSessionStorage(ignite, config.headers, config.subscriptions, config.inflight, config.cleanup,
                config.publications, clock, publicationCapacity = PublicationCapacityConfig(maxDeliveryTargetSlots = 128),
                maxOutboundBytesPerSession = if (budgeted) 1024L else DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION)
        }

    private fun fixedClock(millis: Long) = Clock.fixed(Instant.ofEpochMilli(millis), ZoneOffset.UTC)
    private fun payload(nonce: String) = "delivery-$nonce".toByteArray(Charsets.UTF_8)
    private fun targetJson(target: PublicationDeliveryTarget) = JsonObject().put("clientId", target.clientId)
        .put("sessionId", target.sessionId).put("effectiveQos", target.effectiveQos).put("isRetain", target.isRetain)
        .put("subscriptionIdentifiers", JsonArray(target.subscriptionIdentifiers))
    private fun target(json: JsonObject) = PublicationDeliveryTarget(json.getString("clientId"), json.getString("sessionId"),
        json.getInteger("effectiveQos"), json.getBoolean("isRetain"), json.getJsonArray("subscriptionIdentifiers").map { it as Int })
    private fun identityJson(identity: PublicationDeliveryIdentity) = JsonObject().put("publicationId", identity.publicationId)
        .put("targetClientId", identity.targetClientId).put("targetSessionId", identity.targetSessionId)
}

package com.wind.taiyi.storage

import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.MqttPropertiesJson
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.PublicationExtensions
import io.netty.handler.codec.mqtt.MqttProperties
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.MqttWill
import java.io.Serializable
import java.util.Base64
import java.util.UUID

/** Session identity survives reconnects; connection ownership changes on each activation. */
data class SessionOwner(
    val clientId: String,
    val sessionId: String,
    val epoch: Long,
    val nodeId: String,
    val nodeBootId: UUID,
    val connectionId: String
) : Serializable

data class SessionIdentity(val clientId: String, val sessionId: String)

/** CQ consumers need only this projection to detect changes in routable ownership. */
interface SessionRoutingHeader {
    val owner: SessionOwner?
    val online: Boolean
    val persistentSubscriptions: Boolean
}

data class SessionConnectRequest(
    val clientId: String,
    val nodeId: String,
    val nodeBootId: UUID,
    val connectionId: String,
    val protocolVersion: Int,
    val cleanStart: Boolean,
    val expiryIntervalSeconds: Long,
    val will: SessionWillSpec? = null
) : Serializable

/** Publication expiry remains an interval until publication actually begins. */
data class SessionWillSpec(
    val publication: JsonPublishMessage,
    val delayIntervalSeconds: Long = 0
) : Serializable {
    init {
        require(delayIntervalSeconds in 0..0xFFFFFFFFL) { "Will delay must be an unsigned 32-bit interval" }
        require(publication.messageId == 0 && !publication.isDup && publication.qosLevel in 0..2) {
            "Will publication must have an unassigned packet identifier, DUP=false and valid QoS"
        }
        validatePublication(publication)
    }

    companion object {
        internal fun validatePublication(publication: JsonPublishMessage) {
            require(validTopic(publication.topicName)) { "Publication requires a valid resolved MQTT topic name" }
            require(publication.properties?.all {
                it is JsonObject && validProperty(it)
            } != false) { "Publication contains an invalid PUBLISH property" }
        }

        private fun validString(value: String): Boolean = '\u0000' !in value &&
            Charsets.UTF_8.newEncoder().canEncode(value) && value.toByteArray(Charsets.UTF_8).size <= 65535

        private fun validTopic(value: String): Boolean = value.isNotEmpty() &&
            '+' !in value && '#' !in value && validString(value)

        private fun validProperty(property: JsonObject): Boolean {
            val value = property.getValue("val")
            return when (property.getValue("id")) {
                0x01 -> value is Int && value in 0..1
                0x02 -> value is Int // unsigned 32-bit wire representation
                0x03 -> value is String && validString(value)
                0x08 -> value is String && validTopic(value)
                0x09 -> value is String && runCatching { Base64.getDecoder().decode(value).size <= 65535 }.getOrDefault(false)
                0x26 -> {
                    val key = property.getValue("key")
                    key is String && validString(key) && value is String && validString(value)
                }
                else -> false
            }
        }

        fun from(will: MqttWill): SessionWillSpec {
            require(will.isWillFlag) { "Will flag must be set" }
            val properties = will.willProperties ?: MqttProperties.NO_PROPERTIES
            val delay = (properties.getProperty(0x18) as? MqttProperties.IntegerProperty)?.value()
                ?.let(Integer::toUnsignedLong) ?: 0L
            val publishProperties = MqttPropertiesJson.toJson(properties).filter {
                (it as JsonObject).getInteger("id") != 0x18
            }
            return SessionWillSpec(JsonPublishMessage(
                0, will.willQos, false, will.isWillRetain, will.willTopic,
                will.willMessage.bytes, JsonArray(publishProperties)
            ), delay)
        }
    }
}

enum class SessionTerminationCause { NORMAL_DISCONNECT, DISCONNECT_WITH_WILL, CONNECTION_LOST }

/** Durable state of a pending publication. A claim is recoverable after its lease expires. */
enum class WillPublicationState { PENDING, IN_FLIGHT, COMPLETED }

/** Independent of session children: replacing or cleaning a session must not erase its pending Will. */
data class StoredSessionWill(
    val willId: String,
    val sourceOwner: SessionOwner,
    val spec: SessionWillSpec?,
    val closedAtMillis: Long? = null,
    val sessionExpiresAtMillis: Long? = null,
    val publishAtMillis: Long? = null,
    val terminationCause: SessionTerminationCause? = null,
    val publicationState: WillPublicationState = WillPublicationState.PENDING,
    val nextAttemptAtMillis: Long? = null,
    val publicationAttempt: Int = 0,
    val publicationClaimId: String? = null,
    val leaseUntilMillis: Long? = null,
    val firstPublishedAtMillis: Long? = null,
    val completedAtMillis: Long? = null,
    val lastFailureAtMillis: Long? = null
) : Serializable

sealed interface PublicationSource : Serializable {
    data class Will(val willId: String) : PublicationSource
    data class Qos2(val exchangeId: UUID) : PublicationSource
}

/** Stable durable identity and immutable payload handed to a dispatcher. */
data class DurablePublication(
    val publicationId: String,
    val sourceOwner: SessionOwner,
    val publication: JsonPublishMessage,
    val scheduledAtMillis: Long,
    val attempt: Int,
    val claimId: String,
    val leaseUntilMillis: Long,
    val firstPublishedAtMillis: Long,
    val expiryStartedAtMillis: Long,
    val source: PublicationSource,
    val extensions: PublicationExtensions = PublicationExtensions.EMPTY
) : Serializable

/** Identity is independent of the target's packet identifier and connection epoch. */
data class PublicationDeliveryIdentity(
    val publicationId: String,
    val targetClientId: String,
    val targetSessionId: String
) : Serializable

data class PublicationDeliveryTarget(
    val clientId: String,
    val sessionId: String,
    val effectiveQos: Int,
    val isRetain: Boolean,
    val subscriptionIdentifiers: List<Int> = emptyList()
) : Serializable

data class PublicationDeliveryBatchItem(
    val publication: DurablePublication,
    val target: PublicationDeliveryTarget,
    val targetOwner: SessionOwner?,
    val outbound: InflightMessage?,
    val skip: Boolean = false
)

data class InboundQos2ReceiveItem(
    val packetId: Int,
    val publication: JsonPublishMessage,
    val extensions: PublicationExtensions,
    val receivedAtMillis: Long? = null
)

data class PublicationPrepareBatchItem(
    val publication: DurablePublication,
    val candidates: List<PublicationDeliveryTarget>,
    val scope: String = publication.sourceOwner.nodeId
)

enum class PublicationDeliveryResult { ACCEPTED, ALREADY_ACCEPTED, SKIPPED, RETRY, STALE }

enum class InboundQos2State { WAITING, RELEASED }

/** One receive exchange; RELEASED receipts retain identity without retaining the payload. */
data class InboundQos2Receipt(
    val exchangeId: UUID,
    val packetId: Int,
    val sourceOwner: SessionOwner,
    val receivedAtMillis: Long,
    val state: InboundQos2State,
    val publication: JsonPublishMessage?,
    val extensions: PublicationExtensions?,
    val releasedAtMillis: Long? = null,
    val reservedPublicationBytes: Long = 0
) : Serializable

/** A successful release identifies the same durable publication on every retry. */
data class ReleasedPublication(
    val publicationId: String,
    val exchangeId: UUID,
    val sourceOwner: SessionOwner,
    val receivedAtMillis: Long
) : Serializable

/** A pending connection does not acquire the predecessor's right to mutate its session. */
data class SessionConnectClaim(
    val claimId: String,
    val request: SessionConnectRequest,
    val predecessor: SessionOwner?,
    val deadlineAtMillis: Long
) : Serializable

data class SessionSnapshot(
    val owner: SessionOwner,
    val online: Boolean,
    val subscriptions: List<SubscriptionRecord>,
    val inbound: List<InflightMessage> = emptyList(),
    val outbound: List<InflightMessage> = emptyList(),
    val willId: String? = null,
    val receipts: List<InboundQos2Receipt> = emptyList()
)

enum class InflightDirection { INBOUND, OUTBOUND }

/** Processed records include attempted keys whose child record was already absent. */
data class SessionCleanupResult(val processedRecords: Int, val removedRecords: Int, val complete: Boolean)

/** Per-step record budgets include scanned rows and attempted, already-absent child keys. */
data class SessionMaintenanceResult(
    val examinedHeaders: Int,
    val retiredSessions: Int,
    val examinedCleanupEntries: Int,
    val processedRecords: Int,
    val removedRecords: Int,
    val failedRecords: Int,
    val expiredClaims: Int = 0,
    val compensatedOwners: Int = 0,
    val retiredIdentities: List<SessionIdentity> = emptyList()
)

/** Progress of one bounded publication/receipt scan, including rows that cannot be claimed. */
data class PublicationClaimBatch(
    val items: List<DurablePublication>,
    val scanned: Int,
    val scanIncomplete: Boolean
)

/** Claimed work plus the frozen delivery plan per publication, persisted in the claim transaction. */
data class PublicationPreparedClaimBatch(
    val items: List<DurablePublication>,
    val plans: Map<String, List<PublicationDeliveryTarget>?>,
    val scanned: Int,
    val scanIncomplete: Boolean
)

/** A single caller owns this cursor and runs its blocking steps and close on storage workers. */
interface SessionMaintenance : AutoCloseable {
    /** Queue a node-left proof; the next bounded pass compensates matching owners. */
    fun observeNodeFailure(nodeId: String, nodeBootId: UUID, observedAtMillis: Long) = Unit
    /** Scheduling hint only: asks the next claim pass to inspect this publisher's queue first. */
    fun hintPublisher(clientId: String) = Unit
    fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int): SessionMaintenanceResult
    /**
     * Claims due work while examining at most maxScanned rows on this owned, resumable cursor.
     * The scan budget is shared with receipt reclamation. RELEASED receipts expire after 24 hours;
     * completed Will markers are kept for up to 24 hours within a separate retention budget.
     */
    fun claimDuePublications(nowMillis: Long, maxScanned: Int, maxItems: Int, leaseMillis: Long): PublicationClaimBatch =
        throw UnsupportedOperationException("Durable publication dispatch is not supported")
    /** True when this implementation can persist claim-time plans atomically. */
    fun supportsCombinedClaimPrepare(): Boolean = false
    /**
     * Claims up to [maxPerPublisher] consecutive due QoS 2 queue entries per publisher in FIFO order.
     * All claims share the exact bounded scan/item budgets and lease semantics of [claimDuePublications].
     */
    fun claimDuePublicationsOrdered(nowMillis: Long, maxScanned: Int, maxItems: Int, leaseMillis: Long,
        maxPerPublisher: Int): PublicationClaimBatch =
        claimDuePublications(nowMillis, maxScanned, maxItems, leaseMillis)
    /**
     * Claims due work and atomically persists frozen delivery plans computed by [planner] for
     * fast-path QoS 2 publications. Returns null plans for items whose plan persistence failed.
     */
    fun claimAndPreparePublicationsOrdered(nowMillis: Long, maxScanned: Int, maxItems: Int, leaseMillis: Long,
        maxPerPublisher: Int, scope: String,
        planner: (DurablePublication) -> List<PublicationDeliveryTarget>): PublicationPreparedClaimBatch =
        throw UnsupportedOperationException("Combined claim and prepare is not supported")
}

data class ConnectedSession(
    val sessionPresent: Boolean,
    val snapshot: SessionSnapshot
) {
    val owner: SessionOwner get() = snapshot.owner
}

class StaleSessionOwnerException(clientId: String) :
    IllegalStateException("Session owner is no longer current for $clientId")

class PublicationCapacityExceededException(message: String) : IllegalStateException(message)

/** A byte-budget refusal before commit; callers may keep the target connection usable. */
class SessionOutboundCapacityExceededException(message: String) : IllegalStateException(message)

/**
 * Synchronous session operations; callers must use the broker's owned storage worker boundary.
 * Implementations atomically verify the owner and commit the corresponding session mutation.
 */
interface OwnedSessionStorage {
    fun beginConnect(request: SessionConnectRequest): SessionConnectClaim
    /** Caller must first receive the predecessor's exact physical-close acknowledgement. */
    fun confirmHandoff(claim: SessionConnectClaim, predecessor: SessionOwner)
    /**
     * Confirms a predecessor node has left the Ignite membership and compensates its owner
     * atomically. A transport timeout or a missing EventBus handler alone is never proof.
     * Returns false while the exact predecessor incarnation is still a cluster member.
     */
    fun confirmOwnerFailure(claim: SessionConnectClaim, predecessor: SessionOwner): Boolean
    /** Atomically closes an owner proven absent from cluster membership. */
    fun compensateOwnerFailure(owner: SessionOwner, observedAtMillis: Long): Boolean
    fun activate(claim: SessionConnectClaim): ConnectedSession
    fun abandon(claim: SessionConnectClaim)
    fun subscribe(owner: SessionOwner, subscriptions: List<SubscriptionRecord>)
    fun unsubscribe(owner: SessionOwner, topicFilter: String): Boolean
    fun saveInflight(owner: SessionOwner, direction: InflightDirection, message: InflightMessage)
    /** Atomically persists multiple outbound inflight messages for the same active session owner. */
    fun saveInflightBatch(owner: SessionOwner, direction: InflightDirection, messages: List<InflightMessage>) {
        messages.forEach { saveInflight(owner, direction, it) }
    }
    fun getInflight(owner: SessionOwner, direction: InflightDirection, packetId: Int): InflightMessage?
    fun removeInflight(owner: SessionOwner, direction: InflightDirection, packetId: Int): Boolean
    /** Atomically removes multiple outbound inflight messages for the same active session owner. */
    fun removeInflightBatch(owner: SessionOwner, direction: InflightDirection, packetIds: List<Int>): Set<Int> {
        val removed = linkedSetOf<Int>()
        packetIds.forEach { packetId ->
            if (removeInflight(owner, direction, packetId)) removed.add(packetId)
        }
        return removed
    }
    fun receiveInboundQos2(
        owner: SessionOwner,
        packetId: Int,
        publication: JsonPublishMessage,
        extensions: PublicationExtensions,
        receivedAtMillis: Long? = null
    ): InboundQos2Receipt = throw UnsupportedOperationException("Durable QoS 2 receive is not supported")
    /** Atomically persists multiple inbound QoS 2 receipts for the same active publisher. */
    fun receiveInboundQos2Batch(
        owner: SessionOwner,
        items: List<InboundQos2ReceiveItem>
    ): List<InboundQos2Receipt> = items.map { item ->
        receiveInboundQos2(owner, item.packetId, item.publication, item.extensions, item.receivedAtMillis)
    }
    fun getInboundQos2Receipt(owner: SessionOwner, packetId: Int): InboundQos2Receipt? =
        throw UnsupportedOperationException("Durable QoS 2 receive is not supported")
    fun releaseInboundQos2(owner: SessionOwner, packetId: Int, expectedExchangeId: UUID? = null): ReleasedPublication? =
        throw UnsupportedOperationException("Durable QoS 2 release is not supported")
    /** Atomically releases multiple inbound QoS 2 receipts for the same active publisher. */
    fun releaseInboundQos2Batch(owner: SessionOwner, packetIds: List<Int>): List<ReleasedPublication?> =
        packetIds.map { packetId -> releaseInboundQos2(owner, packetId) }
    fun snapshot(owner: SessionOwner): SessionSnapshot
    fun getWill(sourceOwner: SessionOwner, willId: String): StoredSessionWill?
    /**
     * Applies this publication's retained mutation once, atomically with its durable progress.
     * Returns false for a stale claim; a successful retry never overwrites a later topic value.
     */
    fun applyRetainedPublication(publication: DurablePublication): Boolean =
        throw UnsupportedOperationException("Durable retained publication is not supported")
    /** Freezes this node's first plan and returns all unfinished identities; null denotes a stale claim. */
    fun preparePublicationDeliveries(
        publication: DurablePublication,
        candidates: List<PublicationDeliveryTarget>,
        scope: String = publication.sourceOwner.nodeId
    ): List<PublicationDeliveryTarget>? = throw UnsupportedOperationException("Durable publication delivery is not supported")
    /** Freezes delivery plans for multiple claimed publications in one fenced transaction. */
    fun preparePublicationDeliveriesBatch(
        items: List<PublicationPrepareBatchItem>
    ): List<List<PublicationDeliveryTarget>?> = items.map { item ->
        preparePublicationDeliveries(item.publication, item.candidates, item.scope)
    }
    /** Commits target progress and its outbound record together under the exact source claim. */
    fun acceptPublicationDelivery(
        publication: DurablePublication,
        target: PublicationDeliveryTarget,
        targetOwner: SessionOwner?,
        outbound: InflightMessage?
    ): PublicationDeliveryResult = throw UnsupportedOperationException("Durable publication delivery is not supported")
    /** Projects persisted subscription options for offline targets selected by shard routing. */
    fun projectOfflinePublicationTargets(
        publication: DurablePublication,
        sessions: Collection<SessionIdentity>
    ): List<PublicationDeliveryTarget> = emptyList()
    /** Accepts an offline persistent target, assigning its packet identifier inside the ledger transaction. */
    fun acceptOfflinePublicationDelivery(
        publication: DurablePublication,
        target: PublicationDeliveryTarget
    ): PublicationDeliveryResult = acceptPublicationDelivery(publication, target, null, null)
    /** Records a terminal skip under the exact source claim and active target owner. */
    fun skipPublicationDelivery(
        publication: DurablePublication,
        target: PublicationDeliveryTarget,
        targetOwner: SessionOwner
    ): PublicationDeliveryResult = throw UnsupportedOperationException("Durable publication delivery is not supported")
    /** Commits multiple publication deliveries in one fenced transaction; per-item capacity overflow returns RETRY. */
    fun acceptPublicationDeliveryBatch(items: List<PublicationDeliveryBatchItem>): List<PublicationDeliveryResult> =
        items.map { item ->
            if (item.skip) skipPublicationDelivery(item.publication, item.target, requireNotNull(item.targetOwner))
            else acceptPublicationDelivery(item.publication, item.target, item.targetOwner, item.outbound)
        }
    fun completePublication(publication: DurablePublication, completedAtMillis: Long): Boolean =
        throw UnsupportedOperationException("Durable publication completion is not supported")
    /** Completes multiple claimed publications in one fenced transaction. */
    fun completePublicationBatch(publicationsToComplete: List<DurablePublication>, completedAtMillis: Long): List<Boolean> =
        publicationsToComplete.map { completePublication(it, completedAtMillis) }
    fun failPublication(publication: DurablePublication, retryAtMillis: Long, failedAtMillis: Long): Boolean =
        throw UnsupportedOperationException("Durable publication retry is not supported")
    /** Completion and retry always carry the exact lease claim, not only publication identity. */
    fun completeWillPublication(publication: DurablePublication, completedAtMillis: Long): Boolean =
        completePublication(publication, completedAtMillis)
    fun failWillPublication(publication: DurablePublication, retryAtMillis: Long, failedAtMillis: Long): Boolean =
        failPublication(publication, retryAtMillis, failedAtMillis)
    fun updateClient(owner: SessionOwner, record: ClientRecord)
    fun getClient(clientId: String): ClientRecord?
    fun getAllClients(): List<ClientRecord>
    fun currentSubscriptions(
        nodeId: String? = null,
        shardKey: String? = null,
        clientId: String? = null,
        onlineOnly: Boolean = true
    ): List<SubscriptionRecord>
    /** Used to build a routing index or reconcile one changed session. */
    fun persistentSubscriptionFilters(clientId: String? = null): Map<SessionIdentity, Set<String>>

    /** Appends to a closed session, or returns the active owner when reconnect won. */
    fun enqueueOfflineQos1(
        session: SessionIdentity,
        matchingFilters: List<String>,
        publisherId: String,
        publication: JsonPublishMessage,
        expiresAtMillis: Long?
    ): SessionOwner?

    fun currentSubscription(owner: SessionOwner, topicFilter: String): SubscriptionRecord?
    fun hasCompletedDisconnection(owner: SessionOwner): Boolean
    /**
     * Atomically replace outbound state and commit the final connection state once.
     * Null preserves committed outbound state; an empty list clears it. The first successful
     * commit wins: retries with the same current owner do not replay a different snapshot.
     * Callers must drain runtime mutations before submitting the final snapshot.
     */
    fun disconnect(
        owner: SessionOwner,
        finalOutbound: List<InflightMessage>? = null,
        cause: SessionTerminationCause = SessionTerminationCause.CONNECTION_LOST,
        expiryIntervalSeconds: Long? = null
    )
    /**
     * Called after physical close and drain. Finite expiry and Will require the observed network-close
     * time, which can precede this call. Retries preserve the first committed close time.
     */
    fun completeDisconnection(owner: SessionOwner, closedAtMillis: Long? = null)
    /** Delete at most maxRecords children of a logically retired session, never an unretired current session. */
    fun cleanupRetiredSession(clientId: String, sessionId: String, maxRecords: Int): SessionCleanupResult
    fun openMaintenance(): SessionMaintenance
}

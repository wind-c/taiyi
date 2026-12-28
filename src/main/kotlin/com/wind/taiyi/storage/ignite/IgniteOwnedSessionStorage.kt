package com.wind.taiyi.storage.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.common.GlobalConstant
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.MqttPropertiesJson
import com.wind.taiyi.codec.currentMessage
import com.wind.taiyi.codec.isExpired
import com.wind.taiyi.codec.expiresAtMillis
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION
import com.wind.taiyi.config.PublicationCapacityConfig
import com.wind.taiyi.storage.ConnectedSession
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.InboundQos2Receipt
import com.wind.taiyi.storage.InboundQos2ReceiveItem
import com.wind.taiyi.storage.InboundQos2State
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.OfflineSessionImport
import com.wind.taiyi.storage.OfflineSessionImportInventory
import com.wind.taiyi.storage.OfflineSessionImportReceipt
import com.wind.taiyi.storage.SessionConnectClaim
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionCleanupResult
import com.wind.taiyi.storage.SessionMaintenance
import com.wind.taiyi.storage.SessionMaintenanceResult
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionOutboundCapacityExceededException
import com.wind.taiyi.storage.SessionRoutingHeader
import com.wind.taiyi.storage.SessionSnapshot
import com.wind.taiyi.storage.SessionWillSpec
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.storage.StoredSessionWill
import com.wind.taiyi.storage.WillPublicationState
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.PublicationSource
import com.wind.taiyi.storage.PublicationCapacityExceededException
import com.wind.taiyi.storage.PublicationClaimBatch
import com.wind.taiyi.storage.PublicationDeliveryBatchItem
import com.wind.taiyi.storage.PublicationDeliveryIdentity
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.PublicationDeliveryResult
import com.wind.taiyi.storage.PublicationPrepareBatchItem
import com.wind.taiyi.storage.PublicationPreparedClaimBatch
import com.wind.taiyi.storage.ReleasedPublication
import com.wind.taiyi.storage.StaleSessionOwnerException
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.utils.MqttPropertyWrapper.copy
import com.wind.taiyi.utils.MqttPropertyWrapper.setSubscriptionIdentifiers
import com.wind.taiyi.utils.MqttPropertyWrapper.withoutTopicAlias
import com.wind.taiyi.utils.TopicMatcher
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.core.json.jackson.DatabindCodec
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.binary.BinaryObject
import org.apache.ignite.cache.CacheAtomicityMode
import org.apache.ignite.cache.CacheMode
import org.apache.ignite.cache.CacheRebalanceMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.cache.PartitionLossPolicy
import org.apache.ignite.cache.affinity.AffinityKeyMapped
import org.apache.ignite.cache.query.ScanQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.lang.IgniteClosure
import org.apache.ignite.transactions.TransactionConcurrency
import org.apache.ignite.transactions.TransactionIsolation
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.io.OutputStream
import java.time.Clock
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong
import javax.cache.Cache
import javax.cache.expiry.Duration

class IgniteOwnedSessionStorage(
    private val ignite: Ignite,
    private val headerConfig: CacheConfig,
    private val subscriptionConfig: CacheConfig,
    private val inflightConfig: CacheConfig,
    private val cleanupConfig: CacheConfig,
    private val publicationConfig: CacheConfig,
    private val clock: Clock = Clock.systemUTC(),
    private val receiptConfig: CacheConfig = headerConfig.copy(name = RECEIPT_CACHE_NAME),
    private val publicationCapacity: PublicationCapacityConfig = PublicationCapacityConfig(),
    /** Test instrumentation invoked after the WAL barrier and before importOfflineSession returns. */
    private val afterImportDurabilityHook: (() -> Unit)? = null,
    private val durabilityBarrier: (Ignite) -> Unit = IgniteWalDurability::flush,
    private val maxOutboundBytesPerSession: Long = DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION,
    private val quotaLedger: IgniteQuotaLedger? = null
) : OwnedSessionStorage {
    private val logger = LoggerFactory.getLogger(IgniteOwnedSessionStorage::class.java)
    private val lastVerifiedTopologyVersion = AtomicLong(-1L)

    /**
     * Checks the raw header and every indexed child without changing the imported state.
     * Extra physical records still require the migration tool's global inventory. This does not
     * produce COMPLETE or authorize startup; maintenance callers must keep all writers stopped.
     */
    fun verifyOfflineSessionImport(request: OfflineSessionImport): OfflineSessionImportReceipt {
        val data = prepareOfflineSessionImport(request)
        return transaction {
            val clientId = data.client.id
            val expectedHeader = offlineImportHeader(data)
            val actualHeader = checkedHeader(clientId)
            check(actualHeader == expectedHeader &&
                actualHeader?.outboundPacketIds?.toList() == expectedHeader.outboundPacketIds.toList()) {
                "Offline import header verification failed for $clientId: expected=$expectedHeader actual=$actualHeader"
            }
            val sessionId = data.sessionId
            if (sessionId != null) {
                data.subscriptions.forEach { expected ->
                    check(subscriptions.get(SubscriptionKey(clientId, sessionId, expected.topicFilter)) == expected) {
                        "Offline import subscription verification failed for $clientId"
                    }
                }
                fun verifyInflight(direction: InflightDirection, messages: List<SerializableInflightMessage>) {
                    messages.forEach { expected ->
                        val actual = inflight.get(InflightKey(clientId, sessionId, direction, expected.messageId))
                        check(actual != null && actual == expected && importedPropertiesMatch(
                            expected.message.properties, actual.message.properties
                        )) {
                            "Offline import $direction inflight verification failed for $clientId"
                        }
                    }
                }
                verifyInflight(InflightDirection.INBOUND, data.inbound)
                verifyInflight(InflightDirection.OUTBOUND, data.outbound)
            }
            data.receipt
        }
    }

    /** Maintenance-only: does not create a connection owner or bypass migration readiness. */
    fun importOfflineSession(request: OfflineSessionImport): OfflineSessionImportReceipt {
        val data = prepareOfflineSessionImport(request)
        val importedHeader = offlineImportHeader(data)
        val (receipt, mutated) = transaction {
            val clientId = data.client.id
            val previous = checkedHeader(clientId)
            if (previous != null) {
                check(previous.importReceipt == data.receipt) { "Offline import conflicts with existing session data for $clientId" }
                return@transaction data.receipt to false
            }
            val sessionId = data.sessionId
            if (sessionId != null) {
                data.subscriptions.forEach { subscription ->
                    check(subscriptions.putIfAbsent(SubscriptionKey(clientId, sessionId, subscription.topicFilter), subscription)) {
                        "Offline import conflicts with an existing subscription child"
                    }
                }
                data.inbound.forEach { message ->
                    check(inflight.putIfAbsent(InflightKey(clientId, sessionId, InflightDirection.INBOUND, message.messageId), message)) {
                        "Offline import conflicts with an existing inbound child"
                    }
                }
                data.outbound.forEach { message ->
                    check(inflight.putIfAbsent(InflightKey(clientId, sessionId, InflightDirection.OUTBOUND, message.messageId), message)) {
                        "Offline import conflicts with an existing outbound child"
                    }
                }
            }
            // Header, child indexes and provenance become visible in the same physical transaction.
            headers.put(clientId, importedHeader)
            data.receipt to true
        }
        // The transaction commit is only an Ignite acknowledgement in LOG_ONLY mode.
        // Cross the WAL device boundary before acknowledging both a new import and an
        // idempotent retry. The retry case matters when a prior barrier failed after the
        // transaction committed: returning the existing receipt without a second barrier
        // could report success for a record whose WAL write is still only in memory.
        durabilityBarrier(ignite)
        if (mutated) afterImportDurabilityHook?.invoke()
        return receipt
    }

    private fun offlineImportHeader(data: OfflineSessionImportData) = SessionHeader(sessionId = data.sessionId,
        subscriptionFilters = data.subscriptions.mapTo(linkedSetOf()) { it.topicFilter },
        inboundPacketIds = data.inbound.mapTo(linkedSetOf()) { it.messageId },
        outboundPacketIds = data.outbound.mapTo(linkedSetOf()) { it.messageId },
        outboundBytes = outboundTotalBytes(data.outbound, maxOutboundBytesPerSession),
        expiryIntervalSeconds = data.expiryIntervalSeconds, closedAtMillis = data.closedAtMillis,
        expiresAtMillis = data.expiresAtMillis, protocolVersion = data.protocolVersion,
        clientRecord = data.client, importReceipt = data.receipt)

    private fun importedPropertiesMatch(expected: JsonArray?, actual: JsonArray?): Boolean {
        if (expected == null) return actual == null
        if (actual == null || expected.size() != actual.size()) return false
        // Canonical imported properties contain flat objects of Int/String values. Unlike JSON
        // equality, Map equality preserves their numeric types, which the import digest includes.
        return (0 until expected.size()).all { index ->
            val expectedProperty = expected.getValue(index) as? JsonObject ?: return@all false
            val actualProperty = actual.getValue(index) as? JsonObject ?: return@all false
            expectedProperty.map == actualProperty.map
        }
    }

    override fun updateClient(owner: SessionOwner, record: ClientRecord): Unit = transaction {
        val header = requireOwner(owner)
        require(record.id == owner.clientId) { "Client metadata must belong to the current session" }
        val previous = checkNotNull(clientRecord(header))
        headers.put(owner.clientId, header.copy(clientRecord = record.copy(
            isConnected = true, nodeId = owner.nodeId, sessionOwner = owner,
            lastLoginAt = previous.lastLoginAt, lastLeavedAt = previous.lastLeavedAt, createdAt = previous.createdAt
        )))
    }

    override fun getClient(clientId: String): ClientRecord? = transaction {
        checkedHeader(clientId)?.let(::clientRecord)
    }

    override fun getAllClients(): List<ClientRecord> = headerClientIds().mapNotNull(::getClient).sortedBy { it.id }

    override fun currentSubscriptions(nodeId: String?, shardKey: String?, clientId: String?, onlineOnly: Boolean): List<SubscriptionRecord> =
        (clientId?.let(::listOf) ?: headerClientIds()).flatMap { id ->
            transaction {
                val header = checkedHeader(id) ?: return@transaction emptyList()
                val sessionId = header.sessionId ?: return@transaction emptyList()
                val owner = header.owner
                if (nodeId != null && owner?.nodeId != nodeId) return@transaction emptyList()
                if (onlineOnly && header.state != SessionConnectionState.ACTIVE) return@transaction emptyList()
                if (header.state == SessionConnectionState.CLOSED && header.expiresAtMillis?.let { it <= clock.millis() } == true) {
                    return@transaction emptyList()
                }
                header.subscriptionFilters.map { filter ->
                    checkNotNull(subscriptions.get(SubscriptionKey(id, sessionId, filter))) {
                        "Session subscription index is inconsistent"
                    }.also { check(it.sessionOwner == owner) { "Session subscription owner is inconsistent" } }
                }.filter { shardKey == null || it.shardKey == shardKey }
            }
        }

    override fun persistentSubscriptionFilters(clientId: String?): Map<SessionIdentity, Set<String>> = buildMap {
        for (id in clientId?.let(::listOf) ?: headerClientIds()) {
            transaction {
                val header = checkedHeader(id) ?: return@transaction
                val sessionId = header.sessionId ?: return@transaction
                if (header.persistentSubscriptions && header.expiresAtMillis?.let { it <= clock.millis() } != true) {
                    put(SessionIdentity(id, sessionId), header.subscriptionFilters.toSet())
                }
            }
        }
    }

    override fun projectOfflinePublicationTargets(
        publication: DurablePublication,
        sessions: Collection<SessionIdentity>
    ): List<PublicationDeliveryTarget> {
        if (sessions.isEmpty()) return emptyList()
        val now = clock.millis()
        if (publication.isExpired(now)) return emptyList()
        val topic = publication.publication.topicName
        val publisherId = publication.sourceOwner.clientId
        val publicationQos = publication.publication.qosLevel
        val publicationRetain = publication.publication.isRetain
        return transaction {
            buildList {
                for (session in sessions) {
                    val header = checkedHeader(session.clientId) ?: continue
                    if (header.sessionId != session.sessionId || header.retired ||
                        !header.persistentSubscriptions ||
                        header.expiresAtMillis?.let { it <= now } == true) continue
                    val mqtt5 = header.protocolVersion == 5
                    val eligible = header.subscriptionFilters.mapNotNull { filter ->
                        subscriptions.get(SubscriptionKey(session.clientId, session.sessionId, filter))
                    }.filter { record ->
                        TopicMatcher.matches(record.topicFilter, topic) &&
                            (!mqtt5 || !record.noLocal || session.clientId != publisherId)
                    }
                    if (eligible.isEmpty()) continue
                    val maxQos = eligible.maxOf { it.qos }
                    val retain = mqtt5 && publicationRetain && eligible.any { it.retainAsPublished }
                    val identifiers = if (mqtt5) eligible.mapNotNull { it.subscriptionIdentifier }.distinct() else emptyList()
                    add(PublicationDeliveryTarget(session.clientId, session.sessionId,
                        minOf(publicationQos, maxQos), retain, identifiers))
                }
            }
        }
    }

    override fun enqueueOfflineQos1(
        session: SessionIdentity,
        matchingFilters: List<String>,
        publisherId: String,
        publication: JsonPublishMessage,
        expiresAtMillis: Long?
    ): SessionOwner? = transaction {
        val now = clock.millis()
        val header = checkedHeader(session.clientId) ?: return@transaction null
        if (header.sessionId != session.sessionId || header.retired || expiresAtMillis?.let { it <= now } == true) {
            return@transaction null
        }

        val eligible = matchingFilters.filter { it in header.subscriptionFilters && TopicMatcher.matches(it, publication.topicName) }
            .map { filter ->
                checkNotNull(subscriptions.get(SubscriptionKey(session.clientId, session.sessionId, filter)))
            }.filter { header.protocolVersion != 5 || !it.noLocal || session.clientId != publisherId }
        if (eligible.isEmpty()) return@transaction null
        if (header.state == SessionConnectionState.ACTIVE) return@transaction requireNotNull(header.owner)
        if (header.expiryIntervalSeconds == 0L || header.expiresAtMillis?.let { it <= now } == true ||
            eligible.none { it.qos >= 1 }) return@transaction null
        // DRAINING starts after the connection's last outbound write and preserves the committed queue.
        val mqtt5 = header.protocolVersion == 5
        val identifiers = eligible.mapNotNull { it.subscriptionIdentifier }.distinct()
        val properties = if (mqtt5) {
            publication.properties?.let(MqttPropertiesJson::fromJson).let { original ->
                if (identifiers.isEmpty()) original else (original ?: MqttProperties()).apply {
                    setSubscriptionIdentifiers(identifiers)
                }
            }?.let(MqttPropertiesJson::toJson)
        } else null
        val delivery = publication.copy(messageId = 0, qosLevel = 1, isDup = false,
            isRetain = mqtt5 && publication.isRetain && eligible.any { it.retainAsPublished }, properties = properties)
        val stored = SerializableInflightMessage(0, delivery, MqttQoS.AT_LEAST_ONCE, publication.topicName,
            createdAt = now, lastSendAt = now, status = InflightStatus.WAITING_FOR_FIRST_SEND,
            expiresAtMillis = expiresAtMillis)
        val bytes = outboundContentBytes(stored, maxOutboundBytesPerSession)
        val available = if (header.outboundPacketIds.size == 65535 || bytes > maxOutboundBytesPerSession - header.outboundBytes) {
            reclaimExpiredOfflineOutbound(session, header, now)
        } else header
        if (bytes > maxOutboundBytesPerSession - available.outboundBytes) {
            throw SessionOutboundCapacityExceededException("Session outbound byte capacity is exhausted")
        }
        val usedPacketIds = available.outboundPacketIds
        check(usedPacketIds.size < 65535) { "Persistent session has no free packet identifier" }
        val packetId = (0 until 65535).asSequence()
            .map { offset -> (usedPacketIds.size + offset) % 65535 + 1 }
            .first { it !in usedPacketIds }
        val key = InflightKey(session.clientId, session.sessionId, InflightDirection.OUTBOUND, packetId)
        val assigned = stored.copy(messageId = packetId, message = delivery.copy(messageId = packetId))
        check(inflight.putIfAbsent(key, assigned)) { "Session outbound index is inconsistent" }
        headers.put(session.clientId, available.copy(outboundPacketIds = usedPacketIds + packetId,
            outboundBytes = available.outboundBytes + bytes))
        null
    }

    private fun reclaimExpiredOfflineOutbound(session: SessionIdentity, header: SessionHeader, now: Long): SessionHeader {
        val remainingIds = header.outboundPacketIds.toMutableSet()
        var remainingBytes = header.outboundBytes
        for (packetId in header.outboundPacketIds) {
            val key = InflightKey(session.clientId, session.sessionId, InflightDirection.OUTBOUND, packetId)
            val stored = checkNotNull(inflight.get(key)) { "Session outbound index is inconsistent" }
            if (stored.status == InflightStatus.WAITING_FOR_FIRST_SEND && stored.expiresAtMillis?.let { it <= now } == true) {
                inflight.remove(key)
                remainingIds.remove(packetId)
                remainingBytes -= outboundContentBytes(stored)
            }
        }
        check(remainingBytes >= 0) { "Session outbound byte count is inconsistent" }
        return header.copy(outboundPacketIds = remainingIds, outboundBytes = remainingBytes)
    }

    override fun currentSubscription(owner: SessionOwner, topicFilter: String): SubscriptionRecord? = transaction {
        val header = checkedHeader(owner.clientId) ?: return@transaction null
        if (header.owner != owner || header.state != SessionConnectionState.ACTIVE || topicFilter !in header.subscriptionFilters) {
            return@transaction null
        }
        subscriptions.get(SubscriptionKey(owner.clientId, owner.sessionId, topicFilter))?.takeIf { it.sessionOwner == owner }
    }

    override fun hasCompletedDisconnection(owner: SessionOwner): Boolean = transaction {
        val header = checkedHeader(owner.clientId)
        header?.owner == owner && header.state == SessionConnectionState.CLOSED
    }

    private fun headerClientIds(): List<String> = headers.query(ScanQuery<String, SessionHeader>()).use { cursor ->
        cursor.map { it.key }
    }

    private fun clientRecord(header: SessionHeader): ClientRecord? {
        val owner = header.owner
        val record = header.clientRecord ?: owner?.let { ClientRecord(it.clientId, false) } ?: return null
        return record.copy(isConnected = header.state == SessionConnectionState.ACTIVE,
            nodeId = owner?.nodeId, sessionOwner = owner)
    }
    init {
        requireReady(
            ignite, headerConfig, subscriptionConfig, inflightConfig, cleanupConfig,
            publicationConfig, receiptConfig, publicationCapacity, maxOutboundBytesPerSession
        )
        val existingNames = ignite.cacheNames().toSet()
        val missing = cacheConfigurations(
            headerConfig, subscriptionConfig, inflightConfig, cleanupConfig, publicationConfig, receiptConfig
        ).filter { it.name !in existingNames }
        if (missing.isNotEmpty()) {
            ignite.getOrCreateCaches(missing)
        }
    }

    private val headers = cache(headerConfig, String::class.java, SessionHeader::class.java).also { cache ->
        cache.query(ScanQuery<String, SessionHeader>()).use { cursor ->
            cursor.forEach { validateHeader(it.key, it.value) }
        }
    }
    private val subscriptions = cache(subscriptionConfig, SubscriptionKey::class.java, SubscriptionRecord::class.java)
    private val inflight = cache(inflightConfig, InflightKey::class.java, SerializableInflightMessage::class.java).also { cache ->
        cache.query(ScanQuery<InflightKey, SerializableInflightMessage>()).use { cursor ->
            check(cursor.none { it.key.direction == InflightDirection.INBOUND }) {
                "Legacy inbound QoS 2 records have no exchange identity; fresh deployment or explicit offline conversion is required"
            }
        }
    }
    private val cleanup = cache(cleanupConfig, SessionKey::class.java, SessionChildren::class.java)
    private val publications = cache(publicationConfig, PublicationKey::class.java, PublicationEntry::class.java)
    private val receipts = cache(receiptConfig, ReceiptKey::class.java, InboundQos2Receipt::class.java)
    private val retainedMessages by lazy {
        checkNotNull(ignite.cache<String, RetainedMessageRecord>(CacheName.RETAINED_MESSAGES)) {
            "Retained storage must be initialized before durable publication dispatch"
        }.also { retained ->
            IgniteRetainedMessageStorage.requireCompatibleCache(ignite, retained,
                headerConfig.copy(name = CacheName.RETAINED_MESSAGES))
        }
    }

    init {
        require(publicationCapacity.maxPendingPublications > 0 && publicationCapacity.maxPendingBytes > 0 &&
            publicationCapacity.maxReceiptSlots > 0 && publicationCapacity.maxCompletedWillMarkers > 0 &&
            publicationCapacity.maxDeliveryPlanBytes > 0 && publicationCapacity.maxDeliveryTargetSlots > 0) {
            "Publication capacity limits must be positive"
        }
        // Only startup touches this shared row. Runtime admission locks one stable quota bucket.
        transaction {
            val key = PublicationKey(QUOTA_CONTROL_CLIENT, QUOTA_CONFIGURATION_ID)
            val expected = PublicationQuotaConfiguration(publicationCapacity, maxOutboundBytesPerSession)
            val current = publications.get(key)
            if (current == null) {
                check(publications.query(ScanQuery<PublicationKey, PublicationEntry>()).use { it.none() }) {
                    "Existing publication records have no writer schema; fresh deployment is required"
                }
            } else {
                check(current is PublicationQuotaConfiguration &&
                    current.writerVersion == LegacySessionMigrationGuard.SCHEMA_VERSION) {
                    "Existing publication writer schema is incompatible; fresh deployment is required"
                }
                // Recovery from a single oversized durable delivery may need a larger budget.
                // Change every writer's configuration while stopped; mixed limits are unsupported.
                check(current.maxOutboundBytesPerSession <= maxOutboundBytesPerSession) {
                    "Existing maxOutboundBytesPerSession cannot decrease; stop all writers and configure the same increased limit"
                }
                val previous = current.capacity
                check(previous.copy(maxDeliveryPlanBytes = publicationCapacity.maxDeliveryPlanBytes,
                    maxDeliveryTargetSlots = publicationCapacity.maxDeliveryTargetSlots) == publicationCapacity &&
                    publicationCapacity.maxDeliveryPlanBytes >= previous.maxDeliveryPlanBytes &&
                    publicationCapacity.maxDeliveryTargetSlots >= previous.maxDeliveryTargetSlots) {
                    "Existing publication capacity configuration is incompatible; only delivery plan limits may increase"
                }
            }
            if (current != expected) publications.put(key, expected)
        }
    }

    private fun storedPublication(key: PublicationKey): StoredPublication? = publications.get(key)?.let {
        checkNotNull(it as? StoredPublication) { "Publication key contains a control record" }
    }

    private fun quotaBucketIndex(clientId: String): Int = Math.floorMod(clientId.hashCode(), PUBLICATION_QUOTA_BUCKETS)

    private fun quotaBucketKey(clientId: String): PublicationKey = quotaBucketKey(quotaBucketIndex(clientId))

    private fun lockedQuotaBucket(clientId: String): PublicationQuotaBucket =
        lockedQuotaBucket(quotaBucketIndex(clientId))

    private fun lockedQuotaBucket(index: Int): PublicationQuotaBucket = publications.get(quotaBucketKey(index))?.let {
        checkNotNull(it as? PublicationQuotaBucket) { "Publication quota key contains an incompatible record" }
    } ?: PublicationQuotaBucket()

    /** The header and quota are locked before this per-publisher queue, including on claim/retry. */
    private fun lockedPublicationQueue(clientId: String): PublicationQueue? = publications.get(queueKey(clientId))?.let {
        checkNotNull(it as? PublicationQueue) { "Publication queue key contains an incompatible record" }
    }

    private fun publicationQueueNode(clientId: String, publicationId: String): PublicationQueueNode =
        checkNotNull(publications.get(queueNodeKey(clientId, publicationId)) as? PublicationQueueNode) {
            "Publication queue node is missing or incompatible"
        }

    private fun unlinkPublication(clientId: String, publicationId: String, queue: PublicationQueue?) {
        val currentQueue = checkNotNull(queue) { "Publication queue is missing" }
        val node = publicationQueueNode(clientId, publicationId)
        check((node.previousId == null) == (currentQueue.headId == publicationId) &&
            (node.nextId == null) == (currentQueue.tailId == publicationId)) { "Publication queue endpoints are inconsistent" }
        node.previousId?.let { previousId ->
            val previous = publicationQueueNode(clientId, previousId)
            check(previous.nextId == publicationId) { "Publication queue predecessor is inconsistent" }
            publications.put(queueNodeKey(clientId, previousId), previous.copy(nextId = node.nextId))
        }
        node.nextId?.let { nextId ->
            val next = publicationQueueNode(clientId, nextId)
            check(next.previousId == publicationId) { "Publication queue successor is inconsistent" }
            publications.put(queueNodeKey(clientId, nextId), next.copy(previousId = node.previousId))
        }
        publications.remove(queueNodeKey(clientId, publicationId))
        if (node.previousId == null && node.nextId == null) publications.remove(queueKey(clientId))
        else publications.put(queueKey(clientId), PublicationQueue(
            if (currentQueue.headId == publicationId) requireNotNull(node.nextId) else currentQueue.headId,
            if (currentQueue.tailId == publicationId) requireNotNull(node.previousId) else currentQueue.tailId))
    }

    private fun bucketLimit(clientId: String, totalLimit: Long): Long {
        val index = quotaBucketIndex(clientId)
        return totalLimit / PUBLICATION_QUOTA_BUCKETS + if (index < totalLimit % PUBLICATION_QUOTA_BUCKETS) 1 else 0
    }

    private fun reservePendingPublication(
        clientId: String,
        quota: PublicationQuotaBucket,
        contentBytes: Long,
        reserveReceiptSlot: Boolean = false
    ) {
        if (quota.pendingPublications >= bucketLimit(clientId, publicationCapacity.maxPendingPublications)) {
            throw PublicationCapacityExceededException("Pending publication capacity is exhausted")
        }
        if (contentBytes > bucketLimit(clientId, publicationCapacity.maxPendingBytes) - quota.pendingBytes) {
            throw PublicationCapacityExceededException("Pending publication content byte capacity is exhausted")
        }
        if (reserveReceiptSlot && quota.receiptSlots >= bucketLimit(clientId, publicationCapacity.maxReceiptSlots)) {
            throw PublicationCapacityExceededException("QoS 2 receipt slot capacity is exhausted")
        }
        publications.put(quotaBucketKey(clientId), quota.copy(pendingPublications = Math.addExact(quota.pendingPublications, 1),
            pendingBytes = Math.addExact(quota.pendingBytes, contentBytes),
            receiptSlots = if (reserveReceiptSlot) Math.addExact(quota.receiptSlots, 1) else quota.receiptSlots))
    }

    private fun releasePendingPublication(clientId: String, quota: PublicationQuotaBucket, contentBytes: Long): PublicationQuotaBucket {
        check(quota.pendingPublications > 0 && contentBytes >= 0 && quota.pendingBytes >= contentBytes) {
            "Pending publication quota is inconsistent"
        }
        val next = quota.copy(pendingPublications = quota.pendingPublications - 1, pendingBytes = quota.pendingBytes - contentBytes)
        publications.put(quotaBucketKey(clientId), next)
        return next
    }

    private fun releaseReceiptSlot(clientId: String, quota: PublicationQuotaBucket): PublicationQuotaBucket {
        check(quota.receiptSlots > 0) { "QoS 2 receipt slot quota is inconsistent" }
        val next = quota.copy(receiptSlots = quota.receiptSlots - 1)
        publications.put(quotaBucketKey(clientId), next)
        return next
    }

    private fun releaseCompletedWillMarker(clientId: String, quota: PublicationQuotaBucket): PublicationQuotaBucket {
        check(quota.completedWillMarkers > 0) { "Completed Will marker quota is inconsistent" }
        val next = quota.copy(completedWillMarkers = quota.completedWillMarkers - 1)
        publications.put(quotaBucketKey(clientId), next)
        return next
    }

    /** Counts the complete frozen encoding without retaining a second encoded payload in memory. */
    private fun publicationContentBytes(clientId: String, publication: JsonPublishMessage, extensions: PublicationExtensions): Long {
        requirePublicationMinimumFits(clientId, publication, extensions)
        val limit = bucketLimit(clientId, publicationCapacity.maxPendingBytes)
        val content = JsonObject().put("publication", publication.toJson()).put("extensions", JsonObject()
            .put("schemaVersion", extensions.schemaVersion).put("metadataJson", extensions.metadataJson)
            .put("handlers", JsonArray(extensions.handlers.map {
                JsonObject().put("id", it.id).put("version", it.version)
            })))
        val counter = PublicationByteCounter(limit)
        try {
            DatabindCodec.mapper().writeValue(counter, content.map)
        } catch (failure: Exception) {
            if (counter.limitExceeded) throw PublicationCapacityExceededException("Publication content exceeds its bucket byte capacity")
            throw failure
        }
        return counter.bytes
    }

    private fun requirePublicationMinimumFits(clientId: String, publication: JsonPublishMessage, extensions: PublicationExtensions) {
        val minimum = 4L * ((publication.payload.size.toLong() + 2) / 3) + publication.topicName.length + extensions.metadataJson.length
        if (minimum > bucketLimit(clientId, publicationCapacity.maxPendingBytes)) {
            throw PublicationCapacityExceededException("Publication content exceeds its bucket byte capacity")
        }
    }

    override fun beginConnect(request: SessionConnectRequest): SessionConnectClaim {
        require(request.clientId.isNotBlank() && request.nodeId.isNotBlank() && request.connectionId.isNotBlank()) {
            "Session connection identity must not be blank"
        }
        require(request.protocolVersion == 4 || request.protocolVersion == 5) { "Unsupported MQTT protocol version" }
        require(request.expiryIntervalSeconds in 0..NEVER_EXPIRE_SECONDS) { "Session expiry must be an unsigned 32-bit interval" }
        request.will?.let { requirePublicationMinimumFits(request.clientId, it.publication, PublicationExtensions.EMPTY) }
        val detachedRequest = request.copy(will = request.will?.detached())
        val willBytes = detachedRequest.will?.let { publicationContentBytes(request.clientId, it.publication, PublicationExtensions.EMPTY) }
        if (request.protocolVersion == 4) {
            val expectedExpiry = if (request.cleanStart) 0L else NEVER_EXPIRE_SECONDS
            require(request.expiryIntervalSeconds == expectedExpiry) {
                "MQTT 3.1.1 requires zero expiry for clean sessions and permanent expiry for persistent sessions"
            }
            require(detachedRequest.will?.let {
                it.delayIntervalSeconds == 0L && (it.publication.properties?.size() ?: 0) == 0
            } != false) { "MQTT 3.1.1 Will must not contain MQTT 5 delay or properties" }
        }
        return transaction {
            val header = checkedHeader(request.clientId) ?: SessionHeader()
            val now = clock.millis()
            header.pending?.takeIf { it.deadlineAtMillis > now }?.let { pending ->
                check(pending.request == detachedRequest) { "Another connection is already pending for ${request.clientId}" }
                return@transaction pending
            }
            var quota = lockedQuotaBucket(request.clientId)
            header.pendingWillReservedBytes?.let { quota = releasePendingPublication(request.clientId, quota, it) }
            willBytes?.let { reservePendingPublication(request.clientId, quota, it) }
            val claim = SessionConnectClaim(
                UUID.randomUUID().toString(), detachedRequest,
                header.owner.takeIf { header.state != SessionConnectionState.CLOSED }, now + CLAIM_TIMEOUT_MILLIS
            )
            headers.put(request.clientId, header.copy(pending = claim, handoffConfirmationId = null,
                ownerFailureConfirmationId = null, pendingWillReservedBytes = willBytes))
            claim
        }
    }

    override fun confirmHandoff(claim: SessionConnectClaim, predecessor: SessionOwner): Unit = transaction {
        val header = checkedHeader(claim.request.clientId)
        if (header == null || header.pending != claim || claim.predecessor != predecessor || header.owner != predecessor) {
            throw StaleSessionOwnerException(claim.request.clientId)
        }
        check(claim.deadlineAtMillis > clock.millis()) { "Session connection claim has expired" }
        check(header.state == SessionConnectionState.CLOSED) { "Session predecessor has not completed physical close and drain" }
        headers.put(claim.request.clientId, header.copy(handoffConfirmationId = claim.claimId,
            ownerFailureConfirmationId = null))
    }

    override fun confirmOwnerFailure(claim: SessionConnectClaim, predecessor: SessionOwner): Boolean = transaction {
        val header = checkedHeader(claim.request.clientId)
        if (header == null || header.pending != claim || claim.predecessor != predecessor || header.owner != predecessor) {
            throw StaleSessionOwnerException(claim.request.clientId)
        }
        val memberPresent = ignite.cluster().nodes().any { node ->
            node.id() == predecessor.nodeBootId && node.consistentId()?.toString() == predecessor.nodeId
        }
        if (memberPresent) return@transaction false
        val now = clock.millis()
        check(claim.deadlineAtMillis > now) { "Session connection claim has expired" }
        val closed = closeAfterOwnerFailure(header, predecessor, now)
        headers.put(claim.request.clientId, closed.copy(ownerFailureConfirmationId = claim.claimId))
        true
    }

    override fun compensateOwnerFailure(owner: SessionOwner, observedAtMillis: Long): Boolean = transaction {
        require(observedAtMillis >= 0) { "Owner failure observation time must not be negative" }
        val header = checkedHeader(owner.clientId) ?: return@transaction false
        if (header.owner != owner) return@transaction false
        val memberPresent = ignite.cluster().nodes().any { node ->
            node.id() == owner.nodeBootId && node.consistentId()?.toString() == owner.nodeId
        }
        if (memberPresent) return@transaction false
        val closed = closeAfterOwnerFailure(header, owner, observedAtMillis)
        headers.put(owner.clientId, closed.copy(
            ownerFailureConfirmationId = closed.pending?.takeIf { it.predecessor == owner }?.claimId
        ))
        true
    }

    private fun closeAfterOwnerFailure(header: SessionHeader, owner: SessionOwner, closedAtMillis: Long): SessionHeader {
        check(header.owner == owner) { "Session owner is no longer current" }
        if (header.state == SessionConnectionState.CLOSED) return header
        val expiresAt = if (header.expiryIntervalSeconds == NEVER_EXPIRE_SECONDS) null else
            Math.addExact(closedAtMillis, Math.multiplyExact(header.expiryIntervalSeconds, 1000L))
        val cause = header.terminationCause ?: SessionTerminationCause.CONNECTION_LOST
        header.willId?.let { willId ->
            closeWill(owner, willId, closedAtMillis, expiresAt, cause)
        }
        return header.copy(state = SessionConnectionState.CLOSED, terminationCause = cause,
            closedAtMillis = closedAtMillis, expiresAtMillis = expiresAt,
            willId = header.willId?.takeIf { cause != SessionTerminationCause.NORMAL_DISCONNECT },
            clientRecord = header.clientRecord?.copy(isConnected = false, lastLeavedAt = closedAtMillis))
    }

    override fun activate(claim: SessionConnectClaim): ConnectedSession = transaction {
        val clientId = claim.request.clientId
        val header = checkNotNull(checkedHeader(clientId)) { "Session connection claim no longer exists" }
        val now = clock.millis()
        check(header.pending == claim && claim.deadlineAtMillis > now) {
            "Session connection claim is no longer current"
        }
        check(header.state == SessionConnectionState.CLOSED && (claim.predecessor == null ||
            (header.owner == claim.predecessor &&
                (header.handoffConfirmationId == claim.claimId || header.ownerFailureConfirmationId == claim.claimId)))) {
            "Active session ownership requires explicit handoff confirmation"
        }
        val previous = header.owner
        val restore = !claim.request.cleanStart && !header.retired && header.sessionId != null &&
            (header.expiresAtMillis == null || header.expiresAtMillis > now)
        var quota = lockedQuotaBucket(clientId)
        header.willId?.let { willId ->
            val key = PublicationKey(clientId, willPublicationId(willId))
            val oldWill = checkNotNull(storedPublication(key)) { "Session Will reference is inconsistent" }
            check(oldWill.sourceOwner == previous) { "Session Will owner is inconsistent" }
            val publishAt = checkNotNull(oldWill.scheduledAtMillis) { "Predecessor Will has no close deadline" }
            if (oldWill.state == WillPublicationState.COMPLETED ||
                (restore && oldWill.firstPublishedAtMillis == null && now < publishAt)) {
                if (oldWill.state == WillPublicationState.COMPLETED) {
                    quota = releaseCompletedWillMarker(clientId, quota)
                } else {
                    quota = releasePendingPublication(clientId, quota, oldWill.reservedPublicationBytes)
                }
                publications.remove(key)
            } else if (!restore && oldWill.firstPublishedAtMillis == null) {
                val lifecycle = requireNotNull(oldWill.willLifecycle)
                publications.put(key, oldWill.copy(scheduledAtMillis = minOf(publishAt, now),
                    willLifecycle = lifecycle.copy(sessionExpiresAtMillis = minOf(lifecycle.sessionExpiresAtMillis ?: now, now)),
                    state = WillPublicationState.PENDING, nextAttemptAtMillis = now,
                    leaseUntilMillis = null, completedAtMillis = null))
            }
        }
        val retained = if (restore) header else {
            if (header.sessionId != null && (header.subscriptionFilters.isNotEmpty() ||
                header.inboundPacketIds.isNotEmpty() || header.outboundPacketIds.isNotEmpty() || header.receiptPacketIds.isNotEmpty())) {
                cleanup.put(SessionKey(clientId, header.sessionId), SessionChildren(
                    header.subscriptionFilters, header.inboundPacketIds, header.outboundPacketIds, header.receiptPacketIds.toSet()
                ))
            }
            SessionHeader()
        }
        val owner = SessionOwner(
            clientId, header.sessionId?.takeIf { restore } ?: UUID.randomUUID().toString(),
            Math.addExact(previous?.epoch ?: 0L, 1L), claim.request.nodeId,
            claim.request.nodeBootId, claim.request.connectionId
        )
        val willId = claim.request.will?.let { spec ->
            val id = UUID.randomUUID().toString()
            publications.put(PublicationKey(clientId, willPublicationId(id)), StoredPublication(
                willPublicationId(id), owner, PublicationSource.Will(id), spec.detached().publication,
                PublicationExtensions.EMPTY, willLifecycle = WillLifecycle(spec.delayIntervalSeconds),
                reservedPublicationBytes = checkNotNull(header.pendingWillReservedBytes) { "Pending Will reservation is missing" }))
            id
        }
        val active = retained.copy(sessionId = owner.sessionId, owner = owner, state = SessionConnectionState.ACTIVE, pending = null,
            handoffConfirmationId = null, ownerFailureConfirmationId = null, pendingWillReservedBytes = null,
            expiryIntervalSeconds = claim.request.expiryIntervalSeconds,
            closedAtMillis = null, expiresAtMillis = null, willId = willId, terminationCause = null,
            protocolVersion = claim.request.protocolVersion,
            clientRecord = (header.clientRecord ?: ClientRecord(clientId, true)).copy(
                nodeId = owner.nodeId, isConnected = true, sessionOwner = owner, lastLoginAt = now,
                createdAt = header.clientRecord?.createdAt ?: now))
        // Rewrite routing ownership together with the header; old identities never leak into a restored snapshot.
        active.subscriptionFilters.forEach { filter ->
            val key = SubscriptionKey(clientId, owner.sessionId, filter)
            val record = checkNotNull(subscriptions.get(key)) { "Session subscription index is inconsistent" }
            subscriptions.put(key, ownedSubscription(owner, record))
        }
        headers.put(clientId, active)
        ConnectedSession(restore, snapshot(active, owner))
    }

    override fun abandon(claim: SessionConnectClaim): Unit = transaction {
        val clientId = claim.request.clientId
        val header = checkedHeader(clientId)
        if (header?.pending == claim) {
            header.pendingWillReservedBytes?.let { releasePendingPublication(clientId, lockedQuotaBucket(clientId), it) }
            if (header.sessionId == null && header.clientRecord == null && header.willId == null &&
                header.subscriptionFilters.isEmpty() && header.inboundPacketIds.isEmpty() && header.outboundPacketIds.isEmpty() && header.receiptPacketIds.isEmpty()) {
                headers.remove(clientId)
            } else {
                headers.put(clientId, header.copy(pending = null, handoffConfirmationId = null,
                    ownerFailureConfirmationId = null, pendingWillReservedBytes = null))
            }
        }
    }

    override fun subscribe(owner: SessionOwner, subscriptions: List<SubscriptionRecord>): Unit = transaction {
        val header = requireOwner(owner)
        val filters = header.subscriptionFilters + subscriptions.map { it.topicFilter }
        require(filters.size <= MAX_SUBSCRIPTIONS_PER_SESSION) { "Session subscription limit exceeded" }
        subscriptions.forEach { record ->
            val key = SubscriptionKey(owner.clientId, owner.sessionId, record.topicFilter)
            this.subscriptions.put(key, ownedSubscription(owner, record))
        }
        headers.put(owner.clientId, header.copy(subscriptionFilters = filters))
    }

    override fun unsubscribe(owner: SessionOwner, topicFilter: String): Boolean = transaction {
        val header = requireOwner(owner)
        val removed = subscriptions.remove(SubscriptionKey(owner.clientId, owner.sessionId, topicFilter))
        headers.put(owner.clientId, header.copy(subscriptionFilters = header.subscriptionFilters - topicFilter))
        removed
    }

    override fun snapshot(owner: SessionOwner): SessionSnapshot = transaction {
        snapshot(requireOwner(owner), owner)
    }

    override fun saveInflight(owner: SessionOwner, direction: InflightDirection, message: InflightMessage): Unit = transaction {
        require(direction == InflightDirection.OUTBOUND) { "Inbound QoS 2 requires the receipt API with an exchange identity" }
        val header = requireOwner(owner)
        require(message.messageId in 1..65535) { "Inflight packet identifier must be between 1 and 65535" }
        val key = InflightKey(owner.clientId, owner.sessionId, direction, message.messageId)
        val previous = inflight.get(key)
        check((previous != null) == (message.messageId in header.outboundPacketIds)) {
            "Session outbound index is inconsistent"
        }
        if (message.deliveryIdentity != null || previous?.deliveryIdentity != null) {
            check(previous != null && previous.deliveryIdentity == message.deliveryIdentity) {
                "Delivery-bound outbound can only update an already accepted record with the same identity"
            }
        }
        val stored = SerializableInflightMessage.from(message)
        val outboundBytes = replacedOutboundBytes(header, previous, stored)
        inflight.put(key, stored)
        val packetIds = if (previous != null && previous.status != InflightStatus.WAITING_FOR_PUBCOMP &&
            message.status == InflightStatus.WAITING_FOR_PUBCOMP) {
            header.inflightPacketIds(direction) - message.messageId
        } else header.inflightPacketIds(direction)
        headers.put(owner.clientId, header.copy(outboundPacketIds = packetIds + message.messageId,
            outboundBytes = outboundBytes))
    }

    override fun saveInflightBatch(owner: SessionOwner, direction: InflightDirection, messages: List<InflightMessage>) {
        if (messages.isEmpty()) return
        if (messages.size == 1) {
            saveInflight(owner, direction, messages[0])
            return
        }
        transaction {
            require(direction == InflightDirection.OUTBOUND) { "Inbound QoS 2 requires the receipt API with an exchange identity" }
            val header = requireOwner(owner)
            val keys = LinkedHashSet<InflightKey>(messages.size)
            messages.forEach { message ->
                require(message.messageId in 1..65535) { "Inflight packet identifier must be between 1 and 65535" }
                keys.add(InflightKey(owner.clientId, owner.sessionId, direction, message.messageId))
            }
            val existingMap = inflight.getAll(keys)
            val outboundIds = LinkedHashSet(header.outboundPacketIds)
            var outboundBytes = header.outboundBytes
            val toPut = LinkedHashMap<InflightKey, SerializableInflightMessage>(messages.size)
            messages.forEach { message ->
                val key = InflightKey(owner.clientId, owner.sessionId, direction, message.messageId)
                val previous = toPut[key] ?: existingMap[key]
                check((previous != null) == (message.messageId in outboundIds)) {
                    "Session outbound index is inconsistent"
                }
                if (message.deliveryIdentity != null || previous?.deliveryIdentity != null) {
                    check(previous != null && previous.deliveryIdentity == message.deliveryIdentity) {
                        "Delivery-bound outbound can only update an already accepted record with the same identity"
                    }
                }
                val stored = SerializableInflightMessage.from(message)
                val previousBytes = previous?.let { outboundContentBytes(it) } ?: 0L
                check(previousBytes <= outboundBytes) { "Session outbound byte count is inconsistent" }
                val retainedBytes = outboundBytes - previousBytes
                val nextBytes = outboundContentBytes(stored, maxOutboundBytesPerSession - retainedBytes)
                outboundBytes = retainedBytes + nextBytes
                toPut[key] = stored
                if (previous != null && previous.status != InflightStatus.WAITING_FOR_PUBCOMP &&
                    message.status == InflightStatus.WAITING_FOR_PUBCOMP) {
                    outboundIds.remove(message.messageId)
                }
                outboundIds.add(message.messageId)
            }
            inflight.putAll(toPut)
            headers.put(owner.clientId, header.copy(outboundPacketIds = outboundIds, outboundBytes = outboundBytes))
        }
    }

    override fun getInflight(owner: SessionOwner, direction: InflightDirection, packetId: Int): InflightMessage? = transaction {
        require(direction == InflightDirection.OUTBOUND) { "Inbound QoS 2 requires the receipt API with an exchange identity" }
        val header = requireOwner(owner)
        require(packetId in 1..65535) { "Inflight packet identifier must be between 1 and 65535" }
        if (packetId in header.inflightPacketIds(direction)) inflightMessage(owner, direction, packetId) else null
    }

    override fun removeInflight(owner: SessionOwner, direction: InflightDirection, packetId: Int): Boolean = transaction {
        require(direction == InflightDirection.OUTBOUND) { "Inbound QoS 2 requires the receipt API with an exchange identity" }
        val header = requireOwner(owner)
        require(packetId in 1..65535) { "Inflight packet identifier must be between 1 and 65535" }
        val key = InflightKey(owner.clientId, owner.sessionId, direction, packetId)
        val previous = inflight.get(key)
        check((previous != null) == (packetId in header.outboundPacketIds)) {
            "Session outbound index is inconsistent"
        }
        val outboundBytes = replacedOutboundBytes(header, previous, null)
        if (previous != null) inflight.remove(key)
        headers.put(owner.clientId, header.copy(outboundPacketIds = header.outboundPacketIds - packetId,
            outboundBytes = outboundBytes))
        previous != null
    }

    override fun removeInflightBatch(owner: SessionOwner, direction: InflightDirection, packetIds: List<Int>): Set<Int> {
        if (packetIds.isEmpty()) return emptySet()
        if (packetIds.size == 1) {
            return if (removeInflight(owner, direction, packetIds[0])) setOf(packetIds[0]) else emptySet()
        }
        return transaction {
            require(direction == InflightDirection.OUTBOUND) { "Inbound QoS 2 requires the receipt API with an exchange identity" }
            val header = requireOwner(owner)
            val distinctIds = packetIds.distinct()
            val keys = LinkedHashSet<InflightKey>(distinctIds.size)
            distinctIds.forEach { packetId ->
                require(packetId in 1..65535) { "Inflight packet identifier must be between 1 and 65535" }
                keys.add(InflightKey(owner.clientId, owner.sessionId, direction, packetId))
            }
            val existingMap = inflight.getAll(keys)
            val removedIds = LinkedHashSet<Int>(distinctIds.size)
            val keysToRemove = LinkedHashSet<InflightKey>(distinctIds.size)
            var outboundBytes = header.outboundBytes
            distinctIds.forEach { packetId ->
                val key = InflightKey(owner.clientId, owner.sessionId, direction, packetId)
                val previous = existingMap[key]
                check((previous != null) == (packetId in header.outboundPacketIds)) {
                    "Session outbound index is inconsistent"
                }
                if (previous != null) {
                    val previousBytes = outboundContentBytes(previous)
                    check(previousBytes <= outboundBytes) { "Session outbound byte count is inconsistent" }
                    outboundBytes -= previousBytes
                    keysToRemove.add(key)
                    removedIds.add(packetId)
                }
            }
            if (keysToRemove.isNotEmpty()) {
                inflight.removeAll(keysToRemove)
                val remainingIds = header.outboundPacketIds.filterTo(LinkedHashSet(header.outboundPacketIds.size)) {
                    it !in removedIds
                }
                headers.put(owner.clientId, header.copy(outboundPacketIds = remainingIds, outboundBytes = outboundBytes))
            }
            removedIds
        }
    }

    private fun replacedOutboundBytes(
        header: SessionHeader, previous: SerializableInflightMessage?, next: SerializableInflightMessage?
    ): Long {
        val previousBytes = previous?.let { outboundContentBytes(it) } ?: 0L
        check(previousBytes <= header.outboundBytes) { "Session outbound byte count is inconsistent" }
        val retainedBytes = header.outboundBytes - previousBytes
        val nextBytes = next?.let { outboundContentBytes(it, maxOutboundBytesPerSession - retainedBytes) } ?: 0L
        return retainedBytes + nextBytes
    }

    override fun receiveInboundQos2(
        owner: SessionOwner,
        packetId: Int,
        publication: JsonPublishMessage,
        extensions: PublicationExtensions,
        receivedAtMillis: Long?
    ): InboundQos2Receipt {
        val precomputed = runCatching {
            require(packetId in 1..65535 && (receivedAtMillis == null || receivedAtMillis >= 0))
            extensions.validate()
            require(publication.qosLevel == 2 && publication.messageId == packetId)
            requirePublicationMinimumFits(owner.clientId, publication, extensions)
            val properties = publication.properties?.let { source -> JsonArray(source.filter {
                (it as? JsonObject)?.getInteger("id") != 0x23
            }).copy() }
            val candidate = publication.copy(properties = properties)
            val contentBytes = publicationContentBytes(owner.clientId, candidate, extensions)
            SessionWillSpec.validatePublication(candidate)
            candidate.copy(payload = candidate.payload.copyOf()) to contentBytes
        }.getOrNull()
        return transaction {
            val header = requireOwner(owner)
            require(packetId in 1..65535) { "QoS 2 packet identifier must be between 1 and 65535" }
            require(receivedAtMillis == null || receivedAtMillis >= 0) { "Publication receive time must not be negative" }
            extensions.validate()
            val quota = lockedQuotaBucket(owner.clientId)
            val queue = lockedPublicationQueue(owner.clientId)
            val key = ReceiptKey(owner.clientId, owner.sessionId, packetId)
            val previous = receipts.get(key)
            previous?.takeIf { it.state == InboundQos2State.WAITING }?.let { return@transaction it.detached() }
            val frozen: JsonPublishMessage
            val contentBytes: Long
            if (precomputed != null) {
                frozen = precomputed.first
                contentBytes = precomputed.second
            } else {
                require(publication.qosLevel == 2 && publication.messageId == packetId) {
                    "QoS 2 receive requires the matching packet identifier and QoS"
                }
                requirePublicationMinimumFits(owner.clientId, publication, extensions)
                val properties = publication.properties?.let { source -> JsonArray(source.filter {
                    (it as? JsonObject)?.getInteger("id") != 0x23
                }).copy() }
                val candidate = publication.copy(properties = properties)
                contentBytes = publicationContentBytes(owner.clientId, candidate, extensions)
                SessionWillSpec.validatePublication(candidate)
                frozen = candidate.copy(payload = candidate.payload.copyOf())
            }
            val reserveReceiptSlot = previous == null
            if (quota.pendingPublications >= bucketLimit(owner.clientId, publicationCapacity.maxPendingPublications)) {
                throw PublicationCapacityExceededException("Pending publication capacity is exhausted")
            }
            if (contentBytes > bucketLimit(owner.clientId, publicationCapacity.maxPendingBytes) - quota.pendingBytes) {
                throw PublicationCapacityExceededException("Pending publication content byte capacity is exhausted")
            }
            if (reserveReceiptSlot && quota.receiptSlots >= bucketLimit(owner.clientId, publicationCapacity.maxReceiptSlots)) {
                throw PublicationCapacityExceededException("QoS 2 receipt slot capacity is exhausted")
            }
            val receipt = InboundQos2Receipt(UUID.randomUUID(), packetId, owner, receivedAtMillis ?: clock.millis(),
                InboundQos2State.WAITING, frozen, extensions, reservedPublicationBytes = contentBytes)
            val publicationId = qos2PublicationId(receipt.exchangeId)
            val tail = queue?.let { publicationQueueNode(owner.clientId, it.tailId) }
            check(tail?.nextId == null) { "Publication queue tail is inconsistent" }
            val pubWrites = LinkedHashMap<PublicationKey, PublicationEntry>(4)
            pubWrites[quotaBucketKey(owner.clientId)] = quota.copy(
                pendingPublications = Math.addExact(quota.pendingPublications, 1),
                pendingBytes = Math.addExact(quota.pendingBytes, contentBytes),
                receiptSlots = if (reserveReceiptSlot) Math.addExact(quota.receiptSlots, 1) else quota.receiptSlots
            )
            if (queue != null && tail != null) {
                pubWrites[queueNodeKey(owner.clientId, queue.tailId)] = tail.copy(nextId = publicationId)
            }
            pubWrites[queueNodeKey(owner.clientId, publicationId)] = PublicationQueueNode(queue?.tailId, null)
            pubWrites[queueKey(owner.clientId)] = PublicationQueue(queue?.headId ?: publicationId, publicationId)
            publications.putAll(pubWrites)
            receipts.put(key, receipt)
            val updatedReceipts = header.receiptPacketIds + packetId
            if (updatedReceipts !== header.receiptPacketIds) {
                headers.put(owner.clientId, header.copy(receiptPacketIds = updatedReceipts))
            }
            receipt.detached()
        }
    }

    override fun receiveInboundQos2Batch(
        owner: SessionOwner,
        items: List<InboundQos2ReceiveItem>
    ): List<InboundQos2Receipt> {
        if (items.isEmpty()) return emptyList()
        if (items.size == 1) {
            val item = items[0]
            return listOf(receiveInboundQos2(owner, item.packetId, item.publication, item.extensions, item.receivedAtMillis))
        }
        class PreparedQos2Item(val frozen: JsonPublishMessage, val contentBytes: Long)
        val precomputed = items.map { item ->
            runCatching {
                require(item.packetId in 1..65535 && item.publication.qosLevel == 2 && item.publication.messageId == item.packetId)
                item.extensions.validate()
                requirePublicationMinimumFits(owner.clientId, item.publication, item.extensions)
                val properties = item.publication.properties?.let { source ->
                    JsonArray(source.filter { (it as? JsonObject)?.getInteger("id") != 0x23 }).copy()
                }
                val candidate = item.publication.copy(properties = properties)
                val contentBytes = publicationContentBytes(owner.clientId, candidate, item.extensions)
                SessionWillSpec.validatePublication(candidate)
                PreparedQos2Item(candidate.copy(payload = candidate.payload.copyOf()), contentBytes)
            }.getOrNull()
        }
        return transaction {
            val header = requireOwner(owner)
            items.forEach { item ->
                require(item.packetId in 1..65535) { "QoS 2 packet identifier must be between 1 and 65535" }
                require(item.receivedAtMillis == null || item.receivedAtMillis >= 0) { "Publication receive time must not be negative" }
                item.extensions.validate()
            }
            val quota = lockedQuotaBucket(owner.clientId)
            val queue = lockedPublicationQueue(owner.clientId)
            val keys = items.mapTo(LinkedHashSet(items.size)) { ReceiptKey(owner.clientId, owner.sessionId, it.packetId) }
            val existingMap = receipts.getAll(keys)

            var headId = queue?.headId
            var tailId = queue?.tailId
            val originalTailNode = tailId?.let { publicationQueueNode(owner.clientId, it) }
            check(originalTailNode?.nextId == null) { "Publication queue tail is inconsistent" }

            var pendingPublications = quota.pendingPublications
            var pendingBytes = quota.pendingBytes
            var receiptSlots = quota.receiptSlots
            val maxPendingPublications = bucketLimit(owner.clientId, publicationCapacity.maxPendingPublications)
            val maxPendingBytes = bucketLimit(owner.clientId, publicationCapacity.maxPendingBytes)
            val maxReceiptSlots = bucketLimit(owner.clientId, publicationCapacity.maxReceiptSlots)
            var quotaDirty = false
            var queueDirty = false
            var updatedReceipts = header.receiptPacketIds

            val publicationsToPut = LinkedHashMap<PublicationKey, PublicationEntry>(items.size + 3)
            val newNodeKeys = LinkedHashSet<PublicationKey>(items.size)
            val receiptsToPut = LinkedHashMap<ReceiptKey, InboundQos2Receipt>(items.size)
            val results = ArrayList<InboundQos2Receipt>(items.size)
            val now = clock.millis()

            for (index in items.indices) {
                val item = items[index]
                val key = ReceiptKey(owner.clientId, owner.sessionId, item.packetId)
                val previous = receiptsToPut[key] ?: existingMap[key]
                if (previous?.state == InboundQos2State.WAITING) {
                    results.add(previous.detached())
                    continue
                }
                val ready = precomputed[index]
                val frozen: JsonPublishMessage
                val contentBytes: Long
                if (ready != null) {
                    frozen = ready.frozen
                    contentBytes = ready.contentBytes
                } else {
                    require(item.publication.qosLevel == 2 && item.publication.messageId == item.packetId) {
                        "QoS 2 receive requires the matching packet identifier and QoS"
                    }
                    requirePublicationMinimumFits(owner.clientId, item.publication, item.extensions)
                    val properties = item.publication.properties?.let { source ->
                        JsonArray(source.filter { (it as? JsonObject)?.getInteger("id") != 0x23 }).copy()
                    }
                    val candidate = item.publication.copy(properties = properties)
                    contentBytes = publicationContentBytes(owner.clientId, candidate, item.extensions)
                    SessionWillSpec.validatePublication(candidate)
                    frozen = candidate.copy(payload = candidate.payload.copyOf())
                }

                val reserveReceiptSlot = previous == null
                if (pendingPublications >= maxPendingPublications) {
                    throw PublicationCapacityExceededException("Pending publication capacity is exhausted")
                }
                if (contentBytes > maxPendingBytes - pendingBytes) {
                    throw PublicationCapacityExceededException("Pending publication content byte capacity is exhausted")
                }
                if (reserveReceiptSlot && receiptSlots >= maxReceiptSlots) {
                    throw PublicationCapacityExceededException("QoS 2 receipt slot capacity is exhausted")
                }
                pendingPublications = Math.addExact(pendingPublications, 1)
                pendingBytes = Math.addExact(pendingBytes, contentBytes)
                if (reserveReceiptSlot) receiptSlots = Math.addExact(receiptSlots, 1)
                quotaDirty = true

                val receipt = InboundQos2Receipt(
                    UUID.randomUUID(), item.packetId, owner, item.receivedAtMillis ?: now,
                    InboundQos2State.WAITING, frozen, item.extensions, reservedPublicationBytes = contentBytes
                )
                val publicationId = qos2PublicationId(receipt.exchangeId)
                val nodeKey = queueNodeKey(owner.clientId, publicationId)
                check(newNodeKeys.add(nodeKey)) { "Publication is already queued" }
                val previousTailId = tailId
                if (previousTailId != null) {
                    val prevKey = queueNodeKey(owner.clientId, previousTailId)
                    val prevNode = (publicationsToPut[prevKey] as? PublicationQueueNode) ?: checkNotNull(originalTailNode)
                    publicationsToPut[prevKey] = prevNode.copy(nextId = publicationId)
                }
                publicationsToPut[nodeKey] = PublicationQueueNode(previousTailId, null)
                if (headId == null) headId = publicationId
                tailId = publicationId
                queueDirty = true

                receiptsToPut[key] = receipt
                updatedReceipts = updatedReceipts + item.packetId
                results.add(receipt.detached())
            }

            if (queueDirty) {
                publicationsToPut[queueKey(owner.clientId)] = PublicationQueue(requireNotNull(headId), requireNotNull(tailId))
            }
            if (quotaDirty) {
                publicationsToPut[quotaBucketKey(owner.clientId)] = quota.copy(
                    pendingPublications = pendingPublications,
                    pendingBytes = pendingBytes,
                    receiptSlots = receiptSlots
                )
            }
            if (publicationsToPut.isNotEmpty()) publications.putAll(publicationsToPut)
            if (receiptsToPut.isNotEmpty()) receipts.putAll(receiptsToPut)
            if (updatedReceipts !== header.receiptPacketIds) {
                headers.put(owner.clientId, header.copy(receiptPacketIds = updatedReceipts))
            }
            results
        }
    }

    override fun getInboundQos2Receipt(owner: SessionOwner, packetId: Int): InboundQos2Receipt? {
        requireCompatibleMembersCached()
        require(packetId in 1..65535) { "QoS 2 packet identifier must be between 1 and 65535" }
        requireOwnerFast(owner)
        return receipts.get(ReceiptKey(owner.clientId, owner.sessionId, packetId))?.detached()
    }

    private fun InboundQos2Receipt.detached(): InboundQos2Receipt {
        extensions?.validate()
        return copy(publication = publication?.let { it.copy(payload = it.payload.copyOf(), properties = it.properties?.copy()) })
    }

    override fun releaseInboundQos2(owner: SessionOwner, packetId: Int, expectedExchangeId: UUID?): ReleasedPublication? = transaction {
        requireOwnerFast(owner)
        require(packetId in 1..65535) { "QoS 2 packet identifier must be between 1 and 65535" }
        // Keep the same header -> quota -> queue -> receipt/work lock order as admission and completion.
        lockedQuotaBucket(owner.clientId)
        lockedPublicationQueue(owner.clientId)
        val key = ReceiptKey(owner.clientId, owner.sessionId, packetId)
        val receipt = receipts.get(key) ?: return@transaction null
        if (expectedExchangeId != null && receipt.exchangeId != expectedExchangeId) return@transaction null
        val publicationId = qos2PublicationId(receipt.exchangeId)
        val released = ReleasedPublication(publicationId, receipt.exchangeId, receipt.sourceOwner, receipt.receivedAtMillis)
        if (receipt.state == InboundQos2State.RELEASED) return@transaction released
        val publication = requireNotNull(receipt.publication)
        requireNotNull(receipt.extensions).validate()
        val now = clock.millis()
        check(publications.putIfAbsent(PublicationKey(receipt.sourceOwner.clientId, publicationId), StoredPublication(
            publicationId, receipt.sourceOwner, PublicationSource.Qos2(receipt.exchangeId),
            publication.copy(messageId = 0, isDup = false, payload = publication.payload.copyOf(), properties = publication.properties?.copy()),
            requireNotNull(receipt.extensions), scheduledAtMillis = now, expiryStartedAtMillis = receipt.receivedAtMillis,
            reservedPublicationBytes = receipt.reservedPublicationBytes
        ))) { "QoS 2 exchange already has durable publication work" }
        receipts.put(key, receipt.copy(state = InboundQos2State.RELEASED, publication = null, extensions = null,
            releasedAtMillis = now, reservedPublicationBytes = 0))
        released
    }

    override fun releaseInboundQos2Batch(owner: SessionOwner, packetIds: List<Int>): List<ReleasedPublication?> {
        if (packetIds.isEmpty()) return emptyList()
        if (packetIds.size == 1) return listOf(releaseInboundQos2(owner, packetIds[0]))
        return transaction {
            requireOwnerFast(owner)
            packetIds.forEach { packetId ->
                require(packetId in 1..65535) { "QoS 2 packet identifier must be between 1 and 65535" }
            }
            lockedQuotaBucket(owner.clientId)
            lockedPublicationQueue(owner.clientId)
            val keys = packetIds.mapTo(LinkedHashSet(packetIds.size)) { ReceiptKey(owner.clientId, owner.sessionId, it) }
            val existingMap = receipts.getAll(keys)
            val now = clock.millis()
            val updatedReceipts = LinkedHashMap<ReceiptKey, InboundQos2Receipt>(packetIds.size)
            val newPublications = LinkedHashMap<PublicationKey, StoredPublication>(packetIds.size)
            val results = ArrayList<ReleasedPublication?>(packetIds.size)

            for (packetId in packetIds) {
                val key = ReceiptKey(owner.clientId, owner.sessionId, packetId)
                val receipt = updatedReceipts[key] ?: existingMap[key]
                if (receipt == null) {
                    results.add(null)
                    continue
                }
                val publicationId = qos2PublicationId(receipt.exchangeId)
                val released = ReleasedPublication(publicationId, receipt.exchangeId, receipt.sourceOwner, receipt.receivedAtMillis)
                if (receipt.state == InboundQos2State.RELEASED) {
                    results.add(released)
                    continue
                }
                val publication = requireNotNull(receipt.publication)
                val extensions = requireNotNull(receipt.extensions).also { it.validate() }
                val pubKey = PublicationKey(receipt.sourceOwner.clientId, publicationId)
                check(pubKey !in newPublications) { "QoS 2 exchange already has durable publication work" }
                newPublications[pubKey] = StoredPublication(
                    publicationId, receipt.sourceOwner, PublicationSource.Qos2(receipt.exchangeId),
                    publication.copy(messageId = 0, isDup = false, payload = publication.payload.copyOf(), properties = publication.properties?.copy()),
                    extensions, scheduledAtMillis = now, expiryStartedAtMillis = receipt.receivedAtMillis,
                    reservedPublicationBytes = receipt.reservedPublicationBytes
                )
                updatedReceipts[key] = receipt.copy(
                    state = InboundQos2State.RELEASED, publication = null, extensions = null,
                    releasedAtMillis = now, reservedPublicationBytes = 0
                )
                results.add(released)
            }

            if (newPublications.isNotEmpty()) {
                check(publications.getAll(newPublications.keys).isEmpty()) { "QoS 2 exchange already has durable publication work" }
                publications.putAll(newPublications)
            }
            if (updatedReceipts.isNotEmpty()) {
                receipts.putAll(updatedReceipts)
            }
            results
        }
    }

    override fun getWill(sourceOwner: SessionOwner, willId: String): StoredSessionWill? = transaction {
        checkedHeader(sourceOwner.clientId)
        storedPublication(PublicationKey(sourceOwner.clientId, willPublicationId(willId)))
            ?.takeIf { it.sourceOwner == sourceOwner && it.source == PublicationSource.Will(willId) }
            ?.let { stored ->
                val lifecycle = requireNotNull(stored.willLifecycle)
                StoredSessionWill(willId, sourceOwner, stored.publication?.let {
                    SessionWillSpec(it.detached(), lifecycle.delayIntervalSeconds)
                }, lifecycle.closedAtMillis, lifecycle.sessionExpiresAtMillis, stored.scheduledAtMillis,
                    lifecycle.terminationCause, stored.state, stored.nextAttemptAtMillis, stored.attempt, stored.claimId,
                    stored.leaseUntilMillis, stored.firstPublishedAtMillis, stored.completedAtMillis, stored.lastFailureAtMillis)
            }
    }

    private fun closeWill(owner: SessionOwner, willId: String, closedAtMillis: Long, expiresAtMillis: Long?,
                          cause: SessionTerminationCause) {
        val quota = lockedQuotaBucket(owner.clientId)
        val key = PublicationKey(owner.clientId, willPublicationId(willId))
        val stored = checkNotNull(storedPublication(key)) { "Session Will reference is inconsistent" }
        check(stored.sourceOwner == owner && stored.source == PublicationSource.Will(willId)) { "Session Will owner is inconsistent" }
        if (cause == SessionTerminationCause.NORMAL_DISCONNECT) {
            check(stored.firstPublishedAtMillis == null) { "A started publication cannot be cancelled" }
            releasePendingPublication(owner.clientId, quota, stored.reservedPublicationBytes)
            publications.remove(key)
        } else {
            val lifecycle = requireNotNull(stored.willLifecycle)
            val delayedAt = Math.addExact(closedAtMillis, Math.multiplyExact(lifecycle.delayIntervalSeconds, 1000L))
            publications.put(key, stored.copy(scheduledAtMillis = minOf(delayedAt, expiresAtMillis ?: delayedAt),
                willLifecycle = lifecycle.copy(closedAtMillis = closedAtMillis, sessionExpiresAtMillis = expiresAtMillis,
                    terminationCause = cause), state = WillPublicationState.PENDING, nextAttemptAtMillis = null,
                attempt = 0, leaseUntilMillis = null, completedAtMillis = null, lastFailureAtMillis = null))
        }
    }

    private fun claimPublication(key: PublicationKey, nowMillis: Long, leaseMillis: Long): DurablePublication? = transaction {
        lockHeaderBinary(key.clientId)
        lockedQuotaBucket(key.clientId)
        val queue = lockedPublicationQueue(key.clientId)
        claimLockedPublication(key, nowMillis, leaseMillis, queue)
    }

    /** Caller already holds header -> quota -> queue locks in its transaction. */
    private fun claimLockedPublication(
        key: PublicationKey, nowMillis: Long, leaseMillis: Long, queue: PublicationQueue?
    ): DurablePublication? {
        val current = storedPublication(key) ?: return null
        if (current.source is PublicationSource.Qos2 && queue?.headId != key.publicationId) return null
        if (publicationDueAt(current.state, current.scheduledAtMillis, current.nextAttemptAtMillis,
                current.leaseUntilMillis)?.let { it <= nowMillis } != true) return null
        requireNotNull(current.extensions).validate()
        val claimed = current.copy(state = WillPublicationState.IN_FLIGHT,
            nextAttemptAtMillis = nowMillis, attempt = Math.addExact(current.attempt, 1),
            claimId = UUID.randomUUID().toString(), firstPublishedAtMillis = current.firstPublishedAtMillis ?: nowMillis,
            expiryStartedAtMillis = current.expiryStartedAtMillis ?: nowMillis,
            leaseUntilMillis = Math.addExact(nowMillis, leaseMillis))
        publications.put(key, claimed)
        return DurablePublication(claimed.publicationId, claimed.sourceOwner, requireNotNull(claimed.publication).detached(),
            requireNotNull(claimed.scheduledAtMillis), claimed.attempt, requireNotNull(claimed.claimId),
            requireNotNull(claimed.leaseUntilMillis), requireNotNull(claimed.firstPublishedAtMillis),
            requireNotNull(claimed.expiryStartedAtMillis), claimed.source, requireNotNull(claimed.extensions))
    }

    override fun preparePublicationDeliveries(
        publication: DurablePublication,
        candidates: List<PublicationDeliveryTarget>,
        scope: String
    ): List<PublicationDeliveryTarget>? {
        val clientId = publication.sourceOwner.clientId
        val precomputed = runCatching {
            require(scope.isNotEmpty())
            val frozen = candidates.map { target ->
                require(target.clientId.isNotEmpty() && target.sessionId.isNotEmpty() && target.effectiveQos in 0..2 &&
                    target.subscriptionIdentifiers.all { it in 1..268435455 })
                target.detached()
            }
            require(frozen.map { it.clientId to it.sessionId }.distinct().size == frozen.size)
            frozen to deliveryPlanBytes(clientId, publication.publicationId, scope, frozen)
        }.getOrNull()
        return transaction {
            lockHeaderBinary(clientId)
            val quota = lockedQuotaBucket(clientId)
            lockedPublicationQueue(clientId)
            val key = PublicationKey(clientId, publication.publicationId)
            val current = storedPublication(key) ?: return@transaction null
            val nowMillis = clock.millis()
            if (!current.matches(publication, nowMillis)) return@transaction null
            if (publication.isExpired(nowMillis)) return@transaction emptyList()
            require(scope.isNotEmpty()) { "Publication delivery scope must not be empty" }
            val hadExistingPlans = current.deliveryPlans.isNotEmpty()
            val targets = current.deliveryPlans[scope] ?: (precomputed?.first ?: candidates.map { target ->
                require(target.clientId.isNotEmpty() && target.sessionId.isNotEmpty() && target.effectiveQos in 0..2 &&
                    target.subscriptionIdentifiers.all { it in 1..268435455 }) { "Invalid publication delivery target" }
                target.detached()
            }).also { frozen ->
                require(frozen.map { it.clientId to it.sessionId }.distinct().size == frozen.size) {
                    "Publication delivery plan contains duplicate targets"
                }
                val bytes = precomputed?.second ?: deliveryPlanBytes(clientId, publication.publicationId, scope, frozen)
                val slots = frozen.size.toLong()
                val byteLimit = bucketLimit(clientId, publicationCapacity.maxDeliveryPlanBytes)
                val slotLimit = bucketLimit(clientId, publicationCapacity.maxDeliveryTargetSlots)
                if (bytes > byteLimit - quota.deliveryPlanBytes) throw PublicationCapacityExceededException(
                    "Delivery plan requires $bytes bytes with ${quota.deliveryPlanBytes} already reserved; bucket limit=$byteLimit. " +
                        "Increase ownedSessions.publicationCapacity.maxDeliveryPlanBytes and restart all nodes to retry")
                if (slots > slotLimit - quota.deliveryTargetSlots) throw PublicationCapacityExceededException(
                    "Delivery plan requires $slots target slots with ${quota.deliveryTargetSlots} already reserved; bucket limit=$slotLimit. " +
                        "Increase ownedSessions.publicationCapacity.maxDeliveryTargetSlots and restart all nodes to retry")
                publications.putAll(mapOf(
                    quotaBucketKey(clientId) to quota.copy(
                        deliveryPlanBytes = Math.addExact(quota.deliveryPlanBytes, bytes),
                        deliveryTargetSlots = Math.addExact(quota.deliveryTargetSlots, slots)
                    ),
                    key to current.copy(
                        deliveryPlans = current.deliveryPlans + (scope to frozen),
                        reservedDeliveryPlanBytes = Math.addExact(current.reservedDeliveryPlanBytes, bytes)
                    )
                ))
            }
            if (!hadExistingPlans) targets.map { it.detached() }
            else (current.deliveryPlans + (scope to targets)).values.flatten().distinctBy { it.clientId to it.sessionId }
                .filter { publications.get(deliveryKey(publication, it)) == null }.map { it.detached() }
        }
    }

    override fun preparePublicationDeliveriesBatch(
        items: List<PublicationPrepareBatchItem>
    ): List<List<PublicationDeliveryTarget>?> {
        if (items.isEmpty()) return emptyList()
        if (items.size == 1) {
            val item = items[0]
            return listOf(preparePublicationDeliveries(item.publication, item.candidates, item.scope))
        }
        class PreparedPlan(val frozen: List<PublicationDeliveryTarget>, val bytes: Long)
        val precomputed = items.map { item ->
            runCatching {
                require(item.scope.isNotEmpty())
                val frozen = item.candidates.map { target ->
                    require(target.clientId.isNotEmpty() && target.sessionId.isNotEmpty() && target.effectiveQos in 0..2 &&
                        target.subscriptionIdentifiers.all { it in 1..268435455 })
                    target.detached()
                }
                require(frozen.map { it.clientId to it.sessionId }.distinct().size == frozen.size)
                val bytes = deliveryPlanBytes(item.publication.sourceOwner.clientId, item.publication.publicationId, item.scope, frozen)
                PreparedPlan(frozen, bytes)
            }.getOrNull()
        }
        return transaction {
            val sourceClientIds = items.map { it.publication.sourceOwner.clientId }.distinct().sorted()
            sourceClientIds.forEach(::lockHeaderBinary)
            val bucketIndices = sourceClientIds.map(::quotaBucketIndex).distinct().sorted()
            val quotas = HashMap<Int, PublicationQuotaBucket>(bucketIndices.size)
            bucketIndices.forEach { idx -> quotas[idx] = lockedQuotaBucket(idx) }
            sourceClientIds.forEach(::lockedPublicationQueue)

            val pubKeys = items.mapTo(LinkedHashSet(items.size)) {
                PublicationKey(it.publication.sourceOwner.clientId, it.publication.publicationId)
            }
            val loadedEntries = publications.getAll(pubKeys)
            val storedPubs = HashMap<PublicationKey, StoredPublication>(loadedEntries.size)
            loadedEntries.forEach { (key, entry) ->
                storedPubs[key] = checkNotNull(entry as? StoredPublication) { "Publication key contains a control record" }
            }

            val now = clock.millis()
            val dirtyQuotas = HashSet<Int>()
            val dirtyPubKeys = LinkedHashSet<PublicationKey>()
            val allDeliveryKeys = LinkedHashSet<PublicationKey>()
            val pendingPlanByItem = ArrayList<List<PublicationDeliveryTarget>?>(items.size)

            for (index in items.indices) {
                val item = items[index]
                val publication = item.publication
                val clientId = publication.sourceOwner.clientId
                val pubKey = PublicationKey(clientId, publication.publicationId)
                val current = storedPubs[pubKey]
                if (current == null || !current.matches(publication, now)) {
                    pendingPlanByItem.add(null)
                    continue
                }
                if (publication.isExpired(now)) {
                    pendingPlanByItem.add(emptyList())
                    continue
                }
                require(item.scope.isNotEmpty()) { "Publication delivery scope must not be empty" }
                val hadExistingPlans = current.deliveryPlans.isNotEmpty()
                val existingScopeTargets = current.deliveryPlans[item.scope]
                val effectivePlans = if (existingScopeTargets != null) {
                    current.deliveryPlans
                } else {
                    val ready = precomputed[index]
                    val frozen: List<PublicationDeliveryTarget>
                    val bytes: Long
                    if (ready != null) {
                        frozen = ready.frozen
                        bytes = ready.bytes
                    } else {
                        frozen = item.candidates.map { target ->
                            require(target.clientId.isNotEmpty() && target.sessionId.isNotEmpty() && target.effectiveQos in 0..2 &&
                                target.subscriptionIdentifiers.all { it in 1..268435455 }) { "Invalid publication delivery target" }
                            target.detached()
                        }
                        require(frozen.map { it.clientId to it.sessionId }.distinct().size == frozen.size) {
                            "Publication delivery plan contains duplicate targets"
                        }
                        bytes = deliveryPlanBytes(clientId, publication.publicationId, item.scope, frozen)
                    }
                    val slots = frozen.size.toLong()
                    val bucketIdx = quotaBucketIndex(clientId)
                    val quota = checkNotNull(quotas[bucketIdx])
                    val byteLimit = bucketLimit(clientId, publicationCapacity.maxDeliveryPlanBytes)
                    val slotLimit = bucketLimit(clientId, publicationCapacity.maxDeliveryTargetSlots)
                    if (bytes > byteLimit - quota.deliveryPlanBytes) throw PublicationCapacityExceededException(
                        "Delivery plan requires $bytes bytes with ${quota.deliveryPlanBytes} already reserved; bucket limit=$byteLimit. " +
                            "Increase ownedSessions.publicationCapacity.maxDeliveryPlanBytes and restart all nodes to retry")
                    if (slots > slotLimit - quota.deliveryTargetSlots) throw PublicationCapacityExceededException(
                        "Delivery plan requires $slots target slots with ${quota.deliveryTargetSlots} already reserved; bucket limit=$slotLimit. " +
                            "Increase ownedSessions.publicationCapacity.maxDeliveryTargetSlots and restart all nodes to retry")
                    quotas[bucketIdx] = quota.copy(
                        deliveryPlanBytes = Math.addExact(quota.deliveryPlanBytes, bytes),
                        deliveryTargetSlots = Math.addExact(quota.deliveryTargetSlots, slots)
                    )
                    dirtyQuotas.add(bucketIdx)
                    val updatedPlans = current.deliveryPlans + (item.scope to frozen)
                    storedPubs[pubKey] = current.copy(
                        deliveryPlans = updatedPlans,
                        reservedDeliveryPlanBytes = Math.addExact(current.reservedDeliveryPlanBytes, bytes)
                    )
                    dirtyPubKeys.add(pubKey)
                    updatedPlans
                }
                val distinctTargets = if (effectivePlans.size == 1) {
                    effectivePlans.values.first()
                } else {
                    effectivePlans.values.flatten().distinctBy { it.clientId to it.sessionId }
                }
                // Progress rows can only exist if a delivery plan was already committed earlier.
                if (hadExistingPlans) {
                    distinctTargets.forEach { target -> allDeliveryKeys.add(deliveryKey(publication, target)) }
                }
                pendingPlanByItem.add(distinctTargets)
            }

            val existingDeliveries = if (allDeliveryKeys.isEmpty()) emptyMap() else publications.getAll(allDeliveryKeys)
            val toPut = LinkedHashMap<PublicationKey, PublicationEntry>(dirtyQuotas.size + dirtyPubKeys.size)
            dirtyQuotas.forEach { idx -> toPut[quotaBucketKey(idx)] = checkNotNull(quotas[idx]) }
            dirtyPubKeys.forEach { key -> toPut[key] = checkNotNull(storedPubs[key]) }
            if (toPut.isNotEmpty()) publications.putAll(toPut)

            items.indices.map { i ->
                val targets = pendingPlanByItem[i] ?: return@map null
                val publication = items[i].publication
                if (existingDeliveries.isEmpty()) targets.map { it.detached() }
                else targets.filter { deliveryKey(publication, it) !in existingDeliveries }.map { it.detached() }
            }
        }
    }

    override fun acceptPublicationDelivery(
        publication: DurablePublication,
        target: PublicationDeliveryTarget,
        targetOwner: SessionOwner?,
        outbound: InflightMessage?
    ): PublicationDeliveryResult = recordPublicationDelivery(publication, target, targetOwner, outbound, skip = false)

    override fun skipPublicationDelivery(
        publication: DurablePublication,
        target: PublicationDeliveryTarget,
        targetOwner: SessionOwner
    ): PublicationDeliveryResult = recordPublicationDelivery(publication, target, targetOwner, null, skip = true)

    override fun acceptPublicationDeliveryBatch(items: List<PublicationDeliveryBatchItem>): List<PublicationDeliveryResult> {
        if (items.isEmpty()) return emptyList()
        if (items.size == 1) {
            val item = items[0]
            return listOf(recordPublicationDelivery(item.publication, item.target, item.targetOwner, item.outbound, item.skip))
        }
        return transaction { acceptPublicationDeliveryBatchLocked(items) }
    }

    private fun acceptPublicationDeliveryBatchLocked(items: List<PublicationDeliveryBatchItem>): List<PublicationDeliveryResult> {
            val targetClientIds = items.mapTo(HashSet()) { it.target.clientId }
            val allHeaderIds = items.flatMap { listOf(it.publication.sourceOwner.clientId, it.target.clientId) }.distinct().sorted()
            val targetHeaders = HashMap<String, SessionHeader?>(targetClientIds.size)
            allHeaderIds.forEach { id ->
                if (id in targetClientIds) targetHeaders[id] = checkedHeader(id)
                else lockHeaderBinary(id)
            }
            val sourceClientIds = items.map { it.publication.sourceOwner.clientId }.distinct().sorted()
            sourceClientIds.map(::quotaBucketIndex).distinct().sorted().forEach { index ->
                publications.get(quotaBucketKey(index))
            }
            sourceClientIds.forEach(::lockedPublicationQueue)

            val now = clock.millis()
            val dirtyTargetHeaders = HashSet<String>()
            val inflightToPut = LinkedHashMap<InflightKey, SerializableInflightMessage>(items.size)
            val progressToPut = LinkedHashMap<PublicationKey, PublicationDeliveryEntry>(items.size)
            val results = ArrayList<PublicationDeliveryResult>(items.size)

            val lookupKeys = LinkedHashSet<PublicationKey>(items.size * 2)
            items.forEach { item ->
                val sourceClientId = item.publication.sourceOwner.clientId
                lookupKeys.add(PublicationKey(sourceClientId, item.publication.publicationId))
                lookupKeys.add(deliveryKey(item.publication, item.target))
            }
            val loadedEntries = publications.getAll(lookupKeys)
            val inflightKeys = LinkedHashSet<InflightKey>()
            items.forEach { item ->
                val outbound = item.outbound
                val targetHeader = targetHeaders[item.target.clientId]
                val transientTarget = targetHeader?.let { it.protocolVersion == 4 && it.expiryIntervalSeconds == 0L } == true
                if (outbound != null && !transientTarget) {
                    inflightKeys.add(InflightKey(item.target.clientId, item.target.sessionId,
                        InflightDirection.OUTBOUND, outbound.messageId))
                }
            }
            val existingInflight = if (inflightKeys.isEmpty()) emptyMap() else inflight.getAll(inflightKeys)
            val blockedPublishers = HashMap<String, String>()
            val outboundIdsByTarget = HashMap<String, LinkedHashSet<Int>>()
            val outboundBytesByTarget = HashMap<String, Long>()

            for (item in items) {
                val publication = item.publication
                val target = item.target
                val clientId = publication.sourceOwner.clientId
                val publicationId = publication.publicationId
                val priorBlock = blockedPublishers[clientId]
                if (priorBlock != null && priorBlock != publicationId) {
                    results.add(PublicationDeliveryResult.RETRY)
                    continue
                }
                val currentEntry = loadedEntries[PublicationKey(clientId, publicationId)]
                val current = currentEntry?.let {
                    check(it is StoredPublication) { "Publication key contains a control record" }
                    it
                }
                if (current == null || !current.matches(publication, now)) {
                    results.add(PublicationDeliveryResult.STALE)
                    blockedPublishers[clientId] = publicationId
                    continue
                }
                check(current.deliveryPlans.values.any { target in it }) { "Target is not in a frozen publication delivery plan" }
                val progressKey = deliveryKey(publication, target)
                val previous = progressToPut[progressKey] ?: loadedEntries[progressKey]
                if (previous != null) {
                    check(previous is PublicationDeliveryEntry) { "Delivery progress key has an incompatible record" }
                    results.add(if (previous.accepted) PublicationDeliveryResult.ALREADY_ACCEPTED else PublicationDeliveryResult.SKIPPED)
                    continue
                }
                val header = targetHeaders[target.clientId]
                if (publication.isExpired(now) || header == null || header.retired ||
                    header.sessionId != target.sessionId ||
                    header.expiresAtMillis?.let { it <= now } == true) {
                    progressToPut[progressKey] = PublicationDeliveryEntry(accepted = false)
                    results.add(PublicationDeliveryResult.SKIPPED)
                    continue
                }
                if (item.targetOwner == null || header.owner != item.targetOwner || header.state != SessionConnectionState.ACTIVE) {
                    results.add(PublicationDeliveryResult.RETRY)
                    blockedPublishers[clientId] = publicationId
                    continue
                }
                if (item.skip) {
                    progressToPut[progressKey] = PublicationDeliveryEntry(accepted = false)
                    results.add(PublicationDeliveryResult.SKIPPED)
                    continue
                }
                if (target.effectiveQos == 0) {
                    require(item.outbound == null) { "QoS 0 delivery cannot create an outbound record" }
                } else {
                    val message = requireNotNull(item.outbound) { "QoS 1/2 delivery requires an outbound record" }
                    require(message.messageId in 1..65535 && message.effectiveQos.value() == target.effectiveQos &&
                        message.deliveryIdentity == deliveryIdentity(publication, target)) { "Outbound delivery identity does not match the frozen target" }
                    // Transient MQTT 3.1.1 clean sessions cannot survive reconnect, so their outbound state stays runtime-only.
                    if (!(header.protocolVersion == 4 && header.expiryIntervalSeconds == 0L)) {
                        val inflightKey = InflightKey(target.clientId, target.sessionId, InflightDirection.OUTBOUND, message.messageId)
                        val existing = inflightToPut[inflightKey] ?: existingInflight[inflightKey]
                        val targetOutboundIds = outboundIdsByTarget.getOrPut(target.clientId) {
                            LinkedHashSet(header.outboundPacketIds)
                        }
                        check(existing == null && message.messageId !in targetOutboundIds) { "Delivery packet identifier is already in use" }
                        val stored = SerializableInflightMessage.from(message)
                        val currentBytes = outboundBytesByTarget.getOrPut(target.clientId) { header.outboundBytes }
                        val nextBytes = try {
                            outboundContentBytes(stored, maxOutboundBytesPerSession - currentBytes)
                        } catch (_: SessionOutboundCapacityExceededException) {
                            results.add(PublicationDeliveryResult.RETRY)
                            blockedPublishers[clientId] = publicationId
                            continue
                        }
                        inflightToPut[inflightKey] = stored
                        targetOutboundIds.add(message.messageId)
                        outboundBytesByTarget[target.clientId] = currentBytes + nextBytes
                        dirtyTargetHeaders.add(target.clientId)
                    }
                }
                progressToPut[progressKey] = PublicationDeliveryEntry(accepted = true)
                results.add(PublicationDeliveryResult.ACCEPTED)
            }

            if (inflightToPut.isNotEmpty()) inflight.putAll(inflightToPut)
            dirtyTargetHeaders.forEach { targetId ->
                val header = requireNotNull(targetHeaders[targetId])
                headers.put(targetId, header.copy(
                    outboundPacketIds = requireNotNull(outboundIdsByTarget[targetId]),
                    outboundBytes = requireNotNull(outboundBytesByTarget[targetId])
                ))
            }
            if (progressToPut.isNotEmpty()) publications.putAll(progressToPut)
            return results
    }

    private fun recordPublicationDelivery(
        publication: DurablePublication,
        target: PublicationDeliveryTarget,
        targetOwner: SessionOwner?,
        outbound: InflightMessage?,
        skip: Boolean
    ): PublicationDeliveryResult = transaction {
        val clientId = publication.sourceOwner.clientId
        // Every cross-session operation acquires all headers before quota/work/inflight. In
        // particular A -> B and B -> A cannot each hold its source while waiting for its target.
        var targetHeader: SessionHeader? = null
        listOf(clientId, target.clientId).distinct().sorted().forEach { id ->
            if (id == target.clientId) targetHeader = checkedHeader(id)
            else lockHeaderBinary(id)
        }
        lockedQuotaBucket(clientId)
        lockedPublicationQueue(clientId)
        val current = storedPublication(PublicationKey(clientId, publication.publicationId))
            ?: return@transaction PublicationDeliveryResult.STALE
        if (!current.matches(publication, clock.millis())) return@transaction PublicationDeliveryResult.STALE
        check(current.deliveryPlans.values.any { target in it }) { "Target is not in a frozen publication delivery plan" }
        val progressKey = deliveryKey(publication, target)
        val previous = publications.get(progressKey)
        if (previous != null) {
            check(previous is PublicationDeliveryEntry) { "Delivery progress key has an incompatible record" }
            return@transaction if (previous.accepted) PublicationDeliveryResult.ALREADY_ACCEPTED else PublicationDeliveryResult.SKIPPED
        }
        val header = targetHeader
        val nowMillis = clock.millis()
        if (publication.isExpired(nowMillis) || header == null || header.retired ||
            header.sessionId != target.sessionId ||
            header.expiresAtMillis?.let { it <= nowMillis } == true) {
            publications.put(progressKey, PublicationDeliveryEntry(accepted = false))
            return@transaction PublicationDeliveryResult.SKIPPED
        }
        if (targetOwner == null) {
            return@transaction acceptOfflinePublicationDeliveryLocked(
                publication, target, header, progressKey, skip, outbound, nowMillis)
        }
        if (header.owner != targetOwner || header.state != SessionConnectionState.ACTIVE) {
            return@transaction PublicationDeliveryResult.RETRY
        }
        if (skip) {
            publications.put(progressKey, PublicationDeliveryEntry(accepted = false))
            return@transaction PublicationDeliveryResult.SKIPPED
        }
        if (target.effectiveQos == 0) {
            require(outbound == null) { "QoS 0 delivery cannot create an outbound record" }
        } else {
            val message = requireNotNull(outbound) { "QoS 1/2 delivery requires an outbound record" }
            require(message.messageId in 1..65535 && message.effectiveQos.value() == target.effectiveQos &&
                message.deliveryIdentity == deliveryIdentity(publication, target)) { "Outbound delivery identity does not match the frozen target" }
            if (!(header.protocolVersion == 4 && header.expiryIntervalSeconds == 0L)) {
                val inflightKey = InflightKey(target.clientId, target.sessionId, InflightDirection.OUTBOUND, message.messageId)
                val existing = inflight.get(inflightKey)
                check(existing == null && message.messageId !in header.outboundPacketIds) { "Delivery packet identifier is already in use" }
                val stored = SerializableInflightMessage.from(message)
                val outboundBytes = try {
                    replacedOutboundBytes(header, null, stored)
                } catch (_: SessionOutboundCapacityExceededException) {
                    return@transaction PublicationDeliveryResult.RETRY
                }
                inflight.put(inflightKey, stored)
                headers.put(target.clientId, header.copy(outboundPacketIds = header.outboundPacketIds + message.messageId,
                    outboundBytes = outboundBytes))
            }
        }
        publications.put(progressKey, PublicationDeliveryEntry(accepted = true))
        PublicationDeliveryResult.ACCEPTED
    }

    private fun acceptOfflinePublicationDeliveryLocked(
        publication: DurablePublication,
        target: PublicationDeliveryTarget,
        header: SessionHeader,
        progressKey: PublicationKey,
        skip: Boolean,
        outbound: InflightMessage?,
        nowMillis: Long
    ): PublicationDeliveryResult {
        if (header.state == SessionConnectionState.ACTIVE) return PublicationDeliveryResult.RETRY
        if (skip) {
            publications.put(progressKey, PublicationDeliveryEntry(accepted = false))
            return PublicationDeliveryResult.SKIPPED
        }
        if (header.protocolVersion == 4 && header.expiryIntervalSeconds == 0L) {
            publications.put(progressKey, PublicationDeliveryEntry(accepted = false))
            return PublicationDeliveryResult.SKIPPED
        }
        if (target.effectiveQos == 0) {
            require(outbound == null) { "QoS 0 delivery cannot create an outbound record" }
            publications.put(progressKey, PublicationDeliveryEntry(accepted = true))
            return PublicationDeliveryResult.ACCEPTED
        }
        require(outbound == null) { "Offline delivery assigns its outbound record inside the ledger transaction" }
        val session = SessionIdentity(target.clientId, target.sessionId)
        val template = offlineOutboundMessage(publication, target, header.protocolVersion, 0, nowMillis)
        val bytes = outboundContentBytes(template, maxOutboundBytesPerSession)
        val available = if (header.outboundPacketIds.size == 65535 ||
            bytes > maxOutboundBytesPerSession - header.outboundBytes) {
            reclaimExpiredOfflineOutbound(session, header, nowMillis)
        } else header
        if (bytes > maxOutboundBytesPerSession - available.outboundBytes || available.outboundPacketIds.size >= 65535) {
            if (available !== header) headers.put(target.clientId, available)
            return PublicationDeliveryResult.RETRY
        }
        val packetId = (0 until 65535).asSequence()
            .map { offset -> (available.outboundPacketIds.size + offset) % 65535 + 1 }
            .first { it !in available.outboundPacketIds }
        val inflightKey = InflightKey(target.clientId, target.sessionId, InflightDirection.OUTBOUND, packetId)
        check(inflight.get(inflightKey) == null && packetId !in available.outboundPacketIds) {
            "Delivery packet identifier is already in use"
        }
        val stored = template.copy(messageId = packetId, message = template.message.copy(messageId = packetId))
        inflight.put(inflightKey, stored)
        headers.put(target.clientId, available.copy(
            outboundPacketIds = available.outboundPacketIds + packetId,
            outboundBytes = available.outboundBytes + bytes))
        publications.put(progressKey, PublicationDeliveryEntry(accepted = true))
        return PublicationDeliveryResult.ACCEPTED
    }

    private fun offlineOutboundMessage(
        publication: DurablePublication,
        target: PublicationDeliveryTarget,
        protocolVersion: Int,
        packetId: Int,
        nowMillis: Long
    ): SerializableInflightMessage {
        val base = requireNotNull(publication.currentMessage(nowMillis)) {
            "Expired publication cannot create an offline outbound record"
        }
        val rawProperties = base.properties()?.withoutTopicAlias()
        val properties = if (protocolVersion == 5) {
            val effective = when {
                target.subscriptionIdentifiers.isNotEmpty() ->
                    (rawProperties?.copy() ?: MqttProperties()).apply {
                        setSubscriptionIdentifiers(target.subscriptionIdentifiers)
                    }
                rawProperties == null || rawProperties.isEmpty() -> null
                else -> rawProperties.copy()
            }
            effective?.let(MqttPropertiesJson::toJson)
        } else null
        val message = JsonPublishMessage.from(base).copy(
            messageId = packetId,
            qosLevel = target.effectiveQos,
            isDup = false,
            isRetain = target.isRetain,
            properties = properties
        )
        return SerializableInflightMessage(
            packetId,
            message,
            MqttQoS.valueOf(target.effectiveQos),
            publication.publication.topicName,
            createdAt = nowMillis,
            lastSendAt = nowMillis,
            status = if (target.effectiveQos == 2) InflightStatus.WAITING_FOR_PUBREC
                else InflightStatus.WAITING_FOR_FIRST_SEND,
            deliveryIdentity = deliveryIdentity(publication, target),
            expiresAtMillis = publication.expiresAtMillis()
        )
    }

    private fun PublicationDeliveryTarget.detached(): PublicationDeliveryTarget =
        copy(subscriptionIdentifiers = subscriptionIdentifiers.toList())

    private fun deliveryIdentity(publication: DurablePublication, target: PublicationDeliveryTarget) =
        PublicationDeliveryIdentity(publication.publicationId, target.clientId, target.sessionId)

    private fun deliveryKey(publication: DurablePublication, target: PublicationDeliveryTarget) =
        PublicationKey(publication.sourceOwner.clientId, publication.publicationId, deliveryIdentity(publication, target))

    private fun deliveryPlanBytes(sourceClientId: String, publicationId: String, scope: String,
                                  targets: List<PublicationDeliveryTarget>): Long {
        // Deterministic conservative upper bound for the frozen plan and every terminal
        // progress record without allocating JSON/Jackson encodings on the dispatch hot path.
        var bytes = 160L + 2L * utf8ByteLength(sourceClientId) + 2L * utf8ByteLength(publicationId) +
            utf8ByteLength(scope)
        targets.forEach { target ->
            bytes += 160L + utf8ByteLength(target.clientId) + utf8ByteLength(target.sessionId) +
                8L * target.subscriptionIdentifiers.size
            // Reserve every possible terminal progress row before accepting the first target.
            // This includes the source identity repeated in each physical key; slots separately
            // bound per-record overhead beyond these complete logical encodings.
            bytes += 224L + 2L * utf8ByteLength(publicationId) + 2L * utf8ByteLength(sourceClientId) +
                utf8ByteLength(target.clientId) + utf8ByteLength(target.sessionId)
        }
        return bytes
    }

    override fun applyRetainedPublication(publication: DurablePublication): Boolean {
        val retained = retainedMessages
        val delta = transaction {
            val key = PublicationKey(publication.sourceOwner.clientId, publication.publicationId)
            val current = storedPublication(key) ?: return@transaction null
            if (!current.matches(publication, clock.millis())) return@transaction null
            if (current.retainedApplied) return@transaction 0
            val message = checkNotNull(current.publication)
            require(message.isRetain) { "Publication has no retained mutation" }
            val topic = message.topicName
            val originalMessage = message.toMqttPublishMessage()
            val receivedAtMillis = checkNotNull(current.expiryStartedAtMillis)
            val expired = originalMessage.expiresAtMillis(receivedAtMillis)?.let { it <= clock.millis() } == true
            val change = if (message.payload.isEmpty() || expired) {
                val removed = if (quotaLedger == null) {
                    // Obtaining the topic lock may wait behind an ordinary retained writer.
                    val previous = retained.get(topic)
                    if (!current.matches(publication, clock.millis())) return@transaction null
                    retained.remove(topic)
                } else {
                    quotaLedger.removeRetainedInTransaction(retained, topic) {
                        current.matches(publication, clock.millis())
                    } ?: return@transaction null
                }
                if (removed) -1 else 0
            } else {
                val record = RetainedMessageRecord.fromMessage(topic, originalMessage).apply {
                    timestamp = receivedAtMillis
                }
                val added = if (quotaLedger == null) {
                    val previous = retained.get(topic)
                    if (!current.matches(publication, clock.millis())) return@transaction null
                    retained.put(topic, record)
                    previous == null
                } else {
                    quotaLedger.putRetainedInTransaction(retained, topic, record) {
                        current.matches(publication, clock.millis())
                    } ?: return@transaction null
                }
                if (added) 1 else 0
            }
            publications.put(key, current.copy(retainedApplied = true))
            change
        } ?: return false
        if (delta > 0) Application.metricsCollector?.incrementRetainedMessages()
        if (delta < 0) Application.metricsCollector?.decrementRetainedMessages()
        return true
    }

    override fun completePublication(publication: DurablePublication, completedAtMillis: Long): Boolean = transaction {
        require(completedAtMillis >= 0) { "Publication completion time must not be negative" }
        val header = if (publication.source is PublicationSource.Qos2) {
            lockHeaderBinary(publication.sourceOwner.clientId)
            null
        } else {
            checkedHeader(publication.sourceOwner.clientId)
        }
        val quota = lockedQuotaBucket(publication.sourceOwner.clientId)
        val queue = lockedPublicationQueue(publication.sourceOwner.clientId)
        val key = PublicationKey(publication.sourceOwner.clientId, publication.publicationId)
        val current = storedPublication(key) ?: return@transaction false
        val nowMillis = clock.millis()
        if (!current.matches(publication, nowMillis)) return@transaction false
        if (current.publication?.isRetain == true && !current.retainedApplied) return@transaction false
        val expired = publication.isExpired(nowMillis)
        val targets = current.deliveryPlans.values.flatten()
        if (!expired && (current.deliveryPlans.isEmpty() || targets.any { publications.get(deliveryKey(publication, it)) == null })) {
            return@transaction false
        }
        targets.map { deliveryKey(publication, it) }.distinct().forEach { publications.remove(it) }
        check(quota.deliveryPlanBytes >= current.reservedDeliveryPlanBytes &&
            quota.deliveryTargetSlots >= targets.size.toLong()) { "Publication delivery quota is inconsistent" }
        val releasedQuota = releasePendingPublication(publication.sourceOwner.clientId, quota.copy(
            deliveryPlanBytes = quota.deliveryPlanBytes - current.reservedDeliveryPlanBytes,
            deliveryTargetSlots = quota.deliveryTargetSlots - targets.size.toLong()), current.reservedPublicationBytes)
        if (current.source is PublicationSource.Qos2) {
            check(queue?.headId == key.publicationId) { "Only the publisher queue head can complete" }
            unlinkPublication(key.clientId, key.publicationId, queue)
            publications.remove(key)
        } else if (releasedQuota.completedWillMarkers >= bucketLimit(key.clientId, publicationCapacity.maxCompletedWillMarkers)) {
            // This diagnostic retention budget must never turn accepted work back into a retry.
            detachCompletedWill(header, current, key)
            publications.remove(key)
        } else {
            publications.put(quotaBucketKey(key.clientId), releasedQuota.copy(
                completedWillMarkers = Math.addExact(releasedQuota.completedWillMarkers, 1)))
            publications.put(key, current.copy(state = WillPublicationState.COMPLETED, publication = null, extensions = null,
                claimId = null, leaseUntilMillis = null, nextAttemptAtMillis = null, completedAtMillis = completedAtMillis,
                reservedPublicationBytes = 0, deliveryPlans = emptyMap(), reservedDeliveryPlanBytes = 0))
        }
        true
    }

    override fun completePublicationBatch(
        publicationsToComplete: List<DurablePublication>,
        completedAtMillis: Long
    ): List<Boolean> {
        if (publicationsToComplete.isEmpty()) return emptyList()
        if (publicationsToComplete.size == 1) {
            return listOf(completePublication(publicationsToComplete[0], completedAtMillis))
        }
        return transaction { completePublicationBatchLocked(publicationsToComplete, completedAtMillis) }
    }

    private fun completePublicationBatchLocked(
        publicationsToComplete: List<DurablePublication>,
        completedAtMillis: Long
    ): List<Boolean> {
            require(completedAtMillis >= 0) { "Publication completion time must not be negative" }
            val willClientIds = publicationsToComplete.filter { it.source !is PublicationSource.Qos2 }
                .mapTo(HashSet()) { it.sourceOwner.clientId }
            val sourceClientIds = publicationsToComplete.map { it.sourceOwner.clientId }.distinct().sorted()
            val headersMap = HashMap<String, SessionHeader?>(willClientIds.size)
            sourceClientIds.forEach { clientId ->
                if (clientId in willClientIds) headersMap[clientId] = checkedHeader(clientId)
                else lockHeaderBinary(clientId)
            }
            val bucketIndices = sourceClientIds.map(::quotaBucketIndex).distinct().sorted()
            val quotas = HashMap<Int, PublicationQuotaBucket>(bucketIndices.size)
            bucketIndices.forEach { idx -> quotas[idx] = lockedQuotaBucket(idx) }
            val queues = HashMap<String, PublicationQueue?>(sourceClientIds.size)
            sourceClientIds.forEach { clientId -> queues[clientId] = lockedPublicationQueue(clientId) }

            val initialKeys = LinkedHashSet<PublicationKey>(publicationsToComplete.size * 2)
            publicationsToComplete.forEach { pub ->
                initialKeys.add(PublicationKey(pub.sourceOwner.clientId, pub.publicationId))
                if (pub.source is PublicationSource.Qos2) {
                    initialKeys.add(queueNodeKey(pub.sourceOwner.clientId, pub.publicationId))
                }
            }
            val initialEntries = publications.getAll(initialKeys)

            val secondaryKeys = LinkedHashSet<PublicationKey>()
            val now = clock.millis()
            publicationsToComplete.forEach { pub ->
                val clientId = pub.sourceOwner.clientId
                val pubKey = PublicationKey(clientId, pub.publicationId)
                val current = initialEntries[pubKey]?.let {
                    checkNotNull(it as? StoredPublication) { "Publication key contains a control record" }
                } ?: return@forEach
                if (!current.matches(pub, now)) return@forEach
                current.deliveryPlans.values.forEach { targets ->
                    targets.forEach { target -> secondaryKeys.add(deliveryKey(pub, target)) }
                }
                if (current.source is PublicationSource.Qos2) {
                    val node = initialEntries[queueNodeKey(clientId, pub.publicationId)] as? PublicationQueueNode
                    node?.nextId?.let { nextId -> secondaryKeys.add(queueNodeKey(clientId, nextId)) }
                }
            }
            secondaryKeys.removeAll(initialKeys)
            val secondaryEntries = if (secondaryKeys.isEmpty()) emptyMap() else publications.getAll(secondaryKeys)

            val keysToRemove = LinkedHashSet<PublicationKey>()
            val entriesToPut = LinkedHashMap<PublicationKey, PublicationEntry>()
            val dirtyQuotas = HashSet<Int>()
            val results = ArrayList<Boolean>(publicationsToComplete.size)

            fun readQueueNode(clientId: String, pubId: String): PublicationQueueNode {
                val nodeKey = queueNodeKey(clientId, pubId)
                val entry = entriesToPut[nodeKey] ?: initialEntries[nodeKey] ?: secondaryEntries[nodeKey] ?: publications.get(nodeKey)
                return checkNotNull(entry as? PublicationQueueNode) { "Publication queue node is missing or incompatible" }
            }

            for (publication in publicationsToComplete) {
                val clientId = publication.sourceOwner.clientId
                val pubKey = PublicationKey(clientId, publication.publicationId)
                if (pubKey in keysToRemove) {
                    results.add(false)
                    continue
                }
                val rawCurrent = entriesToPut[pubKey] ?: initialEntries[pubKey]
                val current = rawCurrent?.let {
                    checkNotNull(it as? StoredPublication) { "Publication key contains a control record" }
                }
                if (current == null || !current.matches(publication, now)) {
                    results.add(false)
                    continue
                }
                if (current.publication?.isRetain == true && !current.retainedApplied) {
                    results.add(false)
                    continue
                }
                val expired = publication.isExpired(now)
                val targets = current.deliveryPlans.values.flatten()
                if (!expired && (current.deliveryPlans.isEmpty() || targets.any { deliveryKey(publication, it) !in secondaryEntries })) {
                    results.add(false)
                    continue
                }
                targets.map { deliveryKey(publication, it) }.distinct().forEach { dKey ->
                    entriesToPut.remove(dKey)
                    keysToRemove.add(dKey)
                }
                val bucketIdx = quotaBucketIndex(clientId)
                val quota = checkNotNull(quotas[bucketIdx])
                check(quota.deliveryPlanBytes >= current.reservedDeliveryPlanBytes &&
                    quota.deliveryTargetSlots >= targets.size.toLong()) { "Publication delivery quota is inconsistent" }
                check(quota.pendingPublications > 0 && current.reservedPublicationBytes >= 0 &&
                    quota.pendingBytes >= current.reservedPublicationBytes) { "Pending publication quota is inconsistent" }
                var releasedQuota = quota.copy(
                    pendingPublications = quota.pendingPublications - 1,
                    pendingBytes = quota.pendingBytes - current.reservedPublicationBytes,
                    deliveryPlanBytes = quota.deliveryPlanBytes - current.reservedDeliveryPlanBytes,
                    deliveryTargetSlots = quota.deliveryTargetSlots - targets.size.toLong()
                )
                if (current.source is PublicationSource.Qos2) {
                    val currentQueue = queues[clientId]
                    check(currentQueue?.headId == pubKey.publicationId) { "Only the publisher queue head can complete" }
                    val node = readQueueNode(clientId, pubKey.publicationId)
                    check(node.previousId == null && (node.nextId == null) == (currentQueue.tailId == pubKey.publicationId)) {
                        "Publication queue endpoints are inconsistent"
                    }
                    val nodeKey = queueNodeKey(clientId, pubKey.publicationId)
                    entriesToPut.remove(nodeKey)
                    keysToRemove.add(nodeKey)
                    val qKey = queueKey(clientId)
                    if (node.nextId != null) {
                        val nextNode = readQueueNode(clientId, node.nextId)
                        check(nextNode.previousId == pubKey.publicationId) { "Publication queue successor is inconsistent" }
                        val nextNodeKey = queueNodeKey(clientId, node.nextId)
                        keysToRemove.remove(nextNodeKey)
                        entriesToPut[nextNodeKey] = nextNode.copy(previousId = null)
                        val nextQueue = PublicationQueue(node.nextId, currentQueue.tailId)
                        queues[clientId] = nextQueue
                        keysToRemove.remove(qKey)
                        entriesToPut[qKey] = nextQueue
                    } else {
                        queues[clientId] = null
                        entriesToPut.remove(qKey)
                        keysToRemove.add(qKey)
                    }
                    entriesToPut.remove(pubKey)
                    keysToRemove.add(pubKey)
                } else if (releasedQuota.completedWillMarkers >= bucketLimit(clientId, publicationCapacity.maxCompletedWillMarkers)) {
                    val header = headersMap[clientId]
                    detachCompletedWill(header, current, pubKey)
                    val willId = (current.source as? PublicationSource.Will)?.willId
                    if (willId != null && header?.willId == willId) {
                        headersMap[clientId] = header.copy(willId = null)
                    }
                    entriesToPut.remove(pubKey)
                    keysToRemove.add(pubKey)
                } else {
                    releasedQuota = releasedQuota.copy(
                        completedWillMarkers = Math.addExact(releasedQuota.completedWillMarkers, 1)
                    )
                    keysToRemove.remove(pubKey)
                    entriesToPut[pubKey] = current.copy(
                        state = WillPublicationState.COMPLETED, publication = null, extensions = null,
                        claimId = null, leaseUntilMillis = null, nextAttemptAtMillis = null,
                        completedAtMillis = completedAtMillis, reservedPublicationBytes = 0,
                        deliveryPlans = emptyMap(), reservedDeliveryPlanBytes = 0
                    )
                }
                quotas[bucketIdx] = releasedQuota
                dirtyQuotas.add(bucketIdx)
                results.add(true)
            }

            dirtyQuotas.forEach { idx ->
                val qKey = quotaBucketKey(idx)
                keysToRemove.remove(qKey)
                entriesToPut[qKey] = checkNotNull(quotas[idx])
            }
            if (keysToRemove.isNotEmpty()) publications.removeAll(keysToRemove)
            if (entriesToPut.isNotEmpty()) publications.putAll(entriesToPut)
            return results
    }

    override fun failPublication(publication: DurablePublication, retryAtMillis: Long, failedAtMillis: Long): Boolean = transaction {
        require(failedAtMillis >= 0 && retryAtMillis >= failedAtMillis) { "Retry deadline must not precede failure time" }
        lockHeaderBinary(publication.sourceOwner.clientId)
        lockedQuotaBucket(publication.sourceOwner.clientId)
        lockedPublicationQueue(publication.sourceOwner.clientId)
        val key = PublicationKey(publication.sourceOwner.clientId, publication.publicationId)
        val current = storedPublication(key) ?: return@transaction false
        if (!current.matches(publication, clock.millis())) return@transaction false
        publications.put(key, current.copy(state = WillPublicationState.PENDING, claimId = null, leaseUntilMillis = null,
            nextAttemptAtMillis = retryAtMillis, lastFailureAtMillis = failedAtMillis))
        true
    }

    private fun StoredPublication.matches(publication: DurablePublication, nowMillis: Long): Boolean =
        sourceOwner == publication.sourceOwner && source == publication.source && state == WillPublicationState.IN_FLIGHT &&
            claimId == publication.claimId && attempt == publication.attempt &&
            leaseUntilMillis == publication.leaseUntilMillis && leaseUntilMillis?.let { it > nowMillis } == true

    private fun cleanupCompletedPublication(candidate: PublicationCandidate, nowMillis: Long): Boolean = transaction {
        val header = checkedHeader(candidate.key.clientId)
        val quota = lockedQuotaBucket(candidate.key.clientId)
        val current = storedPublication(candidate.key) ?: return@transaction false
        val completedAt = current.completedAtMillis ?: return@transaction false
        if (current.state != WillPublicationState.COMPLETED || completedAt != candidate.completedAtMillis ||
            completedAt > nowMillis || nowMillis - completedAt < COMPLETED_PUBLICATION_RETENTION_MILLIS) return@transaction false
        releaseCompletedWillMarker(candidate.key.clientId, quota)
        detachCompletedWill(header, current, candidate.key)
        publications.remove(candidate.key)
    }

    private fun detachCompletedWill(header: SessionHeader?, current: StoredPublication, key: PublicationKey) {
        val willId = (current.source as? PublicationSource.Will)?.willId
        if (willId != null && header?.willId == willId) {
            check(header.owner == current.sourceOwner) { "Completed Will reference has an inconsistent owner" }
            headers.put(key.clientId, header.copy(willId = null))
        }
    }

    private fun cleanupReleasedReceipt(candidate: ReleasedReceiptCandidate, nowMillis: Long): Boolean = transaction {
        val header = checkedHeader(candidate.key.clientId)
        val quota = lockedQuotaBucket(candidate.key.clientId)
        val receipt = receipts.get(candidate.key) ?: return@transaction false
        val releasedAt = receipt.releasedAtMillis ?: return@transaction false
        if (receipt.state != InboundQos2State.RELEASED || receipt.exchangeId != candidate.exchangeId ||
            releasedAt != candidate.releasedAtMillis || releasedAt > nowMillis ||
            nowMillis - releasedAt < COMPLETED_RECEIPT_RETENTION_MILLIS) return@transaction false
        releaseReceiptSlot(candidate.key.clientId, quota)
        receipts.remove(candidate.key)
        if (header != null && header.sessionId == candidate.key.sessionId && candidate.key.packetId in header.receiptPacketIds) {
            headers.put(candidate.key.clientId, header.copy(receiptPacketIds = header.receiptPacketIds - candidate.key.packetId))
        }
        true
    }

    override fun disconnect(owner: SessionOwner, finalOutbound: List<InflightMessage>?, cause: SessionTerminationCause, expiryIntervalSeconds: Long?): Unit = transaction {
        val header = checkedHeader(owner.clientId)
        if (header == null || header.owner != owner) throw StaleSessionOwnerException(owner.clientId)
        if (header.state == SessionConnectionState.ACTIVE) {
            val finalExpiry = expiryIntervalSeconds?.also { expiry ->
                require(header.protocolVersion == 5 && expiry in 0..NEVER_EXPIRE_SECONDS) { "Invalid DISCONNECT session expiry" }
                require(header.expiryIntervalSeconds != 0L || expiry == 0L) { "A zero CONNECT expiry cannot be increased by DISCONNECT" }
            } ?: header.expiryIntervalSeconds
            var outboundBytes = header.outboundBytes
            val outboundPacketIds = if (finalOutbound == null) header.outboundPacketIds else {
                val packetIds = linkedSetOf<Int>()
                finalOutbound.forEach { message ->
                    require(message.messageId in 1..65535) { "Inflight packet identifier must be between 1 and 65535" }
                    require(packetIds.add(message.messageId)) { "Final outbound snapshot contains duplicate packet identifiers" }
                }
                val previousMessages = header.outboundPacketIds.associateWith { packetId ->
                    val key = InflightKey(owner.clientId, owner.sessionId, InflightDirection.OUTBOUND, packetId)
                    checkNotNull(inflight.get(key)) { "Session outbound index is inconsistent" }
                }
                check(outboundTotalBytes(previousMessages.values, maxOutboundBytesPerSession) == header.outboundBytes) {
                    "Session outbound byte count is inconsistent"
                }
                val retained = previousMessages.filterValues { it.deliveryIdentity != null || it.messageId in packetIds }
                    .toMutableMap()
                finalOutbound.forEach { message ->
                    val key = InflightKey(owner.clientId, owner.sessionId, InflightDirection.OUTBOUND, message.messageId)
                    val previous = previousMessages[message.messageId]
                    check(previous != null || inflight.get(key) == null) { "Session outbound index is inconsistent" }
                    // A lost commit acknowledgement can leave an accepted record absent from the
                    // runtime snapshot, or an unaccepted candidate present in it. Neither permits
                    // snapshot replacement to remove accepted work or create a new delivery.
                    if (message.deliveryIdentity != null || previous?.deliveryIdentity != null) {
                        if (previous == null || previous.deliveryIdentity != message.deliveryIdentity) return@forEach
                    }
                    // A lost PUBREC response leaves an older runtime snapshot. Its
                    // final flush cannot roll back the committed PUBREL handshake.
                    val finalMessage = if (previous?.status == InflightStatus.WAITING_FOR_PUBCOMP &&
                        message.status != InflightStatus.WAITING_FOR_PUBCOMP) previous
                    else SerializableInflightMessage.from(message)
                    retained[message.messageId] = finalMessage
                }
                // Validate the actual final set before any child writes. A later refusal cannot
                // partially remove accepted work or alter the durable PUBREL handshake.
                outboundBytes = outboundTotalBytes(retained.values, maxOutboundBytesPerSession)
                (header.outboundPacketIds - retained.keys).forEach { packetId ->
                    inflight.remove(InflightKey(owner.clientId, owner.sessionId, InflightDirection.OUTBOUND, packetId))
                }
                retained.forEach { (packetId, message) ->
                    inflight.put(InflightKey(owner.clientId, owner.sessionId, InflightDirection.OUTBOUND, packetId), message)
                }
                retained.keys.toSet()
            }
            headers.put(owner.clientId, header.copy(state = SessionConnectionState.DRAINING,
                outboundPacketIds = outboundPacketIds, outboundBytes = outboundBytes,
                terminationCause = cause, expiryIntervalSeconds = finalExpiry))
        }
    }

    override fun completeDisconnection(owner: SessionOwner, closedAtMillis: Long?): Unit = transaction {
        val header = checkedHeader(owner.clientId)
        if (header == null || header.owner != owner) throw StaleSessionOwnerException(owner.clientId)
        check(header.state != SessionConnectionState.ACTIVE) { "Session final state has not been committed" }
        if (header.state != SessionConnectionState.CLOSED) {
            require(closedAtMillis == null || closedAtMillis >= 0) { "Network close time must not be negative" }
            require(header.willId == null || closedAtMillis != null) { "Will sessions require the actual network-close time" }
            val expiresAt = if (header.expiryIntervalSeconds == NEVER_EXPIRE_SECONDS) null else {
                val closedAt = requireNotNull(closedAtMillis) { "Finite expiry requires the actual network-close time" }
                Math.addExact(closedAt, Math.multiplyExact(header.expiryIntervalSeconds, 1000L))
            }
            val retainedWillId = header.willId?.let { willId ->
                closeWill(owner, willId, requireNotNull(closedAtMillis), expiresAt,
                    requireNotNull(header.terminationCause))
                willId.takeIf { header.terminationCause != SessionTerminationCause.NORMAL_DISCONNECT }
            }
            headers.put(owner.clientId, header.copy(state = SessionConnectionState.CLOSED,
                closedAtMillis = closedAtMillis, expiresAtMillis = expiresAt, willId = retainedWillId,
                clientRecord = header.clientRecord?.copy(isConnected = false, lastLeavedAt = closedAtMillis)))
        }
    }

    override fun cleanupRetiredSession(clientId: String, sessionId: String, maxRecords: Int): SessionCleanupResult {
        require(clientId.isNotBlank() && sessionId.isNotBlank()) { "Session cleanup identity must not be blank" }
        require(maxRecords in 1..MAX_CLEANUP_BATCH_SIZE) { "Session cleanup batch must be between 1 and $MAX_CLEANUP_BATCH_SIZE" }
        return transaction {
            val header = checkedHeader(clientId)
            check(header?.sessionId != sessionId || header?.retired == true) { "The current session cannot be cleaned" }
            var quota = lockedQuotaBucket(clientId)
            var queue = lockedPublicationQueue(clientId)
            val key = SessionKey(clientId, sessionId)
            val retired = cleanup.get(key) ?: return@transaction SessionCleanupResult(0, 0, true)
            val filters = retired.subscriptionFilters.take(maxRecords)
            val inbound = retired.inboundPacketIds.take(maxRecords - filters.size)
            val outbound = retired.outboundPacketIds.take(maxRecords - filters.size - inbound.size)
            val receiptIds = retired.receiptPacketIds.take(maxRecords - filters.size - inbound.size - outbound.size)
            var removed = 0
            filters.forEach { filter ->
                if (subscriptions.remove(SubscriptionKey(clientId, sessionId, filter))) removed++
            }
            inbound.forEach { packetId ->
                if (inflight.remove(InflightKey(clientId, sessionId, InflightDirection.INBOUND, packetId))) removed++
            }
            outbound.forEach { packetId ->
                if (inflight.remove(InflightKey(clientId, sessionId, InflightDirection.OUTBOUND, packetId))) removed++
            }
            receiptIds.forEach { packetId ->
                val receiptKey = ReceiptKey(clientId, sessionId, packetId)
                val receipt = receipts.get(receiptKey)
                if (receipt?.state == InboundQos2State.WAITING) {
                    unlinkPublication(clientId, qos2PublicationId(receipt.exchangeId), queue)
                    queue = lockedPublicationQueue(clientId)
                    quota = releasePendingPublication(clientId, quota, receipt.reservedPublicationBytes)
                }
                if (receipt != null) quota = releaseReceiptSlot(clientId, quota)
                if (receipts.remove(receiptKey)) removed++
            }
            val remaining = SessionChildren(retired.subscriptionFilters - filters,
                retired.inboundPacketIds - inbound, retired.outboundPacketIds - outbound, retired.receiptPacketIds - receiptIds)
            val complete = remaining.subscriptionFilters.isEmpty() &&
                remaining.inboundPacketIds.isEmpty() && remaining.outboundPacketIds.isEmpty() && remaining.receiptPacketIds.isEmpty()
            if (complete) cleanup.remove(key) else cleanup.put(key, remaining)
            SessionCleanupResult(filters.size + inbound.size + outbound.size + receiptIds.size, removed, complete)
        }
    }

    override fun openMaintenance(): SessionMaintenance = ExpiryMaintenance()

    private fun retireExpired(candidate: SessionExpiryCandidate): Boolean = transaction {
        val header = checkedHeader(candidate.clientId) ?: return@transaction false
        val deadline = header.expiresAtMillis ?: return@transaction false
        if (header.sessionId != candidate.sessionId || header.owner != candidate.owner ||
            deadline != candidate.expiresAtMillis || header.state != SessionConnectionState.CLOSED ||
            header.retired || deadline > clock.millis()) return@transaction false

        val sessionId = requireNotNull(header.sessionId)
        if (header.subscriptionFilters.isNotEmpty() || header.inboundPacketIds.isNotEmpty() || header.outboundPacketIds.isNotEmpty() || header.receiptPacketIds.isNotEmpty()) {
            val key = SessionKey(candidate.clientId, sessionId)
            check(cleanup.get(key) == null) { "Unretired session already has a cleanup checkpoint" }
            cleanup.put(key, SessionChildren(header.subscriptionFilters, header.inboundPacketIds, header.outboundPacketIds, header.receiptPacketIds.toSet()))
        }
        // Preserve ownership high-water, pending handoff, management metadata and the independent Will.
        headers.put(candidate.clientId, header.copy(retired = true, subscriptionFilters = emptySet(),
            inboundPacketIds = emptySet(), outboundPacketIds = emptySet(), outboundBytes = 0L, receiptPacketIds = PacketIdBitSet.EMPTY))
        true
    }

    private fun expirePendingClaim(candidate: SessionExpiryCandidate): Boolean = transaction {
        val header = checkedHeader(candidate.clientId) ?: return@transaction false
        val pending = header.pending ?: return@transaction false
        if (pending.claimId != candidate.pendingClaimId ||
            pending.deadlineAtMillis != candidate.pendingDeadlineAtMillis ||
            pending.deadlineAtMillis > clock.millis()) return@transaction false
        header.pendingWillReservedBytes?.let { releasePendingPublication(candidate.clientId, lockedQuotaBucket(candidate.clientId), it) }
        if (header.sessionId == null && header.owner == null && header.clientRecord == null &&
            header.willId == null && header.importReceipt == null &&
            header.subscriptionFilters.isEmpty() && header.inboundPacketIds.isEmpty() && header.outboundPacketIds.isEmpty() && header.receiptPacketIds.isEmpty()) {
            headers.remove(candidate.clientId)
        } else {
            headers.put(candidate.clientId, header.copy(pending = null, handoffConfirmationId = null,
                ownerFailureConfirmationId = null, pendingWillReservedBytes = null))
        }
        true
    }

    private inner class ExpiryMaintenance : SessionMaintenance {
        private val headerScan = MaintenanceScan {
            headers.query(ScanQuery<String, SessionHeader>().setPageSize(MAINTENANCE_PAGE_SIZE), SessionExpiryProjection)
        }
        private val cleanupScan = MaintenanceScan {
            cleanup.query(ScanQuery<SessionKey, SessionChildren>().setPageSize(MAINTENANCE_PAGE_SIZE), SessionCleanupProjection)
        }
        private val publicationScan = MaintenanceScan {
            publications.query(ScanQuery<PublicationKey, PublicationEntry>().setPageSize(MAINTENANCE_PAGE_SIZE), PublicationProjection)
        }
        private val receiptScan = MaintenanceScan {
            receipts.query(ScanQuery<ReceiptKey, InboundQos2Receipt>().setPageSize(MAINTENANCE_PAGE_SIZE), ReleasedReceiptProjection)
        }
        private var scanReceiptsNext = false
        private var publicationsExhausted = false
        private var receiptsExhausted = false
        // Scheduling hints only: every use rereads the authoritative queue in a fenced transaction.
        private val continuationPublishers = LinkedHashSet<String>()
        private val wokenPublishers = ConcurrentLinkedQueue<String>()
        private val failedNodes = ConcurrentHashMap<FailedNodeIdentity, Long>()
        private var topology = ignite.cluster().topologyVersion()
        private var resetRequired = false
        private var closed = false

        override fun hintPublisher(clientId: String) {
            if (closed || clientId.isBlank()) return
            if (wokenPublishers.size < MAX_PUBLICATION_CONTINUATIONS) {
                wokenPublishers.offer(clientId)
            }
        }

        override fun observeNodeFailure(nodeId: String, nodeBootId: UUID, observedAtMillis: Long) {
            require(nodeId.isNotBlank()) { "Failed node id must not be blank" }
            require(observedAtMillis >= 0) { "Failure observation time must not be negative" }
            check(!closed) { "Session maintenance is closed" }
            val identity = FailedNodeIdentity(nodeId, nodeBootId)
            // Node-left notifications are advisory and may arrive for nodes that never owned a
            // session. Bound the in-memory evidence set so a long-lived broker cannot retain one
            // entry for every historical node incarnation. Dropping an old hint only delays a
            // safe compensation; it can never authorize takeover by itself.
            synchronized(failedNodes) {
                while (!failedNodes.containsKey(identity) && failedNodes.size >= MAX_FAILED_NODE_EVIDENCE) {
                    failedNodes.keys.firstOrNull()?.let(failedNodes::remove) ?: break
                }
                failedNodes[identity] = observedAtMillis
            }
        }

        override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int): SessionMaintenanceResult {
            check(!closed) { "Session maintenance is closed" }
            require(maxHeaders in 1..MAX_CLEANUP_BATCH_SIZE && maxCleanupEntries in 1..MAX_CLEANUP_BATCH_SIZE &&
                maxChildRecords in 1..MAX_CLEANUP_BATCH_SIZE) { "Session maintenance budgets must be between 1 and $MAX_CLEANUP_BATCH_SIZE" }
            var examinedHeaders = 0
            val retired = mutableListOf<SessionIdentity>()
            var examinedCleanupEntries = 0
            var processedRecords = 0
            var removedRecords = 0
            var failedRecords = 0
            var expiredClaims = 0
            var compensatedOwners = 0
            try {
                resetScansForTopology()
                val members = ignite.cluster().nodes().mapTo(HashSet()) {
                    FailedNodeIdentity(it.consistentId().toString(), it.id())
                }
                while (examinedHeaders < maxHeaders) {
                    val candidate = headerScan.nextOrNull()
                    if (candidate == null) {
                        break
                    }
                    examinedHeaders++
                    candidate.owner?.let { owner ->
                        val failedNode = FailedNodeIdentity(owner.nodeId, owner.nodeBootId)
                        if (!candidate.closed && failedNode !in members) {
                            val observedAtMillis = failedNodes[failedNode] ?: clock.millis()
                            try {
                                if (compensateOwnerFailure(owner, observedAtMillis)) {
                                    compensatedOwners++
                                }
                            } catch (failure: Exception) {
                                failedRecords++
                                logger.warn("Failed to compensate owner for {}", candidate.clientId, failure)
                            }
                        }
                    }
                    if (candidate.pendingClaimId != null &&
                        candidate.pendingDeadlineAtMillis?.let { it <= clock.millis() } == true) {
                        try {
                            if (expirePendingClaim(candidate)) expiredClaims++
                        } catch (failure: Exception) {
                            failedRecords++
                            logger.warn("Failed to expire pending session claim for {}", candidate.clientId, failure)
                        }
                    }
                    if (candidate.sessionId != null && candidate.closed && !candidate.retired &&
                        candidate.expiresAtMillis?.let { it <= clock.millis() } == true) {
                        try {
                            if (retireExpired(candidate)) retired += SessionIdentity(candidate.clientId, candidate.sessionId)
                        } catch (failure: Exception) {
                            failedRecords++
                            logger.warn("Failed to retire expired session for {}", candidate.clientId, failure)
                        }
                    }
                }
                headerScan.finishPassIfExhausted()
                var remainingRecords = maxChildRecords
                while (examinedCleanupEntries < maxCleanupEntries && remainingRecords > 0) {
                    val key = cleanupScan.nextOrNull() ?: break
                    examinedCleanupEntries++
                    try {
                        val result = cleanupRetiredSession(key.clientId, key.sessionId, remainingRecords)
                        processedRecords += result.processedRecords
                        removedRecords += result.removedRecords
                        remainingRecords -= result.processedRecords
                    } catch (failure: Exception) {
                        failedRecords++
                        // A failed transaction can already have attempted every key in its allowance.
                        remainingRecords = 0
                        logger.warn("Failed to clean retired session for {}", key.clientId, failure)
                    }
                }
                cleanupScan.finishPassIfExhausted()
            } catch (failure: Exception) {
                failedRecords++
                resetRequired = true
                runCatching { closeScans() }.onFailure { failure.addSuppressed(it) }
                logger.warn("Failed to scan session maintenance records", failure)
            }
            return SessionMaintenanceResult(examinedHeaders, retired.size, examinedCleanupEntries,
                processedRecords, removedRecords, failedRecords, expiredClaims, compensatedOwners, retired)
        }

        override fun supportsCombinedClaimPrepare(): Boolean = true

        override fun claimDuePublications(nowMillis: Long, maxScanned: Int, maxItems: Int, leaseMillis: Long): PublicationClaimBatch =
            claimDuePublicationsInternal(nowMillis, maxScanned, maxItems, leaseMillis, 1)

        override fun claimDuePublicationsOrdered(nowMillis: Long, maxScanned: Int, maxItems: Int, leaseMillis: Long,
            maxPerPublisher: Int): PublicationClaimBatch =
            claimDuePublicationsInternal(nowMillis, maxScanned, maxItems, leaseMillis, maxPerPublisher)

        override fun claimAndPreparePublicationsOrdered(nowMillis: Long, maxScanned: Int, maxItems: Int, leaseMillis: Long,
            maxPerPublisher: Int, scope: String,
            planner: (DurablePublication) -> List<PublicationDeliveryTarget>): PublicationPreparedClaimBatch {
            require(scope.isNotEmpty()) { "Publication delivery scope must not be empty" }
            val plans = HashMap<String, List<PublicationDeliveryTarget>?>()
            val batch = claimDuePublicationsInternal(nowMillis, maxScanned, maxItems, leaseMillis, maxPerPublisher,
                scope, planner, plans)
            return PublicationPreparedClaimBatch(batch.items, plans, batch.scanned, batch.scanIncomplete)
        }

        private fun claimDuePublicationsInternal(nowMillis: Long, maxScanned: Int, maxItems: Int, leaseMillis: Long,
            maxPerPublisher: Int,
            planScope: String? = null,
            planner: ((DurablePublication) -> List<PublicationDeliveryTarget>)? = null,
            plansOut: MutableMap<String, List<PublicationDeliveryTarget>?>? = null): PublicationClaimBatch {
            check(!closed) { "Session maintenance is closed" }
            require(nowMillis >= 0) { "Publication clock must not be negative" }
            require(maxScanned in 1..MAX_CLEANUP_BATCH_SIZE) { "Publication scan budget is out of bounds" }
            require(maxItems in 1..MAX_CLEANUP_BATCH_SIZE) { "Publication claim budget is out of bounds" }
            require(maxPerPublisher in 1..MAX_CLEANUP_BATCH_SIZE) { "Publication per-publisher claim budget is out of bounds" }
            require(leaseMillis in 1..MAX_PUBLICATION_LEASE_MILLIS) { "Publication lease is out of bounds" }
            val publications = mutableListOf<DurablePublication>()
            var examined = 0
            try {
                resetScansForTopology()
                // A short cursor stays exhausted while its peer finishes, even across calls.
                // The completed pass is observable before the next call starts a fresh one.
                if (publicationsExhausted && receiptsExhausted) {
                    publicationsExhausted = false
                    receiptsExhausted = false
                }
                // Drain wake hints into continuationPublishers before snapshotting.
                while (true) {
                    val woken = wokenPublishers.poll() ?: break
                    addContinuationPublisher(woken)
                }
                // Reserve at least half the bounded scan allowance for both cursors. A hint is
                // only a scheduling accelerator: every attempt rereads the authoritative queue,
                // and an absent queue consumes no physical-row budget but has a fixed attempt cap.
                val hintSnapshot = continuationPublishers.toList()
                val attemptedHints = HashSet<String>()
                val continuationAttempts = minOf(maxItems / 2, maxScanned / 2, hintSnapshot.size)
                val activeHintLimit = continuationAttempts.coerceAtLeast(1)
                val fairPerPublisher = if (hintSnapshot.isEmpty()) maxPerPublisher
                else maxOf(1, minOf(maxPerPublisher, maxItems / activeHintLimit))
                fun attemptHint(clientId: String, perPublisherLimit: Int = maxPerPublisher) {
                    attemptedHints.add(clientId)
                    continuationPublishers.remove(clientId)
                    if (publications.size >= maxItems) return
                    val limit = minOf(perPublisherLimit, maxItems - publications.size)
                    try {
                        val claimed = transaction {
                            lockHeaderBinary(clientId)
                            lockedQuotaBucket(clientId)
                            val queue = lockedPublicationQueue(clientId) ?: return@transaction emptyList()
                            examined++
                            val writes = LinkedHashMap<PublicationKey, PublicationEntry>(limit)
                            val claimed = claimQueueLockedPublications(clientId, nowMillis, leaseMillis, queue, limit, writes)
                            if (planner != null && planScope != null && plansOut != null) {
                                applyCombinedPlans(claimed, planScope, planner, writes, plansOut)
                            }
                            if (writes.isNotEmpty()) this@IgniteOwnedSessionStorage.publications.putAll(writes)
                            claimed
                        }
                        if (claimed.isNotEmpty()) {
                            publications.addAll(claimed)
                            rememberContinuation(claimed.last())
                        }
                    } catch (failure: Exception) {
                        // Keep a failed hint for the next bounded pass; it is never retried by
                        // this call because attemptedHints fences the subsequent cursor phase.
                        continuationPublishers.add(clientId)
                        logger.warn("Failed to continue publisher queue for {}", clientId, failure)
                    }
                }
                val initialHints = hintSnapshot.take(continuationAttempts)
                if (initialHints.size > 1) {
                    try {
                        val batchResult = transaction {
                            val sorted = initialHints.distinct().sorted()
                            sorted.forEach(::lockHeaderBinary)
                            sorted.map(::quotaBucketIndex).distinct().sorted().forEach { idx ->
                                this@IgniteOwnedSessionStorage.publications.get(quotaBucketKey(idx))
                            }
                            val claimed = ArrayList<DurablePublication>(sorted.size)
                            val writes = LinkedHashMap<PublicationKey, PublicationEntry>()
                            var batchExamined = 0
                            sorted.forEach { clientId ->
                                val queue = lockedPublicationQueue(clientId)
                                if (queue != null) {
                                    batchExamined++
                                    val remaining = maxItems - publications.size - claimed.size
                                    if (remaining > 0) {
                                        claimed.addAll(claimQueueLockedPublications(clientId, nowMillis, leaseMillis,
                                            queue, minOf(fairPerPublisher, remaining), writes))
                                    }
                                }
                            }
                            if (planner != null && planScope != null && plansOut != null) {
                                applyCombinedPlans(claimed, planScope, planner, writes, plansOut)
                            }
                            if (writes.isNotEmpty()) this@IgniteOwnedSessionStorage.publications.putAll(writes)
                            claimed to batchExamined
                        }
                        initialHints.forEach { clientId ->
                            attemptedHints.add(clientId)
                            continuationPublishers.remove(clientId)
                        }
                        examined += batchResult.second
                        batchResult.first.forEach {
                            publications.add(it)
                            rememberContinuation(it)
                        }
                    } catch (_: Exception) {
                        // Fall back to per-client isolation if any hint in the batch hits a fault.
                        initialHints.forEach { attemptHint(it, fairPerPublisher) }
                    }
                } else {
                    initialHints.forEach { attemptHint(it, fairPerPublisher) }
                }
                val cursorMinimum = maxScanned - continuationAttempts
                while (examined < maxScanned &&
                    (!publicationsExhausted || !receiptsExhausted) &&
                    (examined < cursorMinimum || publications.size < maxItems)) {
                    if (publicationsExhausted && receiptsExhausted) break
                    val scanReceipts = !receiptsExhausted && (scanReceiptsNext || publicationsExhausted)
                    scanReceiptsNext = !scanReceipts
                    if (scanReceipts) {
                        val candidate = receiptScan.nextOrNull()
                        if (candidate == null) {
                            receiptsExhausted = true
                            continue
                        }
                        examined++
                        try {
                            if (candidate.releasedAtMillis?.let { it <= nowMillis &&
                                    nowMillis - it >= COMPLETED_RECEIPT_RETENTION_MILLIS } == true) {
                                cleanupReleasedReceipt(candidate, nowMillis)
                            }
                        } catch (failure: Exception) {
                            logger.warn("Failed to reclaim QoS 2 receipt {}", candidate.exchangeId, failure)
                        }
                    } else {
                        val candidate = publicationScan.nextOrNull()
                        if (candidate == null) {
                            publicationsExhausted = true
                            continue
                        }
                        examined++
                        try {
                            if (candidate.completedAtMillis?.let { it <= nowMillis &&
                                    nowMillis - it >= COMPLETED_PUBLICATION_RETENTION_MILLIS } == true) {
                                cleanupCompletedPublication(candidate, nowMillis)
                            } else if (candidate.dueAtMillis?.let { it <= nowMillis } == true &&
                                !(candidate.key.clientId in attemptedHints && candidate.key.publicationId.startsWith("qos2:"))) {
                                if (candidate.key.publicationId.startsWith("qos2:")) {
                                    val remaining = maxItems - publications.size
                                    if (remaining > 0) {
                                        val claimed = claimQueuePublications(candidate.key.clientId, candidate.key.publicationId,
                                            nowMillis, leaseMillis, minOf(maxPerPublisher, remaining),
                                            planScope, planner, plansOut)
                                        claimed.forEach {
                                            publications.add(it)
                                            rememberContinuation(it)
                                        }
                                    }
                                } else {
                                    claimPublication(candidate.key, nowMillis, leaseMillis)?.let {
                                        publications.add(it)
                                        rememberContinuation(it)
                                    }
                                }
                            }
                        } catch (failure: Exception) {
                            // A poison record consumes its scan allowance without starving the next record.
                            logger.warn("Failed to process durable publication {}", candidate.key.publicationId, failure)
                        }
                    }
                }
                // If a cursor reached EOF early, spend the remaining physical budget on the
                // untried half of the start-of-call snapshot. A client is attempted at most once.
                if (examined < maxScanned && publications.size < maxItems) {
                    hintSnapshot.drop(continuationAttempts).forEach { clientId ->
                        if (examined >= maxScanned || publications.size >= maxItems) return@forEach
                        if (attemptedHints.add(clientId)) attemptHint(clientId)
                    }
                }
                if (!publicationsExhausted && publicationScan.finishPassIfExhausted()) publicationsExhausted = true
                if (!receiptsExhausted && receiptScan.finishPassIfExhausted()) receiptsExhausted = true
            } catch (failure: Exception) {
                resetRequired = true
                runCatching { closeScans() }.onFailure { if (it !== failure) failure.addSuppressed(it) }
                if (publications.isEmpty()) throw failure
                // Already-committed claims must reach the dispatcher even when the following scan fails.
                logger.warn("Failed to continue durable publication scan after claiming {} records", publications.size, failure)
            }
            return PublicationClaimBatch(publications, examined, !publicationsExhausted || !receiptsExhausted)
        }

        private fun claimQueuePublications(clientId: String, expectedHeadId: String, nowMillis: Long,
            leaseMillis: Long, limit: Int,
            planScope: String? = null,
            planner: ((DurablePublication) -> List<PublicationDeliveryTarget>)? = null,
            plansOut: MutableMap<String, List<PublicationDeliveryTarget>?>? = null): List<DurablePublication> = transaction {
            lockHeaderBinary(clientId)
            lockedQuotaBucket(clientId)
            val queue = lockedPublicationQueue(clientId) ?: return@transaction emptyList()
            if (queue.headId != expectedHeadId) return@transaction emptyList()
            val writes = LinkedHashMap<PublicationKey, PublicationEntry>(limit)
            val claimed = claimQueueLockedPublications(clientId, nowMillis, leaseMillis, queue, limit, writes)
            if (planner != null && planScope != null && plansOut != null) {
                applyCombinedPlans(claimed, planScope, planner, writes, plansOut)
            }
            if (writes.isNotEmpty()) this@IgniteOwnedSessionStorage.publications.putAll(writes)
            claimed
        }

        private fun applyCombinedPlans(
            claimed: List<DurablePublication>,
            scope: String,
            planner: (DurablePublication) -> List<PublicationDeliveryTarget>,
            writes: MutableMap<PublicationKey, PublicationEntry>,
            plansOut: MutableMap<String, List<PublicationDeliveryTarget>?>
        ) {
            if (claimed.isEmpty()) return
            val quotas = HashMap<Int, PublicationQuotaBucket>()
            claimed.map { quotaBucketIndex(it.sourceOwner.clientId) }.distinct().sorted().forEach { index ->
                quotas[index] = lockedQuotaBucket(index)
            }
            val dirtyBuckets = HashSet<Int>()
            val candidateCache = HashMap<String, List<PublicationDeliveryTarget>>()
            for (publication in claimed) {
                val key = PublicationKey(publication.sourceOwner.clientId, publication.publicationId)
                val current = writes[key] as? StoredPublication ?: continue
                val publicationJson = current.publication ?: continue
                val extensions = current.extensions ?: continue
                if (current.source !is PublicationSource.Qos2 || publicationJson.isRetain || extensions.handlers.isNotEmpty()) {
                    continue
                }
                if (current.deliveryPlans.isNotEmpty()) {
                    // Retries with existing plans use the normal prepare path to preserve progress filtering.
                    continue
                }
                val clientId = publication.sourceOwner.clientId
                try {
                    val cacheKey = clientId + "\u0000" + publicationJson.topicName + "\u0000" +
                        publicationJson.qosLevel + "\u0000" + publicationJson.isRetain
                    val frozen = candidateCache.getOrPut(cacheKey) {
                        planner(publication).map { target ->
                            require(target.clientId.isNotEmpty() && target.sessionId.isNotEmpty() &&
                                target.effectiveQos in 0..2 && target.subscriptionIdentifiers.all { it in 1..268435455 })
                            target.copy(subscriptionIdentifiers = target.subscriptionIdentifiers.toList())
                        }.also {
                            require(it.map { target -> target.clientId to target.sessionId }.distinct().size == it.size) {
                                "Publication delivery plan contains duplicate targets"
                            }
                        }
                    }
                    val bytes = deliveryPlanBytes(clientId, publication.publicationId, scope, frozen)
                    val slots = frozen.size.toLong()
                    val bucketIndex = quotaBucketIndex(clientId)
                    val quota = checkNotNull(quotas[bucketIndex])
                    val byteLimit = bucketLimit(clientId, publicationCapacity.maxDeliveryPlanBytes)
                    val slotLimit = bucketLimit(clientId, publicationCapacity.maxDeliveryTargetSlots)
                    if (bytes > byteLimit - quota.deliveryPlanBytes) throw PublicationCapacityExceededException(
                        "Delivery plan requires $bytes bytes with ${quota.deliveryPlanBytes} already reserved; bucket limit=$byteLimit. " +
                            "Increase ownedSessions.publicationCapacity.maxDeliveryPlanBytes and restart all nodes to retry")
                    if (slots > slotLimit - quota.deliveryTargetSlots) throw PublicationCapacityExceededException(
                        "Delivery plan requires $slots target slots with ${quota.deliveryTargetSlots} already reserved; bucket limit=$slotLimit. " +
                            "Increase ownedSessions.publicationCapacity.maxDeliveryTargetSlots and restart all nodes to retry")
                    quotas[bucketIndex] = quota.copy(
                        deliveryPlanBytes = Math.addExact(quota.deliveryPlanBytes, bytes),
                        deliveryTargetSlots = Math.addExact(quota.deliveryTargetSlots, slots)
                    )
                    dirtyBuckets.add(bucketIndex)
                    writes[key] = current.copy(
                        deliveryPlans = current.deliveryPlans + (scope to frozen),
                        reservedDeliveryPlanBytes = Math.addExact(current.reservedDeliveryPlanBytes, bytes)
                    )
                    plansOut[publication.publicationId] = frozen
                } catch (failure: Exception) {
                    plansOut[publication.publicationId] = null
                    logger.debug("Failed to freeze delivery plan while claiming {}", publication.publicationId, failure)
                }
            }
            dirtyBuckets.forEach { index ->
                writes[quotaBucketKey(index)] = checkNotNull(quotas[index])
            }
        }

        private fun claimQueueLockedPublications(clientId: String, nowMillis: Long, leaseMillis: Long,
            queue: PublicationQueue, limit: Int,
            writes: MutableMap<PublicationKey, PublicationEntry>): List<DurablePublication> {
            val claimed = ArrayList<DurablePublication>(limit)
            var publicationId: String = queue.headId
            var fastEligibility: Boolean? = null
            while (claimed.size < limit) {
                val key = PublicationKey(clientId, publicationId)
                val current = storedPublication(key) ?: break
                if (current.source !is PublicationSource.Qos2) break
                val due = publicationDueAt(current.state, current.scheduledAtMillis,
                    current.nextAttemptAtMillis, current.leaseUntilMillis)
                if (due?.let { it <= nowMillis } != true) break
                val extensions = requireNotNull(current.extensions)
                extensions.validate()
                val publication = requireNotNull(current.publication) { "Queued publication is missing" }
                val fast = !publication.isRetain && extensions.handlers.isEmpty()
                if (fastEligibility != null && fast != fastEligibility) break
                fastEligibility = fast
                val claimedAt = nowMillis
                val updated = current.copy(state = WillPublicationState.IN_FLIGHT,
                    nextAttemptAtMillis = claimedAt, attempt = Math.addExact(current.attempt, 1),
                    claimId = UUID.randomUUID().toString(),
                    firstPublishedAtMillis = current.firstPublishedAtMillis ?: claimedAt,
                    expiryStartedAtMillis = current.expiryStartedAtMillis ?: claimedAt,
                    leaseUntilMillis = Math.addExact(claimedAt, leaseMillis))
                writes[key] = updated
                claimed.add(DurablePublication(updated.publicationId, updated.sourceOwner,
                    publication.detached(), claimedAt, updated.attempt, requireNotNull(updated.claimId),
                    requireNotNull(updated.leaseUntilMillis), requireNotNull(updated.firstPublishedAtMillis),
                    requireNotNull(updated.expiryStartedAtMillis), updated.source, extensions))
                if (!fast) break
                publicationId = publicationQueueNode(clientId, publicationId).nextId ?: break
            }
            return claimed
        }

        private fun rememberContinuation(publication: DurablePublication) {
            if (publication.source !is PublicationSource.Qos2) return
            addContinuationPublisher(publication.sourceOwner.clientId)
        }

        private fun addContinuationPublisher(clientId: String) {
            continuationPublishers.remove(clientId)
            if (continuationPublishers.size >= MAX_PUBLICATION_CONTINUATIONS) {
                continuationPublishers.remove(continuationPublishers.first())
            }
            continuationPublishers.add(clientId)
        }

        override fun close() {
            closed = true
            closeScans()
        }

        private fun closeScans() {
            publicationsExhausted = false
            receiptsExhausted = false
            scanReceiptsNext = false
            continuationPublishers.clear()
            wokenPublishers.clear()
            var failure: Throwable? = null
            listOf(headerScan, cleanupScan, publicationScan, receiptScan).forEach { scan ->
                runCatching { scan.close() }.onFailure { next ->
                    val previous = failure
                    if (previous == null) failure = next
                    else if (previous !== next) previous.addSuppressed(next)
                }
            }
            failure?.let { throw it }
        }

        private fun resetScansForTopology() {
            val currentTopology = ignite.cluster().topologyVersion()
            if (resetRequired || currentTopology != topology) {
                closeScans()
                topology = currentTopology
                resetRequired = false
            }
        }

    }

    private val headersBinary: IgniteCache<String, BinaryObject> by lazy {
        headers.withKeepBinary()
    }

    private fun checkedHeader(clientId: String): SessionHeader? = headers.get(clientId)?.also {
        validateHeader(clientId, it)
    }

    private fun lockHeaderBinary(clientId: String) {
        val raw = headersBinary.get(clientId) ?: return
        check(raw.field<Int>("writerVersion") == LegacySessionMigrationGuard.SCHEMA_VERSION) {
            "Stored data has an incompatible session header; offline conversion or empty caches are required"
        }
    }

    private fun requireOwnerFast(owner: SessionOwner) {
        val raw = headersBinary.get(owner.clientId) ?: throw StaleSessionOwnerException(owner.clientId)
        check(raw.field<Int>("writerVersion") == LegacySessionMigrationGuard.SCHEMA_VERSION) {
            "Stored data has an incompatible session header; offline conversion or empty caches are required"
        }
        val stateObj = raw.field<Any?>("state")
        val stateName = when (stateObj) {
            is BinaryObject -> stateObj.enumName()
            is SessionConnectionState -> stateObj.name
            else -> null
        }
        if (stateName != SessionConnectionState.ACTIVE.name) throw StaleSessionOwnerException(owner.clientId)
        val rawOwner = raw.field<Any?>("owner")
        val actualOwner = when (rawOwner) {
            is BinaryObject -> rawOwner.deserialize<SessionOwner>()
            is SessionOwner -> rawOwner
            else -> null
        }
        if (actualOwner != owner) throw StaleSessionOwnerException(owner.clientId)
    }

    private fun validateHeader(clientId: String, header: SessionHeader) {
        val owner = header.owner
        check(header.writerVersion == LegacySessionMigrationGuard.SCHEMA_VERSION && header.inboundPacketIds.isEmpty() &&
            header.outboundBytes in 0L..maxOutboundBytesPerSession &&
            (header.outboundPacketIds.isEmpty() == (header.outboundBytes == 0L)) &&
            (header.pending?.request?.will != null) == (header.pendingWillReservedBytes != null) &&
            (header.pendingWillReservedBytes == null || header.pendingWillReservedBytes >= 0) &&
            (owner == null || owner.clientId == clientId && owner.sessionId == header.sessionId) &&
            (header.state == SessionConnectionState.CLOSED || owner != null) &&
            (header.sessionId != null || header.subscriptionFilters.isEmpty() &&
                header.inboundPacketIds.isEmpty() && header.outboundPacketIds.isEmpty() && header.receiptPacketIds.isEmpty() && header.willId == null) &&
            (!header.retired || header.state == SessionConnectionState.CLOSED && header.sessionId != null &&
                header.expiresAtMillis != null && header.subscriptionFilters.isEmpty() &&
                header.inboundPacketIds.isEmpty() && header.outboundPacketIds.isEmpty() && header.receiptPacketIds.isEmpty())) {
            "Stored data has an incompatible session header; offline conversion or empty caches are required"
        }
    }

    private fun requireOwner(owner: SessionOwner): SessionHeader {
        val header = checkedHeader(owner.clientId)
        if (header == null || header.owner != owner || header.state != SessionConnectionState.ACTIVE) {
            throw StaleSessionOwnerException(owner.clientId)
        }
        return header
    }

    private fun snapshot(header: SessionHeader, owner: SessionOwner): SessionSnapshot = SessionSnapshot(
        owner, header.state == SessionConnectionState.ACTIVE, header.subscriptionFilters.map { filter ->
            checkNotNull(subscriptions.get(SubscriptionKey(owner.clientId, owner.sessionId, filter))) {
                "Session subscription index is inconsistent"
            }
        },
        emptyList(),
        header.outboundPacketIds.map { inflightMessage(owner, InflightDirection.OUTBOUND, it) }, header.willId,
        header.receiptPacketIds.toSet().map { packetId -> checkNotNull(receipts.get(
            ReceiptKey(owner.clientId, owner.sessionId, packetId)
        )) { "Session QoS 2 receipt index is inconsistent" }.detached() }
    )

    private fun inflightMessage(owner: SessionOwner, direction: InflightDirection, packetId: Int): InflightMessage =
        SerializableInflightMessage.to(checkNotNull(inflight.get(
            InflightKey(owner.clientId, owner.sessionId, direction, packetId)
        )) { "Session inflight index is inconsistent" })

    private fun ownedSubscription(owner: SessionOwner, record: SubscriptionRecord): SubscriptionRecord = record.copy(
        id = SubscriptionRecord.generateId(owner.clientId, record.topicFilter),
        clientId = owner.clientId, nodeId = owner.nodeId, sessionOwner = owner
    )

    private fun JsonPublishMessage.detached(): JsonPublishMessage = copy(payload = payload.copyOf(), properties = properties?.copy())

    private fun SessionWillSpec.detached(): SessionWillSpec = copy(publication = publication.detached())

    private fun requireCompatibleMembersCached() {
        val version = ignite.cluster().topologyVersion()
        if (version > 0L && lastVerifiedTopologyVersion.get() == version) return
        LegacySessionMigrationGuard.requireCompatibleMembers(ignite)
        if (version > 0L) lastVerifiedTopologyVersion.set(version)
    }

    private fun <T> transaction(block: () -> T): T {
        requireCompatibleMembersCached()
        return ignite.transactions().txStart(
            TransactionConcurrency.PESSIMISTIC, TransactionIsolation.REPEATABLE_READ, TRANSACTION_TIMEOUT_MILLIS, 0
        ).use { transaction ->
            val result = block()
            transaction.commit()
            result
        }
    }

    private fun <K, V> cache(config: CacheConfig, keyType: Class<K>, valueType: Class<V>): IgniteCache<K, V> {
        val expected = buildCacheConfiguration(config, keyType, valueType)
        return ignite.getOrCreateCache(expected).also { cache ->
            val actual = validateExistingCache(ignite, cache, config.name, keyType, valueType)
            require(actual.cacheMode == expected.cacheMode && actual.backups == expected.backups) {
                "Existing ${config.name} cache has incompatible transaction or replication settings"
            }
        }
    }

    companion object {
        internal fun requireReady(
            ignite: Ignite,
            headerConfig: CacheConfig,
            subscriptionConfig: CacheConfig,
            inflightConfig: CacheConfig,
            cleanupConfig: CacheConfig,
            publicationConfig: CacheConfig,
            receiptConfig: CacheConfig,
            publicationCapacity: PublicationCapacityConfig,
            maxOutboundBytesPerSession: Long
        ) {
            require(maxOutboundBytesPerSession > 0) { "maxOutboundBytesPerSession must be positive" }
            require(publicationCapacity.maxPendingPublications > 0 && publicationCapacity.maxPendingBytes > 0 &&
                publicationCapacity.maxReceiptSlots > 0 && publicationCapacity.maxCompletedWillMarkers > 0 &&
                publicationCapacity.maxDeliveryPlanBytes > 0 && publicationCapacity.maxDeliveryTargetSlots > 0) {
                "Publication capacity limits must be positive"
            }
            validateConfiguration(headerConfig, HEADER_CACHE_NAME)
            validateConfiguration(subscriptionConfig, SUBSCRIPTION_CACHE_NAME)
            validateConfiguration(inflightConfig, INFLIGHT_CACHE_NAME)
            validateConfiguration(cleanupConfig, CLEANUP_CACHE_NAME)
            validateConfiguration(publicationConfig, PUBLICATION_CACHE_NAME)
            check((ignite.cache<Any, Any>(CacheName.SESSION_WILLS_V2)?.sizeLong() ?: 0L) == 0L) {
                "Non-empty legacy Will cache requires explicit offline conversion or fresh deployment"
            }
            validateConfiguration(receiptConfig, RECEIPT_CACHE_NAME)
            listOf(publicationConfig, receiptConfig, inflightConfig).forEach { config ->
                require(config.cacheMode == headerConfig.cacheMode) {
                    "${config.name}.cacheMode must match $HEADER_CACHE_NAME.cacheMode"
                }
                require(config.backups == headerConfig.backups) {
                    "${config.name}.backups must match $HEADER_CACHE_NAME.backups"
                }
            }
        }

        internal fun cacheConfigurations(
            headerConfig: CacheConfig,
            subscriptionConfig: CacheConfig,
            inflightConfig: CacheConfig,
            cleanupConfig: CacheConfig,
            publicationConfig: CacheConfig,
            receiptConfig: CacheConfig
        ): List<CacheConfiguration<*, *>> = listOf(
            buildCacheConfiguration(headerConfig, String::class.java, SessionHeader::class.java),
            buildCacheConfiguration(subscriptionConfig, SubscriptionKey::class.java, SubscriptionRecord::class.java),
            buildCacheConfiguration(inflightConfig, InflightKey::class.java, SerializableInflightMessage::class.java),
            buildCacheConfiguration(cleanupConfig, SessionKey::class.java, SessionChildren::class.java),
            buildCacheConfiguration(publicationConfig, PublicationKey::class.java, PublicationEntry::class.java),
            buildCacheConfiguration(receiptConfig, ReceiptKey::class.java, InboundQos2Receipt::class.java)
        )

        private fun validateConfiguration(config: CacheConfig, expectedName: String) {
            require(config.name == expectedName) { "Owned session cache must be named $expectedName" }
            require(config.atomicityMode == "TRANSACTIONAL" && config.writeSynchronizationMode == "FULL_SYNC") {
                "$expectedName requires TRANSACTIONAL and FULL_SYNC"
            }
            require(config.expiryPolicy == null && config.evictionPolicy == null) {
                "$expectedName must not expire or evict individual records"
            }
            require(config.cacheMode == "PARTITIONED" || config.cacheMode == "REPLICATED") {
                "$expectedName requires an explicit supported cache mode"
            }
        }

        private fun <K, V> buildCacheConfiguration(
            config: CacheConfig,
            keyType: Class<K>,
            valueType: Class<V>
        ): CacheConfiguration<K, V> = CacheConfiguration<K, V>(config.name).apply {
            setTypes(keyType, valueType)
            setSqlSchema(GlobalConstant.SCHEMA_NAME)
            setAtomicityMode(CacheAtomicityMode.TRANSACTIONAL)
            setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_SYNC)
            setCacheMode(CacheMode.valueOf(config.cacheMode))
            setBackups(config.backups)
            setStatisticsEnabled(config.statisticsEnabled)
            setDataRegionName(null)
            setReadThrough(false)
            setWriteThrough(false)
            setCacheStoreFactory(null)
            setWriteBehindEnabled(false)
            setInterceptor(null)
            setRebalanceMode(CacheRebalanceMode.ASYNC)
            setRebalanceDelay(0)
            setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
        }

        /**
         * Checks physical coverage only; each client must first pass full import verification.
         * Cross-cache scans are not a snapshot: callers must stop all external writers throughout
         * inspection. This neither produces COMPLETE nor proves writer isolation or startup readiness.
         */
        @JvmStatic
        fun inspectOfflineImportInventory(
            ignite: Ignite,
            expectedReceipts: Map<String, OfflineSessionImportReceipt>
        ): OfflineSessionImportInventory {
            val expected = expectedReceipts.toMap()
            val digestFormat = Regex("[0-9a-f]{64}")
            expected.forEach { (clientId, receipt) ->
                require(clientId.isNotBlank() && receipt.importId.isNotBlank() &&
                    digestFormat.matches(receipt.sourceDigest) && digestFormat.matches(receipt.dataDigest)) {
                    "Invalid offline inventory identity or receipt"
                }
            }
            val topology = ignite.cluster().topologyVersion()
            LegacySessionMigrationGuard.requireCompatibleMembers(ignite)
            val types = listOf(
                Triple(HEADER_CACHE_NAME, String::class.java, SessionHeader::class.java),
                Triple(SUBSCRIPTION_CACHE_NAME, SubscriptionKey::class.java, SubscriptionRecord::class.java),
                Triple(INFLIGHT_CACHE_NAME, InflightKey::class.java, SerializableInflightMessage::class.java),
                Triple(CLEANUP_CACHE_NAME, SessionKey::class.java, SessionChildren::class.java),
                Triple(PUBLICATION_CACHE_NAME, PublicationKey::class.java, PublicationEntry::class.java),
                Triple(RECEIPT_CACHE_NAME, ReceiptKey::class.java, InboundQos2Receipt::class.java))
            // Validate every existing cache before any scan can touch its records.
            val caches = types.associate { (name, keyType, valueType) ->
                val cache = ignite.cache<Any, Any>(name)
                cache?.let {
                    validateExistingCache(ignite, it, name, keyType, valueType)
                    check(it.lostPartitions().isEmpty()) { "Offline inventory cannot inspect lost partitions in $name" }
                }
                name to cache?.withKeepBinary<Any, Any>()
            }
            val headerCache = caches[HEADER_CACHE_NAME]
            fun header(clientId: String, raw: Any? = headerCache?.get(clientId)): SessionHeader {
                val value = inventoryRecord<SessionHeader>(raw, "session header")
                check(clientId in expected && value.importReceipt == expected[clientId] &&
                    value.owner == null && value.state == SessionConnectionState.CLOSED &&
                    value.writerVersion == LegacySessionMigrationGuard.SCHEMA_VERSION &&
                    value.outboundBytes >= 0 &&
                    (value.outboundPacketIds.isEmpty() == (value.outboundBytes == 0L)) &&
                    value.inboundPacketIds.isEmpty() && value.receiptPacketIds.isEmpty() &&
                    value.pending == null && value.handoffConfirmationId == null && value.willId == null &&
                    value.terminationCause == null && (value.sessionId != null ||
                    value.subscriptionFilters.isEmpty() && value.inboundPacketIds.isEmpty() && value.outboundPacketIds.isEmpty())) {
                    "Offline inventory found an unexpected or non-imported header for $clientId"
                }
                return value
            }
            fun scan(name: String, visit: (Any, Any) -> Unit) {
                caches[name]?.query(ScanQuery<Any, Any>().setLocal(false).setPageSize(4))?.use { cursor ->
                    cursor.forEach { visit(it.key, it.value) }
                }
            }
            var headers = 0L
            var expectedSubscriptions = 0L
            var expectedInbound = 0L
            var expectedOutbound = 0L
            val expectedOutboundBytes = mutableMapOf<String, Long>()
            scan(HEADER_CACHE_NAME) { key, value ->
                val clientId = checkNotNull(key as? String) { "Offline inventory found an invalid header key" }
                val current = header(clientId, value)
                headers++
                expectedSubscriptions += current.subscriptionFilters.size
                expectedInbound += current.inboundPacketIds.size
                expectedOutbound += current.outboundPacketIds.size
                expectedOutboundBytes[clientId] = current.outboundBytes
            }
            check(headers == expected.size.toLong()) { "Offline inventory is missing expected session headers" }
            var subscriptions = 0L
            scan(SUBSCRIPTION_CACHE_NAME) { rawKey, value ->
                val key = inventoryRecord<SubscriptionKey>(rawKey, "subscription key")
                check(rawKey == ignite.binary().toBinary<Any>(key)) { "Offline inventory found a noncanonical subscription key" }
                checkInventoryValueType(ignite, value, SubscriptionRecord::class.java)
                val current = header(key.clientId)
                check(current.sessionId == key.sessionId && key.topicFilter in current.subscriptionFilters) {
                    "Offline inventory found an unindexed subscription child"
                }
                subscriptions++
            }
            var inbound = 0L
            var outbound = 0L
            val actualOutboundBytes = mutableMapOf<String, Long>()
            scan(INFLIGHT_CACHE_NAME) { rawKey, value ->
                val key = inventoryRecord<InflightKey>(rawKey, "inflight key")
                check(rawKey == ignite.binary().toBinary<Any>(key)) { "Offline inventory found a noncanonical inflight key" }
                checkInventoryValueType(ignite, value, SerializableInflightMessage::class.java)
                val current = header(key.clientId)
                check(current.sessionId == key.sessionId && key.packetId in current.inflightPacketIds(key.direction)) {
                    "Offline inventory found an unindexed inflight child"
                }
                when (key.direction) {
                    InflightDirection.INBOUND -> error("Legacy inbound QoS 2 child has no exchange identity")
                    InflightDirection.OUTBOUND -> {
                        val message = inventoryRecord<SerializableInflightMessage>(value, "outbound child")
                        check(message.messageId == key.packetId) { "Offline inventory found a noncanonical outbound child" }
                        val previousBytes = actualOutboundBytes.getOrDefault(key.clientId, 0L)
                        actualOutboundBytes[key.clientId] = previousBytes + outboundContentBytes(message, Long.MAX_VALUE - previousBytes)
                        outbound++
                    }
                }
            }
            scan(PUBLICATION_CACHE_NAME) { rawKey, rawValue ->
                val key = inventoryRecord<PublicationKey>(rawKey, "publication control key")
                when (val value = inventoryRecord<PublicationEntry>(rawValue, "publication control record")) {
                    is PublicationQuotaConfiguration -> check(key == PublicationKey(QUOTA_CONTROL_CLIENT, QUOTA_CONFIGURATION_ID) &&
                        value.writerVersion == LegacySessionMigrationGuard.SCHEMA_VERSION &&
                        value.maxOutboundBytesPerSession > 0 &&
                        expectedOutboundBytes.values.all { it <= value.maxOutboundBytesPerSession }) {
                        "Offline inventory found a noncanonical publication configuration"
                    }
                    is PublicationQuotaBucket -> check((0 until PUBLICATION_QUOTA_BUCKETS).any { key == quotaBucketKey(it) } &&
                        value.pendingPublications == 0L && value.pendingBytes == 0L && value.receiptSlots == 0L &&
                        value.completedWillMarkers == 0L && value.deliveryPlanBytes == 0L && value.deliveryTargetSlots == 0L) {
                        "Offline inventory found a nonempty publication quota in $PUBLICATION_CACHE_NAME"
                    }
                    is StoredPublication -> error("Offline inventory requires no work in $PUBLICATION_CACHE_NAME")
                    is PublicationQueue, is PublicationQueueNode -> error("Offline inventory requires no queued publications")
                    is PublicationDeliveryEntry -> error("Offline inventory requires no publication delivery progress")
                }
            }
            listOf(CLEANUP_CACHE_NAME, RECEIPT_CACHE_NAME).forEach { name ->
                scan(name) { _, _ -> error("Offline inventory requires an empty $name cache") }
            }
            check(subscriptions == expectedSubscriptions && inbound == expectedInbound && outbound == expectedOutbound) {
                "Offline inventory is missing indexed session children"
            }
            check(expectedOutboundBytes.all { (clientId, bytes) -> actualOutboundBytes.getOrDefault(clientId, 0L) == bytes }) {
                "Offline inventory found an inconsistent outbound byte count"
            }
            caches.forEach { (name, cache) ->
                check(cache == null || cache.lostPartitions().isEmpty()) { "Offline inventory lost partitions in $name" }
            }
            LegacySessionMigrationGuard.requireCompatibleMembers(ignite)
            check(ignite.cluster().topologyVersion() == topology) { "Offline inventory topology changed during inspection" }
            return OfflineSessionImportInventory(headers, subscriptions, inbound, outbound, topology)
        }

        private inline fun <reified T : Any> inventoryRecord(raw: Any?, label: String): T =
            checkNotNull((if (raw is BinaryObject) raw.deserialize<Any>() else raw) as? T) {
                "Offline inventory found an invalid $label"
            }

        private fun checkInventoryValueType(ignite: Ignite, raw: Any, type: Class<*>) {
            check(raw is BinaryObject && raw.type().typeId() == ignite.binary().typeId(type.name)) {
                "Offline inventory found an invalid child value type"
            }
        }

        private fun <K, V> validateExistingCache(
            ignite: Ignite, cache: IgniteCache<K, V>, name: String, keyType: Class<*>, valueType: Class<*>
        ): CacheConfiguration<K, V> {
            val actual = cache.getConfiguration(CacheConfiguration<K, V>().javaClass)
            require(actual.name == name && actual.sqlSchema == GlobalConstant.SCHEMA_NAME &&
                actual.keyType == keyType && actual.valueType == valueType) {
                "Existing $name cache has an incompatible schema"
            }
            require(actual.atomicityMode == CacheAtomicityMode.TRANSACTIONAL &&
                actual.writeSynchronizationMode == CacheWriteSynchronizationMode.FULL_SYNC &&
                (actual.cacheMode == CacheMode.PARTITIONED || actual.cacheMode == CacheMode.REPLICATED) && actual.backups >= 0) {
                "Existing $name cache has incompatible transaction or replication settings"
            }
            val expiry = actual.expiryPolicyFactory?.create()
            require(expiry == null || (expiry.expiryForCreation == Duration.ETERNAL &&
                (expiry.expiryForUpdate == null || expiry.expiryForUpdate == Duration.ETERNAL) &&
                (expiry.expiryForAccess == null || expiry.expiryForAccess == Duration.ETERNAL))) {
                "Existing $name cache must not expire individual records"
            }
            require(actual.evictionPolicyFactory == null && actual.evictionPolicy == null) {
                "Existing $name cache must not evict individual records"
            }
            val defaultRegionName = ignite.configuration().dataStorageConfiguration
                ?.defaultDataRegionConfiguration?.name
                ?: DataStorageConfiguration().defaultDataRegionConfiguration.name
            require((actual.dataRegionName ?: defaultRegionName) == defaultRegionName) {
                "Existing $name cache must use the configured default data region"
            }
            require(!actual.isReadThrough && !actual.isWriteThrough && actual.cacheStoreFactory == null &&
                !actual.isWriteBehindEnabled && actual.interceptor == null) {
                "Existing $name cache must not delegate session mutations to external stores or interceptors"
            }
            require((actual.rebalanceMode == CacheRebalanceMode.ASYNC || actual.rebalanceMode == CacheRebalanceMode.SYNC) &&
                actual.rebalanceDelay >= 0) {
                "Existing $name cache must enable automatic partition rebalancing"
            }
            require(actual.partitionLossPolicy == PartitionLossPolicy.READ_WRITE_SAFE) {
                "Existing $name cache requires READ_WRITE_SAFE partition loss handling"
            }
            return actual
        }

        const val HEADER_CACHE_NAME = CacheName.SESSION_HEADERS_V2
        const val SUBSCRIPTION_CACHE_NAME = CacheName.SESSION_SUBSCRIPTIONS_V2
        const val INFLIGHT_CACHE_NAME = CacheName.SESSION_INFLIGHT_V2
        const val CLEANUP_CACHE_NAME = CacheName.SESSION_CLEANUP_V2
        const val PUBLICATION_CACHE_NAME = CacheName.PUBLICATIONS_V1
        const val RECEIPT_CACHE_NAME = CacheName.INBOUND_QOS2_RECEIPTS_V1
        private const val NEVER_EXPIRE_SECONDS = 0xFFFFFFFFL
        private const val CLAIM_TIMEOUT_MILLIS = 30_000L
        private const val TRANSACTION_TIMEOUT_MILLIS = 10_000L
        private const val MAX_SUBSCRIPTIONS_PER_SESSION = 10_000
        private const val MAX_CLEANUP_BATCH_SIZE = 1000
        private const val MAX_FAILED_NODE_EVIDENCE = 4096
        private const val MAX_PUBLICATION_CONTINUATIONS = 128
        private const val MAINTENANCE_PAGE_SIZE = 32
        private const val MAX_PUBLICATION_LEASE_MILLIS = 5 * 60_000L
        private const val COMPLETED_PUBLICATION_RETENTION_MILLIS = 24 * 60 * 60_000L
        private const val COMPLETED_RECEIPT_RETENTION_MILLIS = 24 * 60 * 60_000L
        private const val WILL_PUBLICATION_PREFIX = "will:"
        private const val PUBLICATION_QUOTA_BUCKETS = 64
        private const val QUOTA_CONTROL_CLIENT = "__taiyi_publication_quota__"
        private const val QUOTA_CONFIGURATION_ID = "quota:configuration"
        private const val QUOTA_BUCKET_PREFIX = "quota:bucket:"
        private const val PUBLICATION_QUEUE_ID = "queue:head-tail"
        private const val PUBLICATION_QUEUE_NODE_PREFIX = "queue:node:"

        private fun queueKey(clientId: String): PublicationKey = PublicationKey(clientId, PUBLICATION_QUEUE_ID)

        private fun queueNodeKey(clientId: String, publicationId: String): PublicationKey =
            PublicationKey(clientId, PUBLICATION_QUEUE_NODE_PREFIX + publicationId)

        private fun qos2PublicationId(exchangeId: UUID): String = "qos2:$exchangeId"

        private fun quotaBucketKey(index: Int): PublicationKey = PublicationKey(
            "$QUOTA_CONTROL_CLIENT:$index", QUOTA_BUCKET_PREFIX + index)

        private fun willPublicationId(willId: String): String = WILL_PUBLICATION_PREFIX + willId
    }
}

internal val sessionHeaderSerialVersionUid: Long =
    java.io.ObjectStreamClass.lookup(SessionHeader::class.java).serialVersionUID

private data class SessionHeader(
    val sessionId: String? = null,
    override val owner: SessionOwner? = null,
    val state: SessionConnectionState = SessionConnectionState.CLOSED,
    val pending: SessionConnectClaim? = null,
    val pendingWillReservedBytes: Long? = null,
    val handoffConfirmationId: String? = null,
    val ownerFailureConfirmationId: String? = null,
    val subscriptionFilters: Set<String> = emptySet(),
    val inboundPacketIds: Set<Int> = emptySet(),
    val outboundPacketIds: Set<Int> = emptySet(),
    val outboundBytes: Long = 0L,
    val receiptPacketIds: PacketIdBitSet = PacketIdBitSet.EMPTY,
    val expiryIntervalSeconds: Long = 0L,
    val closedAtMillis: Long? = null,
    val expiresAtMillis: Long? = null,
    val retired: Boolean = false,
    val willId: String? = null,
    val terminationCause: SessionTerminationCause? = null,
    val protocolVersion: Int = 5,
    val clientRecord: ClientRecord? = null,
    val importReceipt: OfflineSessionImportReceipt? = null,
    val writerVersion: Int = LegacySessionMigrationGuard.SCHEMA_VERSION
) : Serializable, SessionRoutingHeader {
    override val online: Boolean get() = state == SessionConnectionState.ACTIVE
    override val persistentSubscriptions: Boolean
        get() = !retired && expiryIntervalSeconds > 0 && subscriptionFilters.isNotEmpty()

    fun inflightPacketIds(direction: InflightDirection): Set<Int> = when (direction) {
        InflightDirection.INBOUND -> inboundPacketIds
        InflightDirection.OUTBOUND -> outboundPacketIds
    }
}

private enum class SessionConnectionState { ACTIVE, DRAINING, CLOSED }

private class PacketIdBitSet private constructor(private val words: LongArray) : Serializable {
    fun isEmpty(): Boolean = words.isEmpty()
    fun isNotEmpty(): Boolean = words.isNotEmpty()

    operator fun contains(packetId: Int): Boolean {
        if (packetId < 0) return false
        val wordIndex = packetId ushr 6
        if (wordIndex >= words.size) return false
        return (words[wordIndex] and (1L shl (packetId and 63))) != 0L
    }

    operator fun plus(packetId: Int): PacketIdBitSet {
        require(packetId >= 0) { "Packet identifier must not be negative" }
        val wordIndex = packetId ushr 6
        val bit = 1L shl (packetId and 63)
        if (wordIndex < words.size && (words[wordIndex] and bit) != 0L) return this
        val next = words.copyOf(maxOf(words.size, wordIndex + 1))
        next[wordIndex] = next[wordIndex] or bit
        return PacketIdBitSet(next)
    }

    operator fun minus(packetId: Int): PacketIdBitSet {
        if (packetId < 0) return this
        val wordIndex = packetId ushr 6
        val bit = 1L shl (packetId and 63)
        if (wordIndex >= words.size || (words[wordIndex] and bit) == 0L) return this
        val next = words.copyOf()
        next[wordIndex] = next[wordIndex] and bit.inv()
        var newLen = next.size
        while (newLen > 0 && next[newLen - 1] == 0L) newLen--
        return if (newLen == 0) EMPTY else PacketIdBitSet(if (newLen == next.size) next else next.copyOf(newLen))
    }

    fun toSet(): Set<Int> {
        if (words.isEmpty()) return emptySet()
        val result = LinkedHashSet<Int>()
        for (wordIndex in words.indices) {
            var word = words[wordIndex]
            while (word != 0L) {
                val tz = java.lang.Long.numberOfTrailingZeros(word)
                result.add((wordIndex shl 6) + tz)
                word = word and (word - 1L)
            }
        }
        return result
    }

    override fun equals(other: Any?): Boolean =
        this === other || (other is PacketIdBitSet && words.contentEquals(other.words))

    override fun hashCode(): Int = words.contentHashCode()

    override fun toString(): String = "PacketIdBitSet(words=${words.size})"

    companion object {
        private const val serialVersionUID: Long = 1L
        val EMPTY = PacketIdBitSet(LongArray(0))
    }
}

private data class SubscriptionKey(
    @field:AffinityKeyMapped val clientId: String,
    val sessionId: String,
    val topicFilter: String
) : Serializable

private data class InflightKey(
    @field:AffinityKeyMapped val clientId: String,
    val sessionId: String,
    val direction: InflightDirection,
    val packetId: Int
) : Serializable

private data class SessionKey(
    @field:AffinityKeyMapped val clientId: String,
    val sessionId: String
) : Serializable

private data class PublicationKey(
    @field:AffinityKeyMapped val clientId: String,
    val publicationId: String,
    val deliveryIdentity: PublicationDeliveryIdentity? = null
) : Serializable

private data class ReceiptKey(
    @field:AffinityKeyMapped val clientId: String,
    val sessionId: String,
    val packetId: Int
) : Serializable

private data class SessionChildren(
    val subscriptionFilters: Set<String>,
    val inboundPacketIds: Set<Int>,
    val outboundPacketIds: Set<Int>,
    val receiptPacketIds: Set<Int> = emptySet()
) : Serializable

private data class SessionExpiryCandidate(
    val clientId: String,
    val sessionId: String?,
    val owner: SessionOwner?,
    val expiresAtMillis: Long?,
    val closed: Boolean,
    val retired: Boolean,
    val pendingClaimId: String?,
    val pendingDeadlineAtMillis: Long?
) : Serializable

private data class FailedNodeIdentity(val nodeId: String, val nodeBootId: UUID) : Serializable

/** Every row is returned: filtering at the server would hide unbounded scanning from the budget. */
private object SessionExpiryProjection : IgniteClosure<Cache.Entry<String, SessionHeader>, SessionExpiryCandidate> {
    override fun apply(entry: Cache.Entry<String, SessionHeader>): SessionExpiryCandidate = entry.value.let {
        SessionExpiryCandidate(entry.key, it.sessionId, it.owner, it.expiresAtMillis,
            it.state == SessionConnectionState.CLOSED, it.retired, it.pending?.claimId, it.pending?.deadlineAtMillis)
    }
}

private object SessionCleanupProjection : IgniteClosure<Cache.Entry<SessionKey, SessionChildren>, SessionKey> {
    override fun apply(entry: Cache.Entry<SessionKey, SessionChildren>): SessionKey = entry.key
}

private data class WillLifecycle(
    val delayIntervalSeconds: Long,
    val closedAtMillis: Long? = null,
    val sessionExpiresAtMillis: Long? = null,
    val terminationCause: SessionTerminationCause? = null
) : Serializable

private sealed interface PublicationEntry : Serializable

private data class PublicationQuotaConfiguration(
    val capacity: PublicationCapacityConfig,
    val maxOutboundBytesPerSession: Long,
    val writerVersion: Int = LegacySessionMigrationGuard.SCHEMA_VERSION
) : PublicationEntry

private data class PublicationQuotaBucket(
    val pendingPublications: Long = 0,
    val pendingBytes: Long = 0,
    val receiptSlots: Long = 0,
    val completedWillMarkers: Long = 0,
    val deliveryPlanBytes: Long = 0,
    val deliveryTargetSlots: Long = 0
) : PublicationEntry

/** Terminal progress outlives the target's ACK and is removed only with its source work. */
private data class PublicationDeliveryEntry(val accepted: Boolean) : PublicationEntry

/** At most one queue per publisher with accepted QoS 2 work; empty queues are removed. */
private data class PublicationQueue(val headId: String, val tailId: String) : PublicationEntry

/** The payload remains solely in its WAITING receipt or released work record. */
private data class PublicationQueueNode(val previousId: String?, val nextId: String?) : PublicationEntry

private data class StoredPublication(
    val publicationId: String,
    val sourceOwner: SessionOwner,
    val source: PublicationSource,
    val publication: JsonPublishMessage?,
    val extensions: PublicationExtensions?,
    val scheduledAtMillis: Long? = null,
    val state: WillPublicationState = WillPublicationState.PENDING,
    val nextAttemptAtMillis: Long? = null,
    val attempt: Int = 0,
    val claimId: String? = null,
    val leaseUntilMillis: Long? = null,
    val firstPublishedAtMillis: Long? = null,
    val expiryStartedAtMillis: Long? = null,
    val completedAtMillis: Long? = null,
    val lastFailureAtMillis: Long? = null,
    val willLifecycle: WillLifecycle? = null,
    val reservedPublicationBytes: Long = 0,
    val deliveryPlans: Map<String, List<PublicationDeliveryTarget>> = emptyMap(),
    val reservedDeliveryPlanBytes: Long = 0,
    val retainedApplied: Boolean = false
) : PublicationEntry

/** Logical frozen content only: protocol state, retries and time do not change the charge. */
private fun outboundContentBytes(message: SerializableInflightMessage, limit: Long = Long.MAX_VALUE): Long {
    val capacityFailure = { SessionOutboundCapacityExceededException("Session outbound byte capacity is exhausted") }
    val counter = PublicationByteCounter(limit, capacityFailure)
    counter.count(64L)
    counter.count(utf8ByteLength(message.message.topicName))
    counter.count(utf8ByteLength(message.actualTopic))
    counter.count(message.message.payload.size.toLong())
    message.deliveryIdentity?.let { identity ->
        counter.count(utf8ByteLength(identity.publicationId))
        counter.count(utf8ByteLength(identity.targetClientId))
        counter.count(utf8ByteLength(identity.targetSessionId))
    }
    message.message.properties?.let { properties ->
        try {
            DatabindCodec.mapper().writeValue(counter, properties.list)
        } catch (failure: Exception) {
            if (counter.limitExceeded) throw capacityFailure()
            throw failure
        }
    }
    return counter.bytes
}

private fun utf8ByteLength(value: String): Long {
    var bytes = 0L
    var index = 0
    val len = value.length
    while (index < len) {
        val c = value[index].code
        if (c < 0x80) {
            bytes += 1L
        } else if (c < 0x800) {
            bytes += 2L
        } else if (c in 0xD800..0xDBFF && index + 1 < len && value[index + 1].code in 0xDC00..0xDFFF) {
            bytes += 4L
            index++
        } else {
            bytes += 3L
        }
        index++
    }
    return bytes
}

private fun outboundTotalBytes(messages: Iterable<SerializableInflightMessage>, limit: Long): Long {
    var total = 0L
    messages.forEach { total += outboundContentBytes(it, limit - total) }
    return total
}

private class PublicationByteCounter(
    private val limit: Long,
    private val capacityFailure: () -> IllegalStateException = {
        PublicationCapacityExceededException("Publication content exceeds its bucket byte capacity")
    }
) : OutputStream() {
    var bytes: Long = 0
        private set
    var limitExceeded: Boolean = false
        private set

    override fun write(value: Int) = count(1L)
    override fun write(buffer: ByteArray, offset: Int, length: Int) = count(length.toLong())

    fun count(length: Long) {
        if (length > limit - bytes) {
            limitExceeded = true
            throw capacityFailure()
        }
        bytes += length
    }
}

private data class PublicationCandidate(val key: PublicationKey, val dueAtMillis: Long?, val completedAtMillis: Long?) : Serializable

private data class ReleasedReceiptCandidate(val key: ReceiptKey, val exchangeId: UUID, val releasedAtMillis: Long?) : Serializable

private object ReleasedReceiptProjection : IgniteClosure<Cache.Entry<ReceiptKey, InboundQos2Receipt>, ReleasedReceiptCandidate> {
    override fun apply(entry: Cache.Entry<ReceiptKey, InboundQos2Receipt>): ReleasedReceiptCandidate = entry.value.let {
        ReleasedReceiptCandidate(entry.key, it.exchangeId, if (it.state == InboundQos2State.RELEASED) it.releasedAtMillis else null)
    }
}

private object PublicationProjection : IgniteClosure<Cache.Entry<PublicationKey, PublicationEntry>, PublicationCandidate> {
    override fun apply(entry: Cache.Entry<PublicationKey, PublicationEntry>): PublicationCandidate = when (val value = entry.value) {
        is StoredPublication -> PublicationCandidate(entry.key,
            if (value.source is PublicationSource.Qos2) null else publicationDueAt(value.state, value.scheduledAtMillis,
                value.nextAttemptAtMillis, value.leaseUntilMillis), value.completedAtMillis)
        // Only the authoritative queue head needs a claim transaction. The transaction still
        // rechecks the current head, due time and lease; WAITING heads have no work to claim yet.
        is PublicationQueue -> PublicationCandidate(PublicationKey(entry.key.clientId, value.headId), 0L, null)
        // Control rows consume scan allowance just like work; filtering would hide physical scanning.
        is PublicationQuotaBucket, is PublicationQuotaConfiguration, is PublicationQueueNode, is PublicationDeliveryEntry ->
            PublicationCandidate(entry.key, null, null)
    }
}

private fun publicationDueAt(state: WillPublicationState, publishAt: Long?, nextAttemptAt: Long?, leaseUntil: Long?): Long? {
    if (publishAt == null || state == WillPublicationState.COMPLETED) return null
    return if (state == WillPublicationState.IN_FLIGHT) {
        leaseUntil?.let { maxOf(publishAt, nextAttemptAt ?: publishAt, it) }
    } else maxOf(publishAt, nextAttemptAt ?: publishAt)
}

package com.wind.taiyi.common

import com.wind.taiyi.Application
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.codec.DurablePublicationJson
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.codec.expiresAtMillis
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.PublicationDeliveryResult
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.utils.awaitStorageOperation
import com.wind.taiyi.utils.MqttPropertyWrapper.copy
import com.wind.taiyi.utils.MqttPropertyWrapper.setSubscriptionIdentifiers
import com.wind.taiyi.utils.NoOpRateLimiter
import com.wind.taiyi.utils.RateLimiter
import com.wind.taiyi.utils.TokenBucketRateLimiter
import com.wind.taiyi.utils.TopicMatcher
import com.wind.taiyi.verticles.remote.FINAL_DELIVERY_TIMEOUT_MS
import com.wind.taiyi.verticles.sharding.MessageDeduplicator
import com.wind.taiyi.verticles.sharding.DistributionStats
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.Future
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.messages.MqttPublishMessage
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Semaphore
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull

private const val CLIENT_CLOSE_BATCH_SIZE = 32
private const val PUBLICATION_DELIVERY_BATCH_SIZE = 32

class ClientManager(private val mqttConfig: MqttServerConfig) {
    private val logger = LoggerFactory.getLogger(ClientManager::class.java)
    private val clients = ConcurrentHashMap<String, MqttClient>()
    private val remoteAcceptances = MessageDeduplicator()
    private val connectionPermits = Semaphore(mqttConfig.maxConnections)
    // Bounded lock storage; slow CLEAR/LOAD operations for the same ID cannot overtake each other.
    private val sessionPreparationLocks = Array(64) { Mutex() }
    // Replacement waits for termination, which itself acquires a session preparation lock.
    private val replacementLocks = Array(64) { Mutex() }

    /** No waiting room: a CONNECT either owns a node-wide slot or is rejected immediately. */
    fun tryAcquireConnection(): ConnectionAdmission? =
        if (connectionPermits.tryAcquire()) ConnectionAdmission(connectionPermits::release) else null

    /** A slot covers both handshake workers and the accepted client's complete lifetime. */
    class ConnectionAdmission internal constructor(private val releasePermit: () -> Unit) {
        private val lock = Any()
        private var handshakeFinished = false
        private var clientFinished = true
        private var clientAttached = false
        private var released = false

        val hasClient: Boolean
            get() = synchronized(lock) { clientAttached }

        fun attachClient(client: MqttClient) {
            synchronized(lock) {
                check(!handshakeFinished && !clientAttached) { "A connection admission can only attach one live client" }
                clientAttached = true
                clientFinished = false
            }
            client.clientScope.coroutineContext.job.invokeOnCompletion {
                synchronized(lock) {
                    clientFinished = true
                    releaseIfFinished()
                }
            }
        }

        fun finishHandshake() {
            synchronized(lock) {
                handshakeFinished = true
                releaseIfFinished()
            }
        }

        private fun releaseIfFinished() {
            if (handshakeFinished && clientFinished && !released) {
                released = true
                releasePermit()
            }
        }
    }

    suspend fun <T> withSessionPreparation(clientId: String, action: suspend () -> T): T =
        sessionPreparationLocks[(clientId.hashCode() and Int.MAX_VALUE) % sessionPreparationLocks.size]
            .withLock { action() }

    // Add client
    fun addClient(client: MqttClient) = clients.put(client.clientId, client)

    // Get all clients
    fun getClients(): Collection<MqttClient> = clients.values

    // Get client
    fun getClient(clientId: String): MqttClient? = clients[clientId]

    fun getActiveClientCount(): Int = clients.size

    /** CONNECT must wait for the previous accepted connection's final session snapshot. */
    suspend fun createClientAfterTermination(
        endpoint: MqttEndpoint,
        vertx: Vertx,
        inboundFlowControl: MqttInboundFlowControl? = null,
        terminate: suspend (MqttClient) -> Unit
    ): MqttClient {
        val clientId = endpoint.clientIdentifier()
        return replacementLocks[(clientId.hashCode() and Int.MAX_VALUE) % replacementLocks.size].withLock {
            // Preparation publishes owner and restored maps as one boundary. A local
            // replacement must not decide that an entered activation is still unowned,
            // or persist an owner whose outbound snapshot has not been restored yet.
            withSessionPreparation(clientId) {
                val previous = clients[clientId]
                if (previous != null) {
                    previous.finishBeforeReplacement { terminate(previous) }
                    removeClient(previous)
                }
                currentCoroutineContext().ensureActive()
                createClient(endpoint, vertx, inboundFlowControl)
            }
        }
    }

    // Create client
    fun createClient(endpoint: MqttEndpoint, vertx: Vertx, inboundFlowControl: MqttInboundFlowControl? = null): MqttClient {
        val clientId = endpoint.clientIdentifier()
        // Select actual rate limiting component or no-op implementation based on enabled switch
        val rateLimiter: RateLimiter = if (mqttConfig.rateLimit.enabled) {
            TokenBucketRateLimiter(
                maxTokensPerSecond = mqttConfig.rateLimit.maxMessagesPerSecond,
                rejectThreshold = mqttConfig.rateLimit.rejectThreshold
            )
        } else {
            NoOpRateLimiter() // Use no-op implementation when rate limiting is disabled, no performance overhead
        }
        val client = MqttClient(endpoint, vertx, rateLimiter, inboundFlowControl = inboundFlowControl)
        val existingClient = clients.put(clientId, client)
        if (existingClient != null) {
            logger.info("Client: $clientId - Kicking out existing connection for new connection")
            runCatching { existingClient.closeEndpoint() }.onFailure {
                logger.warn("Client: $clientId - Failed to close replaced endpoint", it)
                existingClient.closeResources()
                existingClient.clearSession()
            }
        }
        return client
    }

    // Remove client and clean up resources
    fun removeClient(clientId: String) {
        val client = clients.remove(clientId)
        client?.clean()
    }

    /** A failed handshake can only remove its own connection, never a replacement. */
    fun removeClient(client: MqttClient): Boolean {
        val removed = clients.remove(client.clientId, client)
        client.cancelScope()
        client.clearSession()
        return removed
    }

    /** Drain only the supplied connection instances, preserving clients owned by other deployments. */
    suspend fun closeClients(selectedClients: Collection<MqttClient>, terminate: suspend (MqttClient) -> Unit) {
        withContext(NonCancellable) {
            var failure: IllegalStateException? = null
            selectedClients.toSet().chunked(CLIENT_CLOSE_BATCH_SIZE).forEach { batch ->
                val failures = coroutineScope {
                    batch.map { client ->
                        async {
                            withSessionPreparation(client.clientId) {
                                val termination = runCatching { client.terminateAndJoin { terminate(client) } }
                                // Only an owned failure needs its sealed snapshot for retry.
                                // Purely pending runtimes have no durable session to recover.
                                val removal = if (termination.isSuccess || client.sessionOwner == null) runCatching { removeClient(client) }
                                    else Result.success(false)
                                listOfNotNull(termination.exceptionOrNull(), removal.exceptionOrNull())
                            }
                        }
                    }.awaitAll()
                }
                failures.flatten().forEach { problem ->
                    val first = failure
                    // Recovered coroutine exceptions may be copied and unwrapped again.
                    // Keep all failures on a fresh aggregate so later recovery preserves them.
                    if (first == null) failure = IllegalStateException("Failed to close MQTT clients", problem)
                    else first.addSuppressed(problem)
                }
            }
            failure?.let { throw it }
        }
    }

    // Clear all clients
    fun clear() {
        clients.clear()
        remoteAcceptances.clear()
    }

    /**
     * 分发路径的匹配结果聚合器。
     *
     * 按线程复用：稳态下每条消息的订阅匹配不再产生 Map 与列表对象
     * （20 个订阅者的场景约省 1.6 KB/消息）。本地路径与跨节点路径各用一份，
     * 避免两条路径在同一线程上互相覆盖。
     */
    private val localMatchAccumulator = ThreadLocal.withInitial { SubscriberMatchAccumulator<String>() }
    private val remoteMatchAccumulator = ThreadLocal.withInitial { SubscriberMatchAccumulator<String>() }

    /**
     * Distribute message locally
     */
    fun distributeMessageLocally(subManager: SubscriptionTreeManager, publisherId: String, actualTopic: String,
        message: MqttPublishMessage, expiresAtMillis: Long? = message.expiresAtMillis()) {
        try {
            // Find matching subscribers（结果聚合到可复用容器，不产生结果容器分配）
            val acc = localMatchAccumulator.get()
            subManager.findMatchesInto(actualTopic, acc)
            distributeToSubscribers(publisherId, actualTopic, message, acc, sourceTree = subManager,
                expiresAtMillis = expiresAtMillis)
        } catch (e: Exception) {
            logger.error("Publisher: $publisherId - Error distributing message locally (messageId: ${message.messageId()}, topic: $actualTopic)", e)
        }
    }

    /** Completes local durable QoS acceptance (or QoS 0 writes) before publisher acceptance. */
    suspend fun acceptMessageLocally(subManager: SubscriptionTreeManager, publisherId: String, actualTopic: String,
        message: MqttPublishMessage, expiresAtMillis: Long? = message.expiresAtMillis()) {
        val standaloneQos1 = !Application.isCluster && message.qosLevel() == MqttQoS.AT_LEAST_ONCE
        val persistent = if (standaloneQos1) {
            subManager.findPersistentMatches(actualTopic)
        } else emptyMap()
        val admitted = if (persistent.isEmpty()) null else mutableSetOf<SessionIdentity>()
        val acc = localMatchAccumulator.get()
        subManager.findMatchesInto(actualTopic, acc)
        distributeMatchesAwait(publisherId, actualTopic, message, acc, sourceTree = subManager,
            expiresAtMillis = expiresAtMillis, admitted = admitted, skipDisconnectedTransientSubscribers = standaloneQos1)
        if (admitted == null || admitted.containsAll(persistent.keys)) return

        val storage = subManager.storageManager.ownedSessionStorage
        val publication = JsonPublishMessage.from(message).copy(topicName = actualTopic)
        for ((session, filters) in persistent) {
            if (session in admitted) continue
            val owner = awaitStorageOperation {
                storage.enqueueOfflineQos1(session, filters, publisherId, publication, expiresAtMillis)
            } ?: continue
            // Activation commits before the restored route and CONNACK are visible.
            val resumed = getClient(session.clientId)?.takeIf { it.connectionId == owner.connectionId }
            val timeout = mqttConfig.connectionTimeout.toLong().takeIf { it > 0 } ?: MqttDefaults.CONNECTION_TIMEOUT.toLong()
            check(resumed != null && withTimeoutOrNull(timeout) { resumed.awaitReadyForDelivery() } == true) {
                "Subscriber session did not finish reconnecting"
            }
            val resumedMatches = SubscriberMatchAccumulator<String>()
            filters.forEach { resumedMatches.add(session.clientId, it) }
            val resumedWrites = mutableListOf<Future<Int>>()
            distributeToSubscribers(publisherId, actualTopic, message, resumedMatches, resumedWrites,
                sourceTree = subManager, subscriberOwners = mapOf(session.clientId to owner), expiresAtMillis = expiresAtMillis)
            check(resumedWrites.isNotEmpty()) { "Subscriber session is still reconnecting" }
            Future.all(resumedWrites).coAwait()
        }
    }

    /** Freeze routing once; an ACK must not make a previously accepted target eligible again. */
    suspend fun acceptPublicationLocally(subManager: SubscriptionTreeManager, publication: DurablePublication,
        storage: OwnedSessionStorage, nodeId: String) {
        val candidates = collectPublicationCandidates(subManager, publication)
        val pending = checkNotNull(awaitStorageOperation {
            storage.preparePublicationDeliveries(publication, candidates, nodeId)
        }) { "Publication delivery plan claim is stale" }
        deliverPreparedPublicationTargets(publication, pending, storage, nodeId)
    }

    /** Final-hop shard acceptance: freeze the complete local online and offline target plan once. */
    suspend fun acceptDurablePublicationLocally(
        subManager: SubscriptionTreeManager,
        publication: DurablePublication,
        storage: OwnedSessionStorage,
        nodeId: String,
        scope: String,
        subscriberOwners: Map<String, SessionOwner>? = null,
        persistentTargets: Collection<SessionIdentity> = emptyList()
    ) {
        val candidates = LinkedHashMap<Pair<String, String>, PublicationDeliveryTarget>()
        collectDurableOnlineCandidates(subManager, publication, subscriberOwners).forEach { target ->
            candidates[target.clientId to target.sessionId] = target
        }
        if (persistentTargets.isNotEmpty()) {
            val projected = awaitStorageOperation {
                storage.projectOfflinePublicationTargets(publication, persistentTargets)
            }
            projected.forEach { target -> candidates.putIfAbsent(target.clientId to target.sessionId, target) }
        }
        val pending = checkNotNull(awaitStorageOperation {
            storage.preparePublicationDeliveries(publication, candidates.values.toList(), scope)
        }) { "Publication delivery plan claim is stale" }
        deliverPreparedPublicationTargets(publication, pending, storage, nodeId)
    }

    private fun collectDurableOnlineCandidates(
        subManager: SubscriptionTreeManager,
        publication: DurablePublication,
        subscriberOwners: Map<String, SessionOwner>?
    ): List<PublicationDeliveryTarget> {
        if (subscriberOwners == null) return collectPublicationCandidates(subManager, publication)
        val topic = publication.publication.topicName
        val publisherId = publication.sourceOwner.clientId
        return buildList {
            for ((clientId, expectedOwner) in subscriberOwners) {
                val subscriber = checkNotNull(getClient(clientId)) {
                    "Publication target $clientId has no local runtime"
                }
                check(subscriber.sessionOwner == expectedOwner && subscriber.isConnected()) {
                    "Publication target $clientId no longer has the expected owner"
                }
                val filters = subscriber.getSubscriptions().map { it.topicName() }
                    .filter { TopicMatcher.matches(it, topic) }
                if (filters.isEmpty()) continue
                selectDeliveryTarget(publisherId, subscriber, filters,
                    publication.publication.qosLevel, publication.publication.isRetain)?.let(::add)
            }
        }
    }

    internal fun collectPublicationCandidates(
        subManager: SubscriptionTreeManager,
        publication: DurablePublication
    ): List<PublicationDeliveryTarget> {
        val matches = localMatchAccumulator.get()
        subManager.findMatchesInto(publication.publication.topicName, matches)
        return buildList {
            for (i in 0 until matches.size) {
                val subscriber = getClient(matches.clientAt(i)) ?: continue
                val owner = subscriber.sessionOwner ?: continue
                val filters = matches.filtersAt(i)
                if (!subManager.matchesOwner(owner, filters)) continue
                selectDeliveryTarget(publication.sourceOwner.clientId, subscriber, filters,
                    publication.publication.qosLevel, publication.publication.isRetain)?.let(::add)
            }
        }
    }

    internal suspend fun deliverPreparedPublicationTargets(
        publication: DurablePublication,
        pending: List<PublicationDeliveryTarget>,
        storage: OwnedSessionStorage,
        nodeId: String
    ) {
        // Bound live writers even when one publication has a large subscriber set.
        var firstFailure: Exception? = null
        for (batch in pending.chunked(PUBLICATION_DELIVERY_BATCH_SIZE)) {
            val failures = coroutineScope {
                batch.map { target -> async {
                    try {
                        val result = acceptPublicationTarget(publication, target, storage, nodeId)
                        // A stale publication or an offline target is a dispatcher retry, never a writer failure.
                        check(result != PublicationDeliveryResult.RETRY && result != PublicationDeliveryResult.STALE) {
                            "Publication target ${target.clientId}/${target.sessionId} was not accepted: $result"
                        }
                        null
                    } catch (cancelled: CancellationException) {
                        throw cancelled
                    } catch (failure: Exception) {
                        failure
                    }
                } }.awaitAll()
            }
            if (firstFailure == null) firstFailure = failures.firstOrNull { it != null }
        }
        firstFailure?.let { throw it }
    }

    suspend fun acceptPublicationTargetLocally(publication: DurablePublication, target: PublicationDeliveryTarget,
        storage: OwnedSessionStorage): PublicationDeliveryResult {
        val subscriber = getClient(target.clientId)
        return if (subscriber?.sessionOwner?.sessionId == target.sessionId && subscriber.isConnected()) {
            subscriber.publishPublicationDelivery(publication, target).coAwait()
        } else awaitStorageOperation { storage.acceptPublicationDelivery(publication, target, null, null) }
    }

    internal fun isLocalPublicationTargetReady(target: PublicationDeliveryTarget): Boolean {
        val subscriber = getClient(target.clientId)
        return subscriber != null && subscriber.sessionOwner?.sessionId == target.sessionId && subscriber.isConnected()
    }

    /** Enqueue ordered local deliveries without awaiting acceptance; null falls back to normal routing. */
    internal fun tryEnqueueLocalPublicationDeliveries(
        deliveries: List<Pair<DurablePublication, PublicationDeliveryTarget>>
    ): List<Future<PublicationDeliveryResult>>? {
        if (deliveries.isEmpty()) return emptyList()
        val target = deliveries.first().second
        val subscriber = getClient(target.clientId) ?: return null
        if (subscriber.sessionOwner?.sessionId != target.sessionId || !subscriber.isConnected()) return null
        if (deliveries.any { it.second.clientId != target.clientId || it.second.sessionId != target.sessionId }) return null
        return subscriber.publishPublicationDeliveryBatch(deliveries)
    }

    private suspend fun acceptPublicationTarget(publication: DurablePublication, target: PublicationDeliveryTarget,
        storage: OwnedSessionStorage, nodeId: String): PublicationDeliveryResult {
        val result = acceptPublicationTargetLocally(publication, target, storage)
        if (result != PublicationDeliveryResult.RETRY) return result
        val owner = awaitStorageOperation { storage.getClient(target.clientId) }
            ?.takeIf { it.isConnected }?.sessionOwner
        if (owner?.sessionId != target.sessionId || owner.nodeId == nodeId) return result
        val dispatcher = checkNotNull(Vertx.currentContext()) { "Delivery routing requires a Vert.x context" }.owner()
        val request = JsonObject().put("publication", DurablePublicationJson.encode(publication))
            .put("target", DurablePublicationJson.encodeTarget(target))
        val response = dispatcher.eventBus().request<JsonObject>(EventBusAddress.publicationDeliveryAddr(owner.nodeId),
            request, DeliveryOptions().setSendTimeout(5_000)).coAwait().body()
        return PublicationDeliveryResult.valueOf(requireNotNull(response.getString("result")))
    }

    /**
     * Distribute remote message to local subscribers
     * Completes after owned QoS acceptance or QoS 0 writes; failures reach the remote ACK.
     */
    suspend fun distributeRemoteMessageToLocalClients(publisherId: String, actualTopic: String, message: MqttPublishMessage,
        subscriberIds: Set<String>, subscriberOwners: Map<String, SessionOwner>? = null,
        expiresAtMillis: Long? = message.expiresAtMillis(), messageKey: String? = null,
        requireCurrentOwners: Boolean = false) {
        if (requireCurrentOwners) {
            val ready = withTimeoutOrNull(FINAL_DELIVERY_TIMEOUT_MS) {
                subscriberIds.all { clientId ->
                    // Storage activation can commit before CONNECT binds the owner to its runtime.
                    val expectedConnection = subscriberOwners?.get(clientId)?.connectionId
                    val client = getClient(clientId)?.takeIf { it.connectionId == expectedConnection }
                    client?.awaitReadyForDelivery() == true
                }
            }
            check(ready == true) { "Persistent subscriber connection did not become ready for delivery" }
        }

        val msgId = if (message.messageId() == -1) "N/A" else message.messageId().toString()
        val acc = remoteMatchAccumulator.get()
        acc.reset()
        subscriberIds.forEach { clientId ->
            val client = getClient(clientId)
            val owner = client?.sessionOwner
            if (client == null || owner == null || subscriberOwners?.get(clientId) != owner ||
                (requireCurrentOwners && !client.isConnected())) {
                check(!requireCurrentOwners) { "Subscriber $clientId no longer has the expected owner" }
                return@forEach
            }
            // Collect matching topic filters from the subscriber's session.
            client.getSubscriptions().forEach { sub ->
                if (TopicMatcher.matches(sub.topicName(), actualTopic)) {
                    acc.add(clientId, sub.topicName())
                }
            }
        }
        logger.debug("Remote deliver to local: messageId={} topic={} subscribers={}", msgId, actualTopic, acc.size)
        distributeMatchesAwait(publisherId, actualTopic, message, acc, subscriberOwners = subscriberOwners,
            expiresAtMillis = expiresAtMillis, messageKey = messageKey, requireCurrentOwners = requireCurrentOwners)
    }

    /**
     * Bound concurrent outbound acceptance writes on large fanout (> PUBLICATION_DELIVERY_BATCH_SIZE)
     * so a 1,000-subscriber QoS 1 publish does not exhaust the shared blocking-task admission queue.
     * Small fanouts keep the zero-allocation ThreadLocal accumulator fast path.
     */
    private suspend fun distributeMatchesAwait(
        publisherId: String,
        actualTopic: String,
        message: MqttPublishMessage,
        matches: SubscriberMatchAccumulator<String>,
        sourceTree: SubscriptionTreeManager? = null,
        subscriberOwners: Map<String, SessionOwner>? = null,
        expiresAtMillis: Long?,
        messageKey: String? = null,
        admitted: MutableSet<SessionIdentity>? = null,
        requireCurrentOwners: Boolean = false,
        skipDisconnectedTransientSubscribers: Boolean = false
    ) {
        if (matches.size <= PUBLICATION_DELIVERY_BATCH_SIZE) {
            val writes = ArrayList<Future<Int>>(matches.size)
            distributeToSubscribers(publisherId, actualTopic, message, matches, writes, sourceTree = sourceTree,
                subscriberOwners = subscriberOwners, expiresAtMillis = expiresAtMillis, messageKey = messageKey,
                admitted = admitted, requireCurrentOwners = requireCurrentOwners,
                skipDisconnectedTransientSubscribers = skipDisconnectedTransientSubscribers)
            if (writes.isNotEmpty()) Future.all(writes).coAwait()
            return
        }
        // Snapshot the ThreadLocal accumulator before suspending between chunks.
        val snapshot = ArrayList<Pair<String, List<String>>>(matches.size)
        for (i in 0 until matches.size) {
            snapshot.add(matches.clientAt(i) to matches.filtersAt(i).toList())
        }
        val chunkAcc = SubscriberMatchAccumulator<String>()
        for (chunk in snapshot.chunked(PUBLICATION_DELIVERY_BATCH_SIZE)) {
            chunkAcc.reset()
            chunk.forEach { (clientId, filters) ->
                filters.forEach { filter -> chunkAcc.add(clientId, filter) }
            }
            val writes = ArrayList<Future<Int>>(chunk.size)
            distributeToSubscribers(publisherId, actualTopic, message, chunkAcc, writes, sourceTree = sourceTree,
                subscriberOwners = subscriberOwners, expiresAtMillis = expiresAtMillis, messageKey = messageKey,
                admitted = admitted, requireCurrentOwners = requireCurrentOwners,
                skipDisconnectedTransientSubscribers = skipDisconnectedTransientSubscribers)
            if (writes.isNotEmpty()) Future.all(writes).coAwait()
        }
    }

    /**
     * Common distribution logic shared by local and remote distribution paths
     */
    private fun distributeToSubscribers(publisherId: String, actualTopic: String, message: MqttPublishMessage,
        matches: SubscriberMatchAccumulator<String>, writes: MutableList<Future<Int>>? = null,
        sourceTree: SubscriptionTreeManager? = null,
        subscriberOwners: Map<String, SessionOwner>? = null,
        expiresAtMillis: Long?, messageKey: String? = null, admitted: MutableSet<SessionIdentity>? = null,
        requireCurrentOwners: Boolean = false, skipDisconnectedTransientSubscribers: Boolean = false) {
        for (i in 0 until matches.size) {
            val clientId = matches.clientAt(i)
            val topicFilters = matches.filtersAt(i)
            val subscriber = getClient(clientId)
            val owner = subscriber?.sessionOwner
            val ownerMustMatch = sourceTree == null || subscriberOwners != null
            if (subscriber == null || owner == null || (ownerMustMatch && subscriberOwners?.get(clientId) != owner) ||
                (requireCurrentOwners && !subscriber.isConnected())) {
                check(!requireCurrentOwners) { "Subscriber $clientId no longer has the expected owner" }
                continue
            }
            if (sourceTree != null && !sourceTree.matchesOwner(owner, topicFilters)) continue
            if (admitted != null && !subscriber.isConnected()) continue
            val target = selectDeliveryTarget(publisherId, subscriber, topicFilters,
                message.qosLevel().value(), message.isRetain) ?: continue
            var props: MqttProperties? = message.properties()
            if (subscriber.protocolVersion == 5) {
                // 仅在需要写入订阅标识时才复制属性。
                // 原实现对每个订阅者都 copy 一次 MqttProperties（即使属性为空），
                // 而 publishMessage 对空属性本就会退化为 null，属于纯浪费。
                val rawProps = props
                props = when {
                    target.subscriptionIdentifiers.isNotEmpty() -> (rawProps?.copy() ?: MqttProperties()).apply {
                        this.setSubscriptionIdentifiers(target.subscriptionIdentifiers)
                    }
                    rawProps == null || rawProps.isEmpty() -> null
                    else -> rawProps.copy()
                }
            }
            val effectiveQos = target.effectiveQos
            val retain = target.isRetain

            // Publish message（QoS > 0 的 inflight 登记由 publishMessage 统一处理，
            // 以保证 inflight key 与实际下发的 messageId 一致）
            if (writes == null) {
                subscriber.publishMessage(message = message, actualTopic = actualTopic,
                    effectiveQos = MqttQoS.valueOf(effectiveQos), properties = props, isRetain = retain,
                    expiresAtMillis = expiresAtMillis)
            } else {
                val accept = {
                    if (sourceTree == null) DistributionStats.recordLocalPublish()
                    subscriber.publishMessageFuture(message, MqttQoS.valueOf(effectiveQos),
                        actualTopic, props, isRetain = retain, expiresAtMillis = expiresAtMillis)
                }
                val delivery = if (messageKey == null) accept() else remoteAcceptances.acceptOnce(
                    messageKey, SessionOwnerJson.encode(owner).encode(), accept)
                writes.add(if (skipDisconnectedTransientSubscribers && subscriber.requestedSessionExpiryIntervalSeconds == 0L) {
                    // This subscription ends with the connection, so a stopped transport has no delivery to recover.
                    delivery.recover { failure ->
                        if (failure is SubscriberDisconnectedException) Future.succeededFuture(0)
                        else Future.failedFuture(failure)
                    }
                } else delivery)
                admitted?.add(SessionIdentity(clientId, owner.sessionId))
            }
            // 每条消息 × 每个订阅者都会走到这里：使用参数化占位符，
            // 避免在 DEBUG 未开启时仍为每条消息拼接字符串。
            logger.debug("Publisher: {} - Message distributed to subscriber: {} (messageId: {}, topic: {}, QoS: {})",
                publisherId, clientId, message.messageId(), actualTopic, effectiveQos)
        }
    }

    private fun selectDeliveryTarget(publisherId: String, subscriber: MqttClient, topicFilters: Collection<String>,
        publicationQos: Int, publicationRetain: Boolean): PublicationDeliveryTarget? {
        val owner = subscriber.sessionOwner ?: return null
        val (send, subscriptionQos, identifiers) = if (subscriber.protocolVersion == 5) {
            processMessageForMqtt5(publisherId, subscriber, topicFilters)
        } else {
            val qos = processMessageForMqtt3x(subscriber, topicFilters)
            Triple(qos != -1, qos, emptyList())
        }
        if (!send || subscriptionQos == -1) return null
        val retain = publicationRetain && subscriber.protocolVersion == 5 && topicFilters.any { filter ->
            val option = subscriber.getSubscription(filter)?.subscriptionOption()
            option != null && option.isRetainAsPublished &&
                (!option.isNoLocal || subscriber.clientId != publisherId)
        }
        return PublicationDeliveryTarget(subscriber.clientId, owner.sessionId,
            minOf(publicationQos, subscriptionQos), retain, identifiers.toList())
    }

    /**
     * Process message for MQTT5
     * @return Triple<Boolean, Int, List<Int>>
     *     - isSend: Whether to send the message
     *     - subscriptionQos: The QoS selected from eligible subscriptions
     *     - subIds: Subscription Identifier set
     */
    fun processMessageForMqtt5(publisherId: String, client: MqttClient, topicFilters: Collection<String>): Triple<Boolean, Int, List<Int>> {
        var isSend = false
        var maxQos = -1
        // 订阅标识集合：绝大多数订阅未配置订阅标识，惰性创建以避免每次分配集合
        var subIds: MutableSet<Int>? = null
        topicFilters.forEach {
            client.getSubscription(it)?.also { sub ->
                sub.subscriptionOption()?.also { option ->
                    // isNoLocal=true does not send messages to itself
                    if (option.isNoLocal && client.clientId == publisherId) return@forEach
                }

                client.getSubscriptionId(sub.topicName())?.let { sid ->
                    val ids = subIds ?: LinkedHashSet<Int>().also { subIds = it }
                    ids.add(sid)
                }

                sub.qualityOfService()?.also { qos ->
                    maxQos = if (maxQos == -1) qos.value() else maxOf(maxQos, qos.value())
                }

                isSend = true
            }
        }
        return Triple(isSend, maxQos, subIds?.toList() ?: emptyList())
    }

    fun processMessageForMqtt3x(client: MqttClient, topicFilters: Collection<String>): Int {
        var maxQos = -1
        topicFilters.forEach {
            client.getSubscription(it)?.also { sub ->
                sub.qualityOfService()?.also { qos ->
                    maxQos = if (maxQos == -1) qos.value() else maxOf(maxQos, qos.value())
                }
            }
        }
        return maxQos
    }
}



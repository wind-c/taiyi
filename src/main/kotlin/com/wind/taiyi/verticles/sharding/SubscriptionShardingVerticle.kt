package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerPosition
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.buildMessageKey
import com.wind.taiyi.codec.expiresAtMillis
import com.wind.taiyi.codec.parseResponse
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.storage.SessionOutboundCapacityExceededException
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SubscriptionStorage
import com.wind.taiyi.storage.ignite.IgniteOwnedSessionStorage
import com.wind.taiyi.verticles.remote.REQUIRE_CURRENT_OWNERS_HEADER
import com.wind.taiyi.verticles.remote.SHARD_OWNER_TIMEOUT_MS
import com.wind.taiyi.verticles.remote.SubscriptionCacheEventHandler
import com.wind.taiyi.verticles.remote.requestFinalDelivery
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.awaitStorageOperation
import com.wind.taiyi.utils.TopicMatcher
import com.wind.taiyi.verticles.sharding.handler.SubscribeShardingHandler
import com.wind.taiyi.verticles.sharding.handler.UnsubscribeShardingHandler
import com.wind.taiyi.verticles.sharding.ignite.IgniteClusterEventListener
import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.vertx.kotlin.coroutines.CoroutineEventBusSupport
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.eventbus.Message
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.netty.handler.codec.mqtt.MqttQoS
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory

/**
 * 订阅分片主 Verticle
 * 通过组合模式整合各个组件
 */
class SubscriptionShardingVerticle(
    private val clusterEventListenerOverride: ClusterEventListener? = null
) : CoroutineVerticle(), CoroutineEventBusSupport {
    private val logger = LoggerFactory.getLogger(SubscriptionShardingVerticle::class.java)

    private lateinit var currentNodeId: String
    private lateinit var consistentHasher: ConsistentHasher
    private lateinit var shardKeyGenerator: ShardingKeyGenerator
    private lateinit var subscriptionStorage: SubscriptionStorage
    private lateinit var treeManager: ShardingTreeManager
    private lateinit var eventBusProcessor: ShardingEventBusProcessor
    private lateinit var clusterEventListener: ClusterEventListener
    private lateinit var statisticsCollector: StatisticsCollector
    private lateinit var ownerJob: Job
    private lateinit var ownerScope: CoroutineScope
    private val consumers = mutableListOf<MessageConsumer<TransmissiblePublishMessage>>()
    private var diagnosticTimerId: Long? = null
    private var topologyRetry: Job? = null
    private var subscribeHandler: SubscribeShardingHandler? = null
    private var unsubscribeHandler: UnsubscribeShardingHandler? = null
    private val subscriptionListeners = mutableListOf<AutoCloseable>()
    private val stopMutex = Mutex()
    @Volatile private var stopping = false



    override suspend fun start() {
        logger.info("Starting SubscriptionShardingVerticle...")
        ownerJob = SupervisorJob(coroutineContext[Job])
        ownerScope = CoroutineScope(coroutineContext + ownerJob)
        try {
            Application.isSharding = true
            clusterEventListener = clusterEventListenerOverride ?: createClusterEventListener()
            currentNodeId = clusterEventListener.getCurrentNodeId()
            subscriptionStorage = Application.storageManager.subscriptionStorage

            val virtualNodeCount = resolveVirtualNodeCount(
                config, Application.config.vertx.cluster.sharding?.virtualNodeCount ?: 150
            )
            consistentHasher = ConsistentHasher(virtualNodeCount)
            shardKeyGenerator = Application.shardKeyGenerator
            treeManager = ShardingTreeManager(subscriptionStorage, consistentHasher, shardKeyGenerator, currentNodeId,
                Application.storageManager.ownedSessionStorage)
            eventBusProcessor = ShardingEventBusProcessor(vertx, currentNodeId, ownerScope, treeManager)
            statisticsCollector = StatisticsCollector(ownerScope, treeManager, currentNodeId)
            eventBusProcessor.registerRemoteHandlers()
            statisticsCollector.start()
            clusterEventListener.start(ownerScope, ::handleNodeJoined, ::handleNodeLeft)
            // Sample after registration so a concurrent join cannot fall between the two operations.
            refreshTopology()

            withContext(NonCancellable) {
                for (cacheName in listOf(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME, IgniteOwnedSessionStorage.HEADER_CACHE_NAME)) {
                    subscriptionListeners += awaitBlockingUnordered {
                        Application.storageManager.registerAsyncListener(cacheName, SubscriptionCacheEventHandler(treeManager::reconcileClient))
                    }
                }
            }
            currentCoroutineContext().ensureActive()

            // Main must await initial shard recovery before opening ingress.
            treeManager.restoreInitialSubscriptions()
            currentCoroutineContext().ensureActive()
            logger.info("Initial subscription rebalance completed for node: $currentNodeId")
            setupEventBusConsumers()
            diagnosticTimerId = vertx.setPeriodic(2000L) {
                if (!stopping) {
                    val snap = DistributionStats.snapshot()
                    if (snap != "shardDispatch=0 eventBusSend=0 ownerDispatch=0 subscriberFound=0 finalDispatch=0 localPublish=0 mqttPublishDone=0") {
                        logger.debug("DIST-STATS node=$currentNodeId $snap")
                    }
                }
            }

            subscribeHandler = SubscribeShardingHandler(vertx, shardKeyGenerator, consistentHasher).also {
                Application.handlerRegistry.register(MessageType.SUBSCRIBE, it, HandlerPosition.LAST)
            }
            unsubscribeHandler = UnsubscribeShardingHandler(vertx, shardKeyGenerator, consistentHasher).also {
                Application.handlerRegistry.register(MessageType.UNSUBSCRIBE, it, HandlerPosition.LAST)
            }
            logger.info("SubscriptionShardingVerticle started successfully")
        } catch (failure: Throwable) {
            val cleanup = runCatching { stop() }.exceptionOrNull()
            if (cleanup != null) {
                throw IllegalStateException("Subscription sharding startup and rollback failed", failure).apply {
                    addSuppressed(cleanup)
                }
            }
            throw failure
        }
    }

    override suspend fun stop() {
        stopping = true
        withContext(NonCancellable) {
            stopMutex.withLock {
                val failures = mutableListOf<Throwable>()
                Application.isSharding = false
                diagnosticTimerId?.let { vertx.cancelTimer(it) }
                diagnosticTimerId = null
                subscribeHandler?.let { handler ->
                    runCatching { Application.handlerRegistry.unregister(MessageType.SUBSCRIBE, handler) }
                        .onFailure { failures.add(it) }
                }
                subscribeHandler = null
                unsubscribeHandler?.let { handler ->
                    runCatching { Application.handlerRegistry.unregister(MessageType.UNSUBSCRIBE, handler) }
                        .onFailure { failures.add(it) }
                }
                unsubscribeHandler = null
                if (::ownerJob.isInitialized) ownerJob.cancel()
                consumers.forEach { consumer ->
                    runCatching { consumer.unregister().coAwait() }.onFailure { failures.add(it) }
                }
                consumers.clear()
                if (::eventBusProcessor.isInitialized) {
                    runCatching { eventBusProcessor.stop() }.onFailure { failures.add(it) }
                }
                if (::clusterEventListener.isInitialized) {
                    runCatching { clusterEventListener.stop() }.onFailure { failures.add(it) }
                }
                subscriptionListeners.forEach { listener ->
                    runCatching { awaitBlockingUnordered(waitForCapacity = true) { listener.close() } }.onFailure { failures.add(it) }
                }
                subscriptionListeners.clear()
                if (::statisticsCollector.isInitialized) {
                    runCatching { statisticsCollector.stop() }.onFailure { failures.add(it) }
                }
                if (::ownerJob.isInitialized) ownerJob.cancelAndJoin()
                if (::treeManager.isInitialized) treeManager.clear()
                if (failures.isNotEmpty()) {
                    throw IllegalStateException("Failed to stop subscription sharding", failures.first()).apply {
                        failures.drop(1).forEach { addSuppressed(it) }
                    }
                }
            }
        }
        logger.info("SubscriptionShardingVerticle stopped successfully")
    }

    private fun createClusterEventListener(): ClusterEventListener {
        val clusterType = resolveClusterType(
            config,
            Application.config.vertx.cluster.clusterManager
        )

        return when (clusterType) {
            "ignite" -> IgniteClusterEventListener(vertx)
            else -> throw IllegalArgumentException("Unsupported cluster type: $clusterType")
        }
    }

    /**
     * 处理节点加入事件
     */
    private suspend fun handleNodeJoined(node: ClusterNodeIdentity) {
        if (stopping) return
        val nodeId = node.nodeId
        logger.info("Node joined: $nodeId")

        try {
            refreshTopology()
            if (rebalanceTopology()) logger.info("Successfully handled node join: $nodeId")
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.error("Error handling node join: $nodeId", e)
        }
    }

    /**
     * 处理节点离开事件
     */
    private suspend fun handleNodeLeft(node: ClusterNodeIdentity) {
        if (stopping) return
        val nodeId = node.nodeId
        logger.info("Node left: $nodeId")

        try {
            refreshTopology(departed = node)
            if (rebalanceTopology()) logger.info("Successfully handled node leave: $nodeId")
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.error("Error handling node leave: $nodeId", e)
        }
    }

    private fun refreshTopology(departed: ClusterNodeIdentity? = null) {
        val boots = clusterEventListener.getClusterNodeBoots()
        treeManager.updateTopology(boots?.keys ?: clusterEventListener.getClusterNodes(), boots, departed)
    }

    private suspend fun rebalanceTopology(): Boolean {
        val rebuilt = treeManager.rebalance()
        if (!rebuilt && treeManager.readyRouting() == null && topologyRetry?.isActive != true) {
            topologyRetry = ownerScope.launch {
                while (treeManager.readyRouting() == null) {
                    delay(TOPOLOGY_RETRY_DELAY_MS)
                    if (treeManager.readyRouting() == null) treeManager.rebalance()
                }
            }
        }
        return rebuilt
    }

    private suspend fun setupEventBusConsumers() {
        // Consuming the message distribution requests from the local
        val localAddress = EventBusAddress.distributeMessageAddr("local")
        consumers += vertx.eventBus().coConsumer<TransmissiblePublishMessage>(localAddress, ownerJob) { message ->
            if (stopping) message.fail(503, "Subscription sharding is stopping")
            else {
                val response = distributeToShardingNode(message.body(), message.requiresAcceptance())
                if (message.replyAddress() != null) message.reply(response.toJsonObject())
            }
        }

        // Consuming the message distribution requests from the remote
        val shardingAddress = EventBusAddress.routeMessageAddr(currentNodeId)
        consumers += vertx.eventBus().coConsumer<TransmissiblePublishMessage>(shardingAddress, ownerJob) { message ->
            if (stopping) message.fail(503, "Subscription sharding is stopping")
            else {
                DistributionStats.recordRouteReceived()
                val routing = treeManager.readyRouting()
                if (routing == null || !message.hasRoutingFingerprint(routing.fingerprint)) {
                    replyDistribution(message, false)
                    return@coConsumer
                }
                val publication = message.body()
                val topic = publication.actualTopic ?: publication.message.topicName()
                val ownsShard = shardKeyGenerator.generatePotentialShardKeys(topic).any {
                    routing.getNode(it) == currentNodeId
                }
                val matches = if (ownsShard) distributeToRemoteNodes(publication, message.requiresAcceptance(), routing) else null
                replyDistribution(message, matches != null, routing.fingerprint,
                    matches?.persistent.orEmpty(), matches?.online.orEmpty())
            }
        }

        // Consuming the received remote targeted message
        val receiveAddress = EventBusAddress.distributeMessageAddr(currentNodeId)
        consumers += vertx.eventBus().coConsumer<TransmissiblePublishMessage>(receiveAddress, ownerJob) { message ->
            if (stopping) message.fail(503, "Subscription sharding is stopping")
            else {
                DistributionStats.recordFinalReceived()
                val requireCurrentOwners = message.headers().contains(REQUIRE_CURRENT_OWNERS_HEADER, "true", false)
                replyDistribution(message, distributeToLocalClients(message.body(), requireCurrentOwners))
            }
        }
        consumers.forEach { it.completion().coAwait() }
    }

    private fun replyDistribution(message: Message<TransmissiblePublishMessage>, accepted: Boolean,
        fingerprint: String? = null, persistentMatches: Map<SessionIdentity, List<String>> = emptyMap(),
        onlineMatches: List<SessionOwner> = emptyList()) {
        if (message.replyAddress() == null) return
        val data = if (persistentMatches.isEmpty() && onlineMatches.isEmpty()) null else JsonObject().apply {
            if (persistentMatches.isNotEmpty()) {
                put("persistentMatches", JsonArray(persistentMatches.map { (identity, filters) ->
                    JsonObject().put("clientId", identity.clientId).put("sessionId", identity.sessionId)
                        .put("filters", JsonArray(filters))
                }))
            }
            if (onlineMatches.isNotEmpty()) {
                put("onlineMatches", JsonArray(onlineMatches.map(SessionOwnerJson::encode)))
            }
        }
        val response = if (accepted) EventBusResponse.success(data) else DISTRIBUTION_REJECTED
        if (accepted && fingerprint != null) {
            message.reply(response.toJsonObject(), DeliveryOptions().addHeader(SHARD_ROUTING_FINGERPRINT_HEADER, fingerprint))
        } else {
            message.reply(response.toJsonObject())
        }
    }

    private fun Message<*>.hasRoutingFingerprint(expected: String): Boolean =
        headers().getAll(SHARD_ROUTING_FINGERPRINT_HEADER).singleOrNull() == expected

    private fun Message<TransmissiblePublishMessage>.requiresAcceptance(): Boolean =
        body().durablePublication != null || body().publicationId != null ||
            (replyAddress() != null && body().message.qosLevel() == MqttQoS.AT_LEAST_ONCE)

    private suspend fun requestPublicationAcceptance(address: String, publication: TransmissiblePublishMessage,
        timeoutMs: Long, fingerprint: String? = null): EventBusResponse? {
        val options = DeliveryOptions().setSendTimeout(timeoutMs)
        fingerprint?.let { options.addHeader(SHARD_ROUTING_FINGERPRINT_HEADER, it) }
        val response = vertx.eventBus().request<JsonObject>(address, publication, options).coAwait()
        return response.parseResponse().takeIf {
            it.success && (fingerprint == null || response.hasRoutingFingerprint(fingerprint))
        }
    }

    private suspend fun distributeToShardingNode(wrapMessage: TransmissiblePublishMessage,
        awaitAcceptance: Boolean): EventBusResponse {
        val routing = treeManager.readyRouting() ?: return DISTRIBUTION_REJECTED
        DistributionStats.recordShardDispatch()
        val topic = wrapMessage.actualTopic?: wrapMessage.message.topicName()
        val messageId = wrapMessage.message.messageId()
        val publisherId = wrapMessage.clientId

        try {
            val targetNodeIds = resolveResponsibleNodes(
                topic = topic,
                shardKeyGenerator = shardKeyGenerator,
                nodeResolver = routing::getNode
            )

            if (targetNodeIds.isEmpty()) {
                logger.warn("Client: $publisherId - No sharding owner nodes found for topic: $topic")
                return DISTRIBUTION_REJECTED
            }
            if (awaitAcceptance && wrapMessage.durablePublication != null) {
                return distributeDurablePublication(wrapMessage, topic, targetNodeIds, routing)
            }

            DistributionStats.recordTargetCount(targetNodeIds.size)
            if (!awaitAcceptance) {
                targetNodeIds.forEach { targetNodeId ->
                    DistributionStats.recordRouteTarget(targetNodeId)
                    if (targetNodeId == currentNodeId) distributeToRemoteNodes(wrapMessage, false, routing)
                    else {
                        DistributionStats.recordSend(targetNodeId)
                        vertx.eventBus().send(EventBusAddress.routeMessageAddr(targetNodeId), wrapMessage,
                            DeliveryOptions().addHeader(SHARD_ROUTING_FINGERPRINT_HEADER, routing.fingerprint))
                    }
                }
                return DISTRIBUTION_ACCEPTED
            }
            val ownerTimeoutMs = if (wrapMessage.publicationId == null) SHARD_OWNER_TIMEOUT_MS
                else DURABLE_ACCEPTANCE_TIMEOUT_MS
            val matches = coroutineScope {
                targetNodeIds.map { targetNodeId ->
                    async {
                        DistributionStats.recordRouteTarget(targetNodeId)
                        if (targetNodeId == currentNodeId) {
                            distributeToRemoteNodes(wrapMessage, true, routing)
                        } else {
                            DistributionStats.recordSend(targetNodeId)
                            requestPublicationAcceptance(EventBusAddress.routeMessageAddr(targetNodeId), wrapMessage,
                                ownerTimeoutMs, routing.fingerprint)?.let(::decodeOwnerMatches)
                        }
                    }
                }.awaitAll()
            }
            if (matches.any { it == null } || treeManager.readyRouting() !== routing) return DISTRIBUTION_REJECTED

            val persistent = mutableMapOf<SessionIdentity, MutableSet<String>>()
            for (match in matches.filterNotNull()) {
                for ((session, filters) in match.persistent) {
                    persistent.getOrPut(session) { linkedSetOf() }.addAll(filters)
                }
            }
            val accepted = acceptPersistentMatches(wrapMessage, topic, persistent, routing)
            return if (accepted && treeManager.readyRouting() === routing) DISTRIBUTION_ACCEPTED else DISTRIBUTION_REJECTED
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.error("Client: $publisherId - Failed to distribute message: $messageId to sharding nodes", e)
            return when (e) {
                is ReplyException -> EventBusResponse.fromReplyException(e)
                is SessionOutboundCapacityExceededException -> DISTRIBUTION_REJECTED
                else -> EventBusResponse.failure(EventBusResponse.INTERNAL_ERROR,
                    e.message ?: "Cluster distribution failed", retryable = true)
            }
        }
    }

    private fun decodeOwnerMatches(response: EventBusResponse): ShardOwnerMatches {
        val persistentRows = response.data?.getJsonArray("persistentMatches")
        val persistent = if (persistentRows == null) emptyMap() else (0 until persistentRows.size()).associate { index ->
            val row = persistentRows.getJsonObject(index)
            val identity = SessionIdentity(requireNotNull(row.getString("clientId")), requireNotNull(row.getString("sessionId")))
            val filters = row.getJsonArray("filters")
            identity to (0 until filters.size()).map(filters::getString)
        }
        val onlineValue = response.data?.getValue("onlineMatches")
        val online = when (onlineValue) {
            is JsonArray -> (0 until onlineValue.size()).map { index ->
                val row = onlineValue.getJsonObject(index)
                SessionOwnerJson.decode(row.getJsonObject("owner") ?: row)
            }
            is JsonObject -> onlineValue.map.values.map { row ->
                val json = row as? JsonObject ?: throw IllegalArgumentException("Invalid online match owner")
                SessionOwnerJson.decode(json.getJsonObject("owner") ?: json)
            }
            null -> emptyList()
            else -> throw IllegalArgumentException("Invalid online match payload")
        }
        return ShardOwnerMatches(online, persistent)
    }

    private suspend fun distributeDurablePublication(
        wrapMessage: TransmissiblePublishMessage,
        topic: String,
        targetNodeIds: Set<String>,
        routing: ShardingTreeManager.Routing
    ): EventBusResponse {
        val ownerMatches = coroutineScope {
            targetNodeIds.map { targetNodeId ->
                async {
                    DistributionStats.recordRouteTarget(targetNodeId)
                    if (targetNodeId == currentNodeId) {
                        queryLocalDurableMatches(topic, routing)
                    } else {
                        DistributionStats.recordSend(targetNodeId)
                        requestPublicationAcceptance(EventBusAddress.routeMessageAddr(targetNodeId), wrapMessage,
                            DURABLE_ACCEPTANCE_TIMEOUT_MS, routing.fingerprint)?.let(::decodeOwnerMatches)
                    }
                }
            }.awaitAll()
        }
        if (ownerMatches.any { it == null } || treeManager.readyRouting() !== routing) return DISTRIBUTION_REJECTED

        val onlineByNode = LinkedHashMap<String, LinkedHashMap<String, SessionOwner>>()
        val onlineByClient = HashMap<String, SessionOwner>()
        val persistent = LinkedHashMap<SessionIdentity, MutableSet<String>>()
        for (match in ownerMatches.filterNotNull()) {
            for (owner in match.online) {
                if (owner.nodeId !in routing.ring.nodes || !routing.includes(owner)) return DISTRIBUTION_REJECTED
                val previous = onlineByClient.putIfAbsent(owner.clientId, owner)
                if (previous != null) {
                    if (previous != owner) return DISTRIBUTION_REJECTED
                    continue
                }
                onlineByNode.getOrPut(owner.nodeId) { LinkedHashMap() }[owner.clientId] = owner
            }
            for ((session, filters) in match.persistent) {
                persistent.getOrPut(session) { linkedSetOf() }.addAll(filters)
            }
        }
        val onlineIdentities = onlineByNode.values.flatMapTo(HashSet()) { owners ->
            owners.values.map { SessionIdentity(it.clientId, it.sessionId) }
        }
        val offline = persistent.keys.filter { it !in onlineIdentities }
        val targetsByNode = LinkedHashMap<String, DurableNodeTargets>()
        onlineByNode.forEach { (node, owners) ->
            targetsByNode.getOrPut(node) { DurableNodeTargets() }.owners.putAll(owners)
        }
        if (offline.isNotEmpty()) {
            targetsByNode.getOrPut(currentNodeId) { DurableNodeTargets() }.persistentTargets.addAll(offline)
        }
        if (targetsByNode.isEmpty()) return DISTRIBUTION_ACCEPTED

        val accepted = coroutineScope {
            targetsByNode.map { (node, targets) ->
                async {
                    val owners = targets.owners.takeIf { it.isNotEmpty() }
                    val envelope = wrapMessage.copy(
                        targetNodeId = node,
                        subscriberIds = owners?.keys,
                        subscriberOwners = owners,
                        persistentTargets = targets.persistentTargets.takeIf { it.isNotEmpty() }
                    )
                    vertx.eventBus().requestFinalDelivery(EventBusAddress.distributeMessageAddr(node), envelope,
                        requireCurrentOwners = owners != null).success
                }
            }.awaitAll().all { it }
        }
        return if (accepted && treeManager.readyRouting() === routing) DISTRIBUTION_ACCEPTED else DISTRIBUTION_REJECTED
    }

    private fun queryLocalDurableMatches(topic: String, routing: ShardingTreeManager.Routing): ShardOwnerMatches? {
        if (treeManager.readyRouting() !== routing) return null
        val matches = treeManager.findQos1Matches(topic)
        val online = matches.online.values.flatMap { it.values }
        DistributionStats.recordSubscriberFound(online.size)
        return ShardOwnerMatches(online, matches.persistent).takeIf { treeManager.readyRouting() === routing }
    }

    private suspend fun acceptPersistentMatches(publication: TransmissiblePublishMessage, topic: String,
        matches: Map<SessionIdentity, Set<String>>, routing: ShardingTreeManager.Routing): Boolean {
        if (matches.isEmpty()) return true
        val storage = Application.storageManager.ownedSessionStorage
        val message = JsonPublishMessage.from(publication.message).copy(topicName = topic)
        val expiresAt = publication.message.expiresAtMillis(publication.timestamp)
        val liveTargets = mutableMapOf<String, MutableMap<String, SessionOwner>>()
        for ((session, filters) in matches) {
            if (treeManager.readyRouting() !== routing) return false
            val owner = awaitStorageOperation {
                storage.enqueueOfflineQos1(session, filters.toList(), publication.clientId, message, expiresAt)
            } ?: continue
            if (!routing.includes(owner) || owner.nodeId !in routing.ring.nodes) return false
            val previous = liveTargets.getOrPut(owner.nodeId) { mutableMapOf() }.put(owner.clientId, owner)
            if (previous != null && previous != owner) return false
        }
        if (treeManager.readyRouting() !== routing) return false
        return coroutineScope {
            liveTargets.map { (node, owners) ->
                async {
                    vertx.eventBus().requestFinalDelivery(EventBusAddress.distributeMessageAddr(node),
                        publication.copy(targetNodeId = node, subscriberIds = owners.keys, subscriberOwners = owners),
                        requireCurrentOwners = true).success
                }
            }.awaitAll().all { it }
        }
    }

    /** Return the shard's matches after accepting immediate live deliveries for ordinary traffic. */
    private suspend fun distributeToRemoteNodes(wrapMessage: TransmissiblePublishMessage,
        awaitAcceptance: Boolean, routing: ShardingTreeManager.Routing): ShardOwnerMatches? {
        if (treeManager.readyRouting() !== routing) return null
        DistributionStats.recordOwnerDispatch()
        val topic = wrapMessage.actualTopic?: wrapMessage.message.topicName()
        val messageId = wrapMessage.message.messageId()
        val publisherId = wrapMessage.clientId

        try {
            if (wrapMessage.durablePublication != null) {
                val matches = treeManager.findQos1Matches(topic)
                val online = matches.online.values.flatMap { it.values }
                DistributionStats.recordSubscriberFound(online.size + matches.persistent.size)
                return ShardOwnerMatches(online, matches.persistent).takeIf { treeManager.readyRouting() === routing }
            }
            val matches = if (awaitAcceptance && wrapMessage.publicationId == null &&
                wrapMessage.message.qosLevel() == MqttQoS.AT_LEAST_ONCE) treeManager.findQos1Matches(topic) else null
            val persistent = matches?.persistent.orEmpty()
            val subscribers = matches?.online?.mapValues { (_, owners) ->
                owners.filterValues { SessionIdentity(it.clientId, it.sessionId) !in persistent }
            }?.filterValues { it.isNotEmpty() } ?: treeManager.findSubscriberOwners(topic)
            DistributionStats.recordSubscriberFound(subscribers.values.sumOf { it.size })
            if (subscribers.isNotEmpty()) {
                // 每条跨节点消息都会走到这里：使用参数化占位符，
                // 避免在 DEBUG 未开启时仍为每条消息拼接字符串与 joinToString。
                logger.debug("Client: {} - Distributing message (id:{}, topic: {}) to nodes: ({})",
                    publisherId, messageId, topic, subscribers.keys)

                if (!awaitAcceptance) {
                    subscribers.forEach { (targetNodeId, subscriberOwners) ->
                        vertx.eventBus().send(EventBusAddress.distributeMessageAddr(targetNodeId),
                            wrapMessage.copy(targetNodeId = targetNodeId, subscriberIds = subscriberOwners.keys,
                                subscriberOwners = subscriberOwners))
                    }
                    return ShardOwnerMatches(persistent = persistent.takeIf { treeManager.readyRouting() === routing }.orEmpty())
                }
                // Acceptance must include every final subscriber node.
                val accepted = coroutineScope {
                    subscribers.map { (targetNodeId, subscriberOwners) ->
                        async {
                            val tmpMessage = wrapMessage.copy(targetNodeId = targetNodeId,
                                subscriberIds = subscriberOwners.keys, subscriberOwners = subscriberOwners)
                            val address = EventBusAddress.distributeMessageAddr(targetNodeId)
                            if (wrapMessage.publicationId == null) {
                                vertx.eventBus().requestFinalDelivery(address, tmpMessage).success
                            } else {
                                requestPublicationAcceptance(address, tmpMessage, DURABLE_ACCEPTANCE_TIMEOUT_MS) != null
                            }
                        }
                    }.awaitAll().all { it }
                }
                if (!accepted) return null
            }
            return if (treeManager.readyRouting() === routing) ShardOwnerMatches(persistent = persistent) else null
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.error("Failed to distribute message: $messageId to remote nodes", e)
            return null
        }
    }

    private suspend fun distributeToLocalClients(wrapMessage: TransmissiblePublishMessage,
        requireCurrentOwners: Boolean): Boolean {
        if (wrapMessage.targetNodeId != currentNodeId) return false
        DistributionStats.recordFinalDispatch()
        val messageId = wrapMessage.message.messageId()
        val subscriberIds = wrapMessage.subscriberIds
        val actualTopic = wrapMessage.actualTopic ?: wrapMessage.message.topicName()

        logger.debug("Received message from remote node: {} (message: {}, topic: {}) to local clients: ({})",
            wrapMessage.nodeId, messageId, wrapMessage.actualTopic, subscriberIds)

        try {
            wrapMessage.durablePublication?.let { publication ->
                Application.clientManager.acceptDurablePublicationLocally(
                    Application.subTreeManager, publication,
                    Application.storageManager.ownedSessionStorage,
                    currentNodeId, "shard:$currentNodeId",
                    subscriberOwners = wrapMessage.subscriberOwners,
                    persistentTargets = wrapMessage.persistentTargets.orEmpty()
                )
                return true
            }
            if (!subscriberIds.isNullOrEmpty()) {
                Application.clientManager.distributeRemoteMessageToLocalClients(
                    wrapMessage.clientId, actualTopic, wrapMessage.message, subscriberIds, wrapMessage.subscriberOwners,
                    expiresAtMillis = wrapMessage.message.expiresAtMillis(wrapMessage.timestamp),
                    messageKey = if (wrapMessage.publicationId == null) buildMessageKey(wrapMessage) else null,
                    requireCurrentOwners = requireCurrentOwners
                )
            }
            return true
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.error("Failed to distribute remote message to local clients (message: $messageId, node: ${wrapMessage.nodeId})", e)
            return false
        }
    }

}

private data class ShardOwnerMatches(
    val online: List<SessionOwner> = emptyList(),
    val persistent: Map<SessionIdentity, List<String>> = emptyMap()
)

private class DurableNodeTargets {
    val owners = LinkedHashMap<String, SessionOwner>()
    val persistentTargets = ArrayList<SessionIdentity>()
}

private const val DURABLE_ACCEPTANCE_TIMEOUT_MS = 2_000L
private const val TOPOLOGY_RETRY_DELAY_MS = 1_000L
private const val SHARD_ROUTING_FINGERPRINT_HEADER = "taiyi-shard-routing-fingerprint"
private val DISTRIBUTION_ACCEPTED = EventBusResponse.success()
private val DISTRIBUTION_REJECTED = EventBusResponse.failure(
    EventBusResponse.FORWARD_FAILED, "One or more sharding targets rejected the publication", retryable = true)

internal fun resolveClusterType(config: io.vertx.core.json.JsonObject, fallbackClusterManager: String): String {
    return config.getString("clusterType", fallbackClusterManager).lowercase()
}

internal fun resolveVirtualNodeCount(config: io.vertx.core.json.JsonObject, fallbackVirtualNodeCount: Int): Int {
    return config.getJsonObject("sharding")?.getInteger("virtualNodeCount") ?: fallbackVirtualNodeCount
}

internal fun resolveResponsibleNodes(
    topic: String,
    shardKeyGenerator: ShardingKeyGenerator,
    nodeResolver: (String) -> String?
): Set<String> {
    return shardKeyGenerator.generatePotentialShardKeys(topic).mapNotNull(nodeResolver).toSet()
}

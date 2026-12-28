package com.wind.taiyi.verticles.remote

import com.wind.taiyi.Application
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.buildMessageKey
import com.wind.taiyi.codec.expiresAtMillis
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.storage.ignite.IgniteOwnedSessionStorage
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.verticles.sharding.ClusterEventListener
import com.wind.taiyi.verticles.sharding.ClusterNodeIdentity
import com.wind.taiyi.verticles.sharding.ignite.IgniteClusterEventListener
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.CoroutineEventBusSupport
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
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
import java.util.concurrent.atomic.AtomicBoolean

class RemoteDistributionVerticle(
    private val clusterEventListenerOverride: ClusterEventListener? = null
) : CoroutineVerticle(), CoroutineEventBusSupport {
    companion object {
        private val PING_MQTT_MESSAGE = MqttPublishMessageImpl(
            -1, MqttQoS.AT_MOST_ONCE, false, false,
            "__ping__", Buffer.buffer(""), MqttProperties.NO_PROPERTIES
        )
        private val PING_MESSAGE = TransmissiblePublishMessage(
            targetNodeId = "ping",
            subscriberIds = emptySet(),
            clientId = "",
            nodeId = Application.nodeId,
            actualTopic = "__ping__",
            timestamp = System.currentTimeMillis(),
            message = PING_MQTT_MESSAGE
        )
    }
    private val logger = LoggerFactory.getLogger(RemoteDistributionVerticle::class.java)
    private val clusterTreeManager = ClusterTreeManager()
    private val storageManager = Application.storageManager
    private lateinit var clusterEventListener: ClusterEventListener
    private lateinit var ownerJob: Job
    private lateinit var ownerScope: CoroutineScope
    private val consumers = mutableListOf<MessageConsumer<TransmissiblePublishMessage>>()
    private val subscriptionListeners = mutableListOf<AutoCloseable>()
    private val stopMutex = Mutex()
    @Volatile private var stopping = false

    override suspend fun start() {
        logger.info("Starting RemoteDistributionVerticle...")
        ownerJob = SupervisorJob(coroutineContext[Job])
        ownerScope = CoroutineScope(coroutineContext + ownerJob)
        try {
            clusterEventListener = clusterEventListenerOverride ?: IgniteClusterEventListener(vertx)
            clusterEventListener.start(
                coroutineScope = ownerScope,
                onNodeJoined = ::handleNodeJoined,
                onNodeLeft = ::handleNodeLeft
            )

            setupEventBusConsumers()
            withContext(NonCancellable) {
                for (cacheName in listOf(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME, IgniteOwnedSessionStorage.HEADER_CACHE_NAME)) {
                    subscriptionListeners += awaitBlockingUnordered {
                        storageManager.registerAsyncListener(cacheName, SubscriptionCacheEventHandler(clusterTreeManager))
                    }
                }
            }
            currentCoroutineContext().ensureActive()

            // Main must not open ingress until the initial remote subscriptions are restored.
            clusterTreeManager.rebuildTopicTree()
            currentCoroutineContext().ensureActive()
            ownerScope.launch { warmUpAllClusterConnections() }

            logger.info("RemoteDistributionVerticle started successfully")
        } catch (failure: Throwable) {
            val cleanup = runCatching { stop() }.exceptionOrNull()
            if (cleanup != null) {
                throw IllegalStateException("Remote distribution startup and rollback failed", failure).apply {
                    addSuppressed(cleanup)
                }
            }
            throw failure
        }
    }

    override suspend fun stop() {
        logger.info("Stopping RemoteDistributionVerticle...")
        stopping = true
        withContext(NonCancellable) {
            stopMutex.withLock {
                val failures = mutableListOf<Throwable>()
                consumers.forEach { consumer ->
                    runCatching { consumer.unregister().coAwait() }.onFailure { failures.add(it) }
                }
                consumers.clear()
                if (::clusterEventListener.isInitialized) {
                    runCatching { clusterEventListener.stop() }.onFailure { failures.add(it) }
                }
                subscriptionListeners.forEach { listener ->
                    runCatching { awaitBlockingUnordered(waitForCapacity = true) { listener.close() } }.onFailure { failures.add(it) }
                }
                subscriptionListeners.clear()
                if (::ownerJob.isInitialized) ownerJob.cancelAndJoin()
                clusterTreeManager.clear()
                if (failures.isNotEmpty()) {
                    throw IllegalStateException("Failed to stop remote distribution", failures.first()).apply {
                        failures.drop(1).forEach { addSuppressed(it) }
                    }
                }
            }
        }
        logger.info("RemoteDistributionVerticle stopped successfully")
    }

    private suspend fun setupEventBusConsumers() {
        // Consuming the message distribution requests from the local
        val localSendAddress = EventBusAddress.distributeMessageAddr("local")
        logger.debug("Registering EventBus consumer for local message distribution: $localSendAddress")
        consumers += vertx.eventBus().coConsumer<TransmissiblePublishMessage>(localSendAddress, ownerJob) { message ->
            if (stopping) message.fail(503, "Remote distribution is stopping")
            else if (distributeToRemoteNodes(message.body())) message.reply(EventBusResponse.success().toJsonObject())
            else message.reply(EventBusResponse.failure(EventBusResponse.FORWARD_FAILED,
                "One or more remote targets rejected the publication", retryable = true).toJsonObject())
        }

        // Consuming the received remote targeted message
        val remoteReceiveAddress = EventBusAddress.distributeMessageAddr(Application.nodeId)
        logger.debug("Registering EventBus consumer for remote message distribution: $remoteReceiveAddress")
        consumers += vertx.eventBus().coConsumer<TransmissiblePublishMessage>(remoteReceiveAddress, ownerJob) { message ->
            if (stopping) message.fail(503, "Remote distribution is stopping")
            else {
                if (distributeToLocalClients(message.body())) message.reply(EventBusResponse.success().toJsonObject())
                else message.reply(EventBusResponse.failure(EventBusResponse.FORWARD_FAILED,
                    "Local subscriber delivery failed", retryable = true).toJsonObject())
            }
        }
        consumers.forEach { it.completion().coAwait() }
    }

    private suspend fun handleNodeJoined(node: ClusterNodeIdentity) {
        if (stopping) return
        val nodeId = node.nodeId
        logger.info("Cluster node joined: $nodeId, scheduling subscription tree refresh + connection warm-up")
        val maxRetries = 3
        val retryDelayMs = 1000L
        repeat(maxRetries) { attempt ->
            runCatching {
                // 存储访问已在 ClusterTreeManager 内部卸载到 worker 线程
                clusterTreeManager.refreshTree()
                if (nodeId != Application.nodeId) {
                    warmUpEventBusConnection(nodeId)
                }
                return
            }.onFailure { e ->
                if (e is CancellationException) throw e
                if (isTopologyChangeError(e) && attempt < maxRetries - 1) {
                    logger.warn("Topology change during node join handling for $nodeId, retrying (${attempt + 1}/$maxRetries)...")
                    delay(retryDelayMs)
                } else {
                    logger.error("Error handling node join: $nodeId", e)
                    return
                }
            }
        }
    }

    private fun isTopologyChangeError(e: Throwable): Boolean {
        var current: Throwable? = e
        while (current != null) {
            if (current.javaClass.name.contains("ClusterTopologyException") ||
                current.message?.contains("Topology was changed") == true) {
                return true
            }
            current = current.cause
        }
        return false
    }

    private suspend fun warmUpEventBusConnection(targetNodeId: String, maxRetries: Int = 5, initialDelayMs: Long = 500) {
        val pingAddress = EventBusAddress.distributeMessageAddr(targetNodeId)
        repeat(maxRetries) { attempt ->
            val delayMs = minOf(initialDelayMs * (1L shl attempt), 8000L)
            if (attempt > 0) {
                logger.debug("Retrying warm-up ping to $targetNodeId (attempt ${attempt + 1}/$maxRetries) after ${delayMs}ms delay")
                delay(delayMs)
            }
            runCatching {
                val options = DeliveryOptions().setSendTimeout(3000)
                vertx.eventBus()
                    .request<io.vertx.core.json.JsonObject>(pingAddress, PING_MESSAGE, options)
                    .coAwait()
                logger.info("Connection warm-up ping to $targetNodeId succeeded (attempt ${attempt + 1}/$maxRetries)")
                return
            }.onFailure { e ->
                if (e is CancellationException) throw e
                logger.debug("Connection warm-up ping to $targetNodeId failed (attempt ${attempt + 1}/$maxRetries): ${e.message}")
            }
        }
        logger.debug("Connection warm-up ping to $targetNodeId failed after $maxRetries attempts (non-critical, message delivery will retry at runtime)")
    }

    private fun warmUpAllClusterConnections() {
        val clusterNodes = clusterEventListener.getClusterNodes()
        val targetNodes = clusterNodes.filter { it != Application.nodeId }
        if (targetNodes.isEmpty()) {
            logger.debug("No other cluster nodes to warm up EventBus connections with")
            return
        }
        logger.info("Warming up EventBus connections to cluster nodes: $targetNodes")
        for (targetNodeId in targetNodes) {
            ownerScope.launch {
                warmUpEventBusConnection(targetNodeId)
            }
        }
    }

    private suspend fun handleNodeLeft(node: ClusterNodeIdentity) {
        if (stopping) return
        val nodeId = node.nodeId
        logger.info("Cluster node left: $nodeId, removing subscriptions")
        try {
            clusterTreeManager.removeSubscriptionsByNode(nodeId, node.bootId)
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.error("Error handling node leave: $nodeId", e)
        }
    }

    private suspend fun distributeToRemoteNodes(wrapMessage: TransmissiblePublishMessage): Boolean {
        val topic = wrapMessage.actualTopic?: wrapMessage.message.topicName()
        val messageId = wrapMessage.message.messageId()
        val failed = AtomicBoolean(false)

        try {
            val subscribers = clusterTreeManager.findSubscriberOwners(topic)
            // 每条跨节点消息都会走到这里：降为 DEBUG 并使用参数化占位符，
            // 避免在正常路径上为每条消息拼接字符串（subscribers 的 toString 尤其昂贵）。
            logger.debug("Distributing message to remote nodes for topic '{}': subscribers={}", topic, subscribers)
            if (subscribers.isNotEmpty()) {
                val clusterNodes = clusterEventListener.getClusterNodes()

                coroutineScope {
                    for ((targetNodeId, subscriberOwners) in subscribers) {
                        if (targetNodeId !in clusterNodes) {
                            logger.warn("Skipping offline node: $targetNodeId for topic: $topic")
                            failed.set(true)
                            continue
                        }
                        launch {
                            try {
                                val tmpMessage = wrapMessage.copy(targetNodeId = targetNodeId,
                                    subscriberIds = subscriberOwners.keys, subscriberOwners = subscriberOwners)
                                val response = vertx.eventBus()
                                    .requestFinalDelivery(EventBusAddress.distributeMessageAddr(targetNodeId), tmpMessage)
                                if (!response.success) {
                                    failed.set(true)
                                    logger.warn("Message delivery to $targetNodeId failed: ${response.error?.reason}")
                                }
                            } catch (e: Exception) {
                                if (e is CancellationException) throw e
                                failed.set(true)
                                logger.warn("Failed to deliver message to node $targetNodeId: ${e.message}")
                            }
                        }
                    }
                }
            }
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            failed.set(true)
            logger.warn("Failed to distribute message: $messageId to remote nodes: ${e.message}")
        }
        return !failed.get()
    }

    private suspend fun distributeToLocalClients(wrapMessage: TransmissiblePublishMessage): Boolean {
        if (wrapMessage.targetNodeId != Application.nodeId) return true
        val messageId = wrapMessage.message.messageId()
        val subscriberIds = wrapMessage.subscriberIds
        val actualTopic = wrapMessage.actualTopic ?: wrapMessage.message.topicName()

        val msgId = if (messageId == -1) "N/A" else messageId.toString()
        logger.debug("Received from remote node: ${wrapMessage.nodeId} - Publish message: $msgId (topic: $actualTopic, subscribers: ${subscriberIds?.size ?: 0})")

        try {
            val publication = wrapMessage.durablePublication
            if (publication != null) {
                Application.clientManager.acceptPublicationLocally(Application.subTreeManager, publication,
                    Application.storageManager.ownedSessionStorage, Application.nodeId)
            } else if (subscriberIds != null && subscriberIds.isNotEmpty()) {
                Application.clientManager.distributeRemoteMessageToLocalClients(
                    publisherId = wrapMessage.clientId,
                    actualTopic = actualTopic,
                    message = wrapMessage.message,
                    subscriberIds = subscriberIds,
                    subscriberOwners = wrapMessage.subscriberOwners,
                    expiresAtMillis = wrapMessage.message.expiresAtMillis(wrapMessage.timestamp),
                    messageKey = if (wrapMessage.publicationId == null) buildMessageKey(wrapMessage) else null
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

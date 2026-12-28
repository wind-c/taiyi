package com.wind.taiyi.verticles.transport

import com.wind.taiyi.Application
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.expiresAtMillis
import com.wind.taiyi.codec.parseResponse
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.InboundQos2ReceiveItem
import com.wind.taiyi.storage.InboundQos2State
import com.wind.taiyi.storage.PublicationCapacityExceededException
import com.wind.taiyi.utils.TopicMatcher
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.ClientEvent
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerChain
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import com.wind.taiyi.verticles.remote.INGRESS_DISTRIBUTION_TIMEOUT_MS
import com.wind.taiyi.verticles.remote.SHARDED_INGRESS_DISTRIBUTION_TIMEOUT_MS
import com.wind.taiyi.verticles.transport.handler.publish.PublishAuthHandler
import com.wind.taiyi.verticles.transport.handler.publish.PublishQosHandler
import com.wind.taiyi.verticles.transport.handler.publish.PublishRetainedHandler
import com.wind.taiyi.verticles.transport.handler.publish.PublishTopicHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeAckHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeAuthHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeChainContext
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeQuotaHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeRetainedHandler
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeSaveHandler
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UNSUBSCRIBE_REASON_CODES
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UnsubscribeAckHandler
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UnsubscribeAuthHandler
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UnsubscribeRemoveHandler
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.EventBus
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import io.vertx.mqtt.messages.codes.MqttPubCompReasonCode
import io.vertx.mqtt.messages.codes.MqttPubRecReasonCode
import io.vertx.mqtt.messages.codes.MqttUnsubAckReasonCode
import com.wind.taiyi.verticles.ruleengine.RuleEngineEventPublisher
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.awaitStorageOperation
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.cancellation.CancellationException

class MqttMessageProcessor(
  val vertx: Vertx,
  val clientManager: ClientManager,
  val authManager: AuthManager,
  val storageManager: StorageManager,
  val mqttConfig: MqttServerConfig,
  val coroutineScope: CoroutineScope
) {

    // Logger
    private val logger = LoggerFactory.getLogger(MqttMessageProcessor::class.java)

    // Shared per-Vertx bridge publisher: bounds in-flight rule events across all MQTT connections.
    private val publisherLifecycleLock = Any()
    private val ruleEnginePublisher = sharedRuleEnginePublisher(vertx.eventBus())
    private var cleared = false
    private var clearCompletion: Future<Void>? = null

    // Subscription manager
    val subTreeManager = Application.subTreeManager

    // Will message delayer for mqtt5.0
    var willDelayer: WillMessageDelayer

    init {
        // Initialize Will Delayer
        willDelayer = WillMessageDelayer(
            vertx = vertx,
            coroutineScope = coroutineScope,
            clientManager = clientManager,
            remoteDistributor = { clientId, willMessage ->
                distributeMessageRemotely(clientId, willMessage.topicName(), willMessage)
            }
        )
    }

    fun clear(): Future<Void> = synchronized(publisherLifecycleLock) {
        clearCompletion?.let { return@synchronized it }
        cleared = true
        willDelayer.clear()
        releaseRuleEnginePublisher(vertx.eventBus(), ruleEnginePublisher).also { clearCompletion = it }
    }

    private val publishTopicHandler = PublishTopicHandler()
    private val publishRetainedHandler = PublishRetainedHandler(storageManager)
    private val publishHandlerChain = HandlerChain<MqttPublishMessage>(
        MessageType.PUBLISH,
        mutableListOf(
            publishTopicHandler,
            PublishAuthHandler(authManager, mqttConfig),
            PublishQosHandler(this, publishRetainedHandler),
            publishRetainedHandler
        )
    )

    suspend fun handlePublish(client: MqttClient, message: MqttPublishMessage,
        receivedAtMillis: Long = System.currentTimeMillis()) = client.sessionMutationMutex.withLock {
        com.wind.taiyi.verticles.sharding.DistributionStats.recordPublishReceived()
        val start = System.nanoTime()
        Application.metricsCollector?.incrementMessagesReceived()
        // 热路径日志：必须降级为 DEBUG。原实现每条消息输出一行 INFO，
        // 在 10 万 msg/s 量级下日志 I/O 本身即成为吞吐瓶颈。
        // 同时避免字符串模板在日志未启用时仍被无条件求值。
        if (logger.isDebugEnabled) {
            val msgId = if (message.messageId() == -1) "N/A" else message.messageId().toString()
            logger.debug("Client: ${client.clientId} - Publish message: $msgId (topic: ${message.topicName()}, QoS: ${message.qosLevel()}) - Completed")
        }
        val context = ChainContext(client, message)
        context.setAttribute("receivedAtMillis", receivedAtMillis)
        try {
            if (message.qosLevel() == MqttQoS.EXACTLY_ONCE) {
                val existing = awaitStorageOperation {
                    storageManager.ownedSessionStorage.getInboundQos2Receipt(
                        requireNotNull(client.sessionOwner), message.messageId())
                }
                if (existing?.state == InboundQos2State.WAITING) {
                    // Already accepted exchanges do not repeat authentication or extension admission.
                    publishTopicHandler.handle(context) {
                        client.endpoint.publishReceived(message.messageId())
                        client.refreshLastAccessTime()
                        context.defer()
                    }
                    return@withLock
                }
                val version = Application.handlerRegistry.getVersion(MessageType.PUBLISH)
                Application.handlerRegistry.requireDurablePublishCompatible()
                context.setAttribute("durablePublishRegistryVersion", version)
            }
            publishHandlerChain.execute(context)
            if (message.qosLevel() == MqttQoS.EXACTLY_ONCE) {
                if (context.isTerminated() || context.isDeferred()) {
                    if (context.getAttribute<Boolean>("publishRejectionAcknowledged") != true) client.closeEndpoint()
                } else {
                    check(context.getAttribute<Boolean>("inboundQos2Ready") == true) { "QoS 2 admission did not complete" }
                    val accepted = receiveInboundQos2(context,
                        requireNotNull(context.getAttribute<String>("actualTopic")))
                    if (accepted) context.defer() else context.terminate()
                }
            }
            if (!context.isTerminated() && !context.isDeferred()) {
                publishRuleEngineEvent(client, message, context.getAttribute<String>("actualTopic") ?: message.topicName())
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Client: ${client.clientId} - Failed to handle publish message: ${message.messageId()}, topic: ${message.topicName()}", e)
            if (message.qosLevel() == MqttQoS.EXACTLY_ONCE) client.closeEndpoint()
        } finally {
            val durationMicros = (System.nanoTime() - start) / 1_000
            Application.metricsCollector?.recordMessageProcessingTime(durationMicros)
        }
    }

    /** Coalesce adjacent non-duplicate QoS 2 PUBLISH frames into a single owned Ignite transaction. */
    suspend fun handleQos2PublishBatch(client: MqttClient, events: List<ClientEvent.Publish>) {
        if (events.size <= 1 || mqttConfig.checkAuthorization || Application.handlerRegistry.hasPublishExtensions()) {
            for (event in events) handlePublish(client, event.message, event.receivedAtMillis)
            return
        }
        val allFastEligible = events.all { event ->
            val msg = event.message
            val topic = msg.topicName()
            msg.qosLevel() == MqttQoS.EXACTLY_ONCE && !msg.isDup &&
                !topic.isNullOrEmpty() && TopicMatcher.isValidTopicName(topic)
        }
        if (!allFastEligible) {
            for (event in events) handlePublish(client, event.message, event.receivedAtMillis)
            return
        }
        var fallbackNeeded = false
        val start = System.nanoTime()
        client.sessionMutationMutex.withLock {
            if (Application.handlerRegistry.hasPublishExtensions()) {
                fallbackNeeded = true
                return@withLock
            }
            try {
                client.inboundQos2Mutex.withLock {
                    val owner = requireNotNull(client.sessionOwner)
                    val items = events.map { event ->
                        val msg = event.message
                        val topic = requireNotNull(msg.topicName())
                        InboundQos2ReceiveItem(
                            packetId = msg.messageId(),
                            publication = JsonPublishMessage.from(msg).copy(topicName = topic),
                            extensions = PublicationExtensions.EMPTY,
                            receivedAtMillis = event.receivedAtMillis
                        )
                    }
                    awaitStorageOperation {
                        storageManager.ownedSessionStorage.receiveInboundQos2Batch(owner, items)
                    }
                    events.forEach { event ->
                        com.wind.taiyi.verticles.sharding.DistributionStats.recordPublishReceived()
                        Application.metricsCollector?.incrementMessagesReceived()
                        client.endpoint.publishReceived(event.message.messageId())
                    }
                    client.refreshLastAccessTime()
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // Fall back to per-message handling so capacity exhaustion or invalid properties
                // affect only the offending packet rather than the whole batch.
                fallbackNeeded = true
            } finally {
                if (!fallbackNeeded) {
                    val durationMicros = (System.nanoTime() - start) / 1_000
                    Application.metricsCollector?.recordMessageProcessingTime(durationMicros)
                }
            }
        }
        if (fallbackNeeded) {
            for (event in events) handlePublish(client, event.message, event.receivedAtMillis)
        }
    }

    // Retained preflight precedes mutation; its wrapper sends only after Save and Ack succeed.
    private val subscribeHandlerChain = HandlerChain<MqttSubscribeMessage>(
        MessageType.SUBSCRIBE,
        mutableListOf(
            SubscribeQuotaHandler(mqttConfig),
            SubscribeAuthHandler(authManager, mqttConfig),
            SubscribeRetainedHandler(storageManager),
            SubscribeSaveHandler(subTreeManager, storageManager),
            SubscribeAckHandler(vertx)
        )
    )

    suspend fun handleSubscribe(client: MqttClient, message: MqttSubscribeMessage) = client.sessionMutationMutex.withLock {
        if (client.subscriptionAckExceedsPeerLimit(message.topicSubscriptions().size)) {
            client.closeEndpoint()
            return@withLock
        }
        val start = System.nanoTime()
        val context = SubscribeChainContext(client, message)
        try {
            subscribeHandlerChain.execute(context)

            if (!context.isTerminated() && !context.isDeferred()) {
                publishRuleEngineSubscribeEvent(client, context.validSubscriptions)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Client: ${client.clientId} - Failed to handle subscribe message: ${message.messageId()}", e)
        } finally {
            val durationMicros = (System.nanoTime() - start) / 1_000
            Application.metricsCollector?.recordMessageProcessingTime(durationMicros)
        }
    }

    // Unsubscribe handler chain: assembled in the order of "Authentication → Remove → Ack"
    private val unsubscribeHandlerChain = HandlerChain<MqttUnsubscribeMessage>(
        MessageType.UNSUBSCRIBE,
        mutableListOf(
            UnsubscribeAuthHandler(authManager, mqttConfig),
            UnsubscribeRemoveHandler(subTreeManager, storageManager),
            UnsubscribeAckHandler(vertx)
        )
    )

    suspend fun handleUnsubscribe(client: MqttClient, message: MqttUnsubscribeMessage) = client.sessionMutationMutex.withLock {
        if (client.subscriptionAckExceedsPeerLimit(message.topics().size)) {
            client.closeEndpoint()
            return@withLock
        }
        val start = System.nanoTime()
        try {
            val context = ChainContext(client, message)
            unsubscribeHandlerChain.execute(context)
            if (!context.isTerminated() && !context.isDeferred() && RuleFactory.ruleCount > 0) {
                val reasons = context.getAttribute<List<MqttUnsubAckReasonCode>>(UNSUBSCRIBE_REASON_CODES).orEmpty()
                message.topics().filterIndexed { index, _ -> reasons.getOrNull(index) == MqttUnsubAckReasonCode.SUCCESS }
                    .distinct()
                    .forEach { topicFilter -> publishClientRuleEvent(client, "session.unsubscribed", topicFilter) }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Client: ${client.clientId} - Failed to handle unsubscribe message: ${message.messageId()}", e)
        } finally {
            val durationMicros = (System.nanoTime() - start) / 1_000
            Application.metricsCollector?.recordMessageProcessingTime(durationMicros)
        }
    }

    /**
     * 处理 QoS 1 PUBACK 消息 （服务端→客户端Subscriber的 QoS 1 流程）
     * 客户端Subscriber收到服务端消息后，回复 PUBACK 给服务端，表示确认收到
     */
    suspend fun handlePubAck(client: MqttClient, messageId: Int) =
        handleOutboundAcknowledgements(client, listOf(ClientEvent.PubAck(messageId)))

    /**
     * 处理 QoS 2 PUBREL 消息 （客户端Publisher→服务端的 QoS 2 流程）
     * 客户端Publisher发送 PUBLISH（QoS 2）→ 服务端收到后存储消息，回复 PUBREC 报文给Publisher
     * 客户端Publisher收到 PUBREC 后，发送 PUBREL（确认 “服务端可处理消息”）
     * 服务端收到 PUBREL 后，原子提交待投递记录，再回复 PUBCOMP 给 Publisher
     */
    private suspend fun receiveInboundQos2(context: ChainContext<MqttPublishMessage>, actualTopic: String): Boolean {
        val client = requireNotNull(context.client)
        val message = context.message
        return try {
            client.inboundQos2Mutex.withLock {
                val owner = requireNotNull(client.sessionOwner)
                val publication = JsonPublishMessage.from(message).copy(topicName = actualTopic)
                val extensions = Application.handlerRegistry.freezePublishExtensions(context,
                    requireNotNull(context.getAttribute<Long>("durablePublishRegistryVersion")))
                awaitStorageOperation {
                    storageManager.ownedSessionStorage.receiveInboundQos2(
                        owner, message.messageId(), publication, extensions,
                        requireNotNull(context.getAttribute<Long>("receivedAtMillis")))
                }
                client.endpoint.publishReceived(message.messageId())
                true
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (e is PublicationCapacityExceededException) {
                logger.debug("Client: {} - QoS 2 publication capacity exhausted: {}", client.clientId, message.messageId())
            } else {
                logger.error("Client: {} - Failed to receive QoS 2 message: {}", client.clientId, message.messageId(), e)
            }
            if (client.protocolVersion == 5) {
                val reason = if (e is PublicationCapacityExceededException) MqttPubRecReasonCode.QUOTA_EXCEEDED
                    else MqttPubRecReasonCode.UNSPECIFIED_ERROR
                client.endpoint.publishReceived(message.messageId(), reason, null)
            } else {
                client.closeEndpoint()
            }
            false
        }
    }

    suspend fun handlePubRel(client: MqttClient, messageId: Int) = client.sessionMutationMutex.withLock {
        try {
            client.inboundQos2Mutex.withLock inbound@ {
                val owner = requireNotNull(client.sessionOwner)
                val accepted = awaitStorageOperation {
                    storageManager.ownedSessionStorage.releaseInboundQos2(owner, messageId)
                }
                if (accepted == null) {
                    if (client.protocolVersion == 5) {
                        client.endpoint.publishComplete(messageId, MqttPubCompReasonCode.PACKET_IDENTIFIER_NOT_FOUND, null)
                    } else {
                        client.endpoint.publishComplete(messageId)
                    }
                    return@inbound
                }
                // Wake maintenance after the receipt and work commit, even if PUBCOMP is lost.
                vertx.eventBus().send(EventBusAddress.MQTT_PUBLICATION_WAKE, client.clientId,
                    DeliveryOptions().setLocalOnly(true))
                client.endpoint.publishComplete(messageId)
                client.refreshLastAccessTime()
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Client: ${client.clientId} - Failed to handle PUBREL", e)
            client.closeEndpoint()
        }
    }

    /** Coalesce adjacent inbound QoS 2 PUBREL frames into a single owned Ignite transaction. */
    suspend fun handlePubRels(client: MqttClient, messageIds: List<Int>) {
        if (messageIds.size <= 1) {
            messageIds.forEach { handlePubRel(client, it) }
            return
        }
        client.sessionMutationMutex.withLock {
            try {
                client.inboundQos2Mutex.withLock {
                    val owner = requireNotNull(client.sessionOwner)
                    val results = awaitStorageOperation {
                        storageManager.ownedSessionStorage.releaseInboundQos2Batch(owner, messageIds)
                    }
                    val anyAccepted = results.any { it != null }
                    if (anyAccepted) {
                        // Wake maintenance after the batch commits, before PUBCOMP replies go out.
                        vertx.eventBus().send(
                            EventBusAddress.MQTT_PUBLICATION_WAKE, client.clientId,
                            DeliveryOptions().setLocalOnly(true)
                        )
                    }
                    for (i in messageIds.indices) {
                        val messageId = messageIds[i]
                        if (results[i] == null) {
                            if (client.protocolVersion == 5) {
                                client.endpoint.publishComplete(messageId, MqttPubCompReasonCode.PACKET_IDENTIFIER_NOT_FOUND, null)
                            } else {
                                client.endpoint.publishComplete(messageId)
                            }
                        } else {
                            client.endpoint.publishComplete(messageId)
                        }
                    }
                    if (anyAccepted) client.refreshLastAccessTime()
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Client: ${client.clientId} - Failed to handle PUBREL batch", e)
                client.closeEndpoint()
            }
        }
    }

    /**
     * 处理 QoS 2 PUBREC 消息 （服务端→客户端Subscriber的 QoS 2 流程）
     * 客户端Subscriber接收到服务端发送的消息后，回复 PUBREC 报文给服务端
     * 客户端Subscriber发送 PUBREC 表示已接收服务端下发的 QoS 2 消息，服务端需回复 PUBREL
     */
    suspend fun handlePubRec(client: MqttClient, messageId: Int, reasonCode: Int = 0) =
        handleOutboundAcknowledgements(client, listOf(ClientEvent.PubRec(messageId, reasonCode)))

    /**
     * 处理 QoS 2 PUBCOMP 消息 （服务端→客户端Subscriber的 QoS 2 流程）
     * 客户端Subscriber收到服务端 PUBREL 报文后，回复 PUBCOMP 给服务端，表示最终确认
     */
    suspend fun handlePubComp(client: MqttClient, messageId: Int) =
        handleOutboundAcknowledgements(client, listOf(ClientEvent.PubComp(messageId)))

    /** Share lock scheduling and coalesce contiguous same-operation ACKs into batched owned transactions. */
    suspend fun handleOutboundAcknowledgements(client: MqttClient, events: List<ClientEvent>) {
        val callerJob = currentCoroutineContext().job
        var current: ClientEvent? = null
        client.sessionMutationMutex.withLock {
            try {
                client.withOutboundState {
                    if (events.size <= 1) {
                        events.forEach { event ->
                            callerJob.ensureActive()
                            current = event
                            handleOutboundAcknowledgementLocked(client, event)
                        }
                    } else {
                        val removeIds = ArrayList<Int>(events.size)
                        val releaseRecords = ArrayList<Pair<com.wind.taiyi.common.InflightMessage, Boolean>>(events.size)

                        suspend fun flushRemovals() {
                            if (removeIds.isEmpty()) return
                            callerJob.ensureActive()
                            val ids = removeIds.toList()
                            removeIds.clear()
                            if (client.persistentSession) {
                                val owner = requireNotNull(client.sessionOwner)
                                awaitStorageOperation {
                                    if (ids.size == 1) {
                                        storageManager.ownedSessionStorage.removeInflight(owner, InflightDirection.OUTBOUND, ids[0])
                                    } else {
                                        storageManager.ownedSessionStorage.removeInflightBatch(owner, InflightDirection.OUTBOUND, ids)
                                    }
                                }
                            }
                            ids.forEach { client.completeOutboundAcknowledgement(it) }
                        }

                        suspend fun flushReleases() {
                            if (releaseRecords.isEmpty()) return
                            callerJob.ensureActive()
                            val batch = releaseRecords.toList()
                            releaseRecords.clear()
                            if (client.persistentSession) {
                                val owner = requireNotNull(client.sessionOwner)
                                val messages = batch.map { it.first }
                                awaitStorageOperation {
                                    if (messages.size == 1) {
                                        storageManager.ownedSessionStorage.saveInflight(owner, InflightDirection.OUTBOUND, messages[0])
                                    } else {
                                        storageManager.ownedSessionStorage.saveInflightBatch(owner, InflightDirection.OUTBOUND, messages)
                                    }
                                }
                            }
                            batch.forEach { (released, firstPubRec) ->
                                client.addInflightMessage(released)
                                client.queueOutboundRelease(released.messageId, firstPubRec = firstPubRec)
                            }
                        }

                        var refreshed = false
                        for (event in events) {
                            current = event
                            when (event) {
                                is ClientEvent.PubAck -> {
                                    flushReleases()
                                    val pending = client.getInflightMessage(event.messageId)
                                    if (pending?.effectiveQos == MqttQoS.AT_LEAST_ONCE && client.canAcknowledgeOutbound(event.messageId)) {
                                        removeIds.add(event.messageId)
                                    }
                                    refreshed = true
                                }
                                is ClientEvent.PubRec -> {
                                    val pending = client.getInflightMessage(event.messageId) ?: continue
                                    if (pending.effectiveQos != MqttQoS.EXACTLY_ONCE) continue
                                    if (!client.canAcknowledgeOutbound(event.messageId)) continue
                                    if (event.reasonCode >= 0x80) {
                                        if (pending.status != InflightStatus.WAITING_FOR_PUBREC && pending.status != InflightStatus.PENDING) continue
                                        flushReleases()
                                        removeIds.add(event.messageId)
                                    } else {
                                        flushRemovals()
                                        val released = pending.copy(status = InflightStatus.WAITING_FOR_PUBCOMP)
                                        releaseRecords.add(released to (pending.status != InflightStatus.WAITING_FOR_PUBCOMP))
                                    }
                                }
                                is ClientEvent.PubComp -> {
                                    flushReleases()
                                    val pending = client.getInflightMessage(event.messageId)
                                    if (pending?.status == InflightStatus.WAITING_FOR_PUBCOMP) {
                                        removeIds.add(event.messageId)
                                    }
                                    refreshed = true
                                }
                                else -> error("Expected an outbound acknowledgement")
                            }
                        }
                        flushRemovals()
                        flushReleases()
                        if (refreshed) client.refreshLastAccessTime()
                    }
                    client.drainPendingOutbound(callerJob)
                }
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (failure: Exception) {
                client.sealOutboundAdmission()
                runCatching { client.closeEndpoint() }.onFailure {
                    if (it !== failure) failure.addSuppressed(it)
                }
                logger.error("Client: {} - Failed to handle outbound acknowledgement {}", client.clientId, current, failure)
                throw failure
            }
        }
    }

    private suspend fun handleOutboundAcknowledgementLocked(client: MqttClient, event: ClientEvent) {
        when (event) {
            is ClientEvent.PubAck -> {
                val pending = client.getInflightMessage(event.messageId)
                if (pending?.effectiveQos == MqttQoS.AT_LEAST_ONCE && client.canAcknowledgeOutbound(event.messageId)) {
                    if (client.persistentSession) {
                        awaitStorageOperation {
                            storageManager.ownedSessionStorage.removeInflight(requireNotNull(client.sessionOwner), InflightDirection.OUTBOUND, event.messageId)
                        }
                    }
                    client.completeOutboundAcknowledgement(event.messageId)
                }
                client.refreshLastAccessTime()
            }
            is ClientEvent.PubRec -> {
                val pending = client.getInflightMessage(event.messageId) ?: return
                if (pending.effectiveQos != MqttQoS.EXACTLY_ONCE) return
                if (!client.canAcknowledgeOutbound(event.messageId)) return
                if (event.reasonCode >= 0x80) {
                    if (pending.status != InflightStatus.WAITING_FOR_PUBREC && pending.status != InflightStatus.PENDING) return
                    if (client.persistentSession) {
                        awaitStorageOperation {
                            storageManager.ownedSessionStorage.removeInflight(requireNotNull(client.sessionOwner), InflightDirection.OUTBOUND, event.messageId)
                        }
                    }
                    client.completeOutboundAcknowledgement(event.messageId)
                    return
                }
                val released = pending.copy(status = InflightStatus.WAITING_FOR_PUBCOMP)
                if (client.persistentSession) {
                    awaitStorageOperation {
                        storageManager.ownedSessionStorage.saveInflight(requireNotNull(client.sessionOwner), InflightDirection.OUTBOUND, released)
                    }
                }
                client.addInflightMessage(released)
                // Decoded ACKs still commit in FIFO order after the transport closes.
                // The persisted PUBREL state is replayed by the next connection.
                client.queueOutboundRelease(event.messageId,
                    firstPubRec = pending.status != InflightStatus.WAITING_FOR_PUBCOMP)
            }
            is ClientEvent.PubComp -> {
                val pending = client.getInflightMessage(event.messageId)
                if (pending?.status == InflightStatus.WAITING_FOR_PUBCOMP) {
                    if (client.persistentSession) {
                        awaitStorageOperation {
                            storageManager.ownedSessionStorage.removeInflight(requireNotNull(client.sessionOwner), InflightDirection.OUTBOUND, event.messageId)
                        }
                    }
                    client.completeOutboundAcknowledgement(event.messageId)
                }
                client.refreshLastAccessTime()
            }
            else -> error("Expected an outbound acknowledgement")
        }
    }

    suspend fun handleDisconnect(client: MqttClient, reason: String?) {
        client.markGracefulDisconnect()
        processClientTermination(client, reason?: "Disconnected by client")
    }

    internal fun handleClientConnected(client: MqttClient) {
        publishClientRuleEvent(client, "client.connected")
    }

    suspend fun handleClientClose(client: MqttClient) {
        // Ungraceful disconnection, due to network issues, client crashes, etc.
        processClientTermination(client, "Connection closed")
    }

    /**
     * Handle client connection termination (common logic for both active disconnect and passive close)
     */
    private suspend fun processClientTermination(client: MqttClient, reason: String) {
        client.terminateOnce {
            client.sealOutboundAdmission()
            var failure: Throwable? = null
            fun recordFailure(problem: Throwable) {
                val previous = failure
                if (previous == null) failure = problem else if (previous !== problem) previous.addSuppressed(problem)
            }
            try {
                client.sessionMutationMutex.withLock {
                    client.inboundQos2Mutex.withLock {
                        val owner = client.sessionOwner
                        try {
                            client.sealAndDrainOutbound()
                        } finally {
                            // All entered SUB/UNSUB operations have finished under this
                            // lock. Retire only this connection's filters, retaining its
                            // durable session and any replacement's newer owner routes.
                            if (owner != null) client.getSubscriptions().forEach {
                                subTreeManager.unsubscribe(owner, it.topicName())
                            }
                        }
                        if (owner != null) {
                            awaitBlockingUnordered(waitForCapacity = true) {
                                // Every outbound mutation commits before its runtime update.
                                // A failed response can leave runtime stale, so preserve storage.
                                storageManager.ownedSessionStorage.disconnect(owner,
                                    cause = client.terminationCause,
                                    expiryIntervalSeconds = client.finalSessionExpiryIntervalSeconds)
                            }
                        }
                    }
                }
            } catch (problem: Throwable) {
                recordFailure(problem)
            }
            try {
                client.closeEndpoint()
                val closedAt = client.awaitTransportClosed()
                // A failed drain or disconnect must never masquerade as a completed handoff.
                if (failure == null) {
                    client.sessionOwner?.let { owner ->
                        awaitBlockingUnordered(waitForCapacity = true) {
                            storageManager.ownedSessionStorage.completeDisconnection(owner, closedAt)
                        }
                    }
                }
            } catch (problem: Throwable) {
                recordFailure(problem)
            }
            if (failure == null) {
                if (clientManager.getClient(client.clientId) === client) {
                    authManager.clearPublishAclCache(client.clientId)
                    publishClientRuleEvent(client, "client.disconnected")
                }
                clientManager.removeClient(client)
                logger.debug("Client: {} - Disconnected (reason: {})", client.clientId, reason)
            } else {
                // Keep the runtime available to retry finalization; store fences
                // remain authoritative even if a replacement displaced the local map entry.
                logger.error("Client: {} - Failed to finalize owned session", client.clientId, failure)
                throw requireNotNull(failure)
            }
        }
    }

    /**
     * Distribute message to local clients and remote distribution verticle
     */
    suspend fun distributeMessage(clientId: String, actualTopic: String, message: MqttPublishMessage,
        receivedAtMillis: Long = System.currentTimeMillis()) {
        com.wind.taiyi.verticles.sharding.DistributionStats.recordDistributeEntered()
        // In sharding mode the shard owners also route to subscribers on this node.
        if (!Application.isCluster || !Application.isSharding) {
            clientManager.acceptMessageLocally(subTreeManager, clientId, actualTopic, message,
                expiresAtMillis = message.expiresAtMillis(receivedAtMillis))
        }
        Application.metricsCollector?.incrementMessagesPublished()
        // Send to remote distribution verticle
        if (Application.isCluster) {
            if (message.qosLevel() == MqttQoS.AT_LEAST_ONCE) {
                val timeout = if (Application.isSharding) SHARDED_INGRESS_DISTRIBUTION_TIMEOUT_MS
                    else INGRESS_DISTRIBUTION_TIMEOUT_MS
                val response = try {
                    vertx.eventBus().request<JsonObject>(
                        EventBusAddress.distributeMessageAddr("local"),
                        clusterPublication(clientId, actualTopic, message, receivedAtMillis),
                        DeliveryOptions().setLocalOnly(true).setSendTimeout(timeout)
                    ).coAwait().parseResponse()
                } catch (failure: CancellationException) {
                    throw failure
                } catch (failure: Exception) {
                    val code = (failure as? ReplyException)?.let { EventBusResponse.fromReplyException(it).error?.code }
                    Application.metricsCollector?.incrementClusterQos1DistributionFailure(code)
                    throw failure
                }
                if (!response.success) {
                    Application.metricsCollector?.incrementClusterQos1DistributionFailure(response.error?.code)
                    error(response.error?.reason ?: "Cluster publication was not accepted")
                }
            } else {
                distributeMessageRemotely(clientId, actualTopic, message, receivedAtMillis)
            }
        }
    }

    /**
     * Distribute message to RemoteDistributionVerticle for cluster distribution
     */
    private fun distributeMessageRemotely(publisherId: String, actualTopic: String, message: MqttPublishMessage,
        receivedAtMillis: Long = System.currentTimeMillis()) {
        val publication = clusterPublication(publisherId, actualTopic, message, receivedAtMillis)
        try {
            vertx.eventBus().send(
              EventBusAddress.distributeMessageAddr("local"),
              publication,
              DeliveryOptions().setLocalOnly(true)  // Local verticle processes distribution based on the cluster mode.
            )
            logger.debug("Publisher: {} - Distributed message: {} topic: {} to remote distribution verticle",
                publisherId, message.messageId(), actualTopic)
        } catch (e: Exception) {
            logger.error("Publisher: $publisherId - Failed to distribute message: ${message.messageId()} to remote distribution verticle", e)
        }
    }

    private fun clusterPublication(publisherId: String, actualTopic: String, message: MqttPublishMessage,
        receivedAtMillis: Long) = TransmissiblePublishMessage(
        clientId = publisherId,
        nodeId = Application.nodeId,
        actualTopic = actualTopic,
        timestamp = receivedAtMillis,
        message = message as MqttPublishMessageImpl,
        sequence = TransmissiblePublishMessage.nextSequence()
    )

    /**
     * Grant subscription QoS level
     */
    private fun grantSubscription(requestedQos: MqttQoS): MqttQoS {
        // Here, the granted QoS level can be determined based on server policies
        // Simple implementation: directly grant the requested QoS level
        return when (requestedQos) {
            MqttQoS.AT_MOST_ONCE -> MqttQoS.AT_MOST_ONCE
            MqttQoS.AT_LEAST_ONCE -> MqttQoS.AT_LEAST_ONCE
            MqttQoS.EXACTLY_ONCE -> MqttQoS.EXACTLY_ONCE
            else -> MqttQoS.AT_MOST_ONCE // 默认QoS 0
        }
    }

    // ==================== Rule Engine Event Bridge ====================

    /**
     * Bridge MQTT publish event to rule engine via EventBus
     */
    private fun publishRuleEngineEvent(client: MqttClient, message: MqttPublishMessage, actualTopic: String) {
        // 零规则时无需桥接：可省去每条消息的 JsonObject 构造与 EventBus 投递开销。
        if (RuleFactory.ruleCount == 0) return
        try {
            val json = JsonObject()
                .put("eventType", "message.publish")
                .put("clientid", client.clientId)
                .put("topic", actualTopic)
                .put("qos", message.qosLevel().value())
                .put("retain", message.isRetain)
                // 保留原始字节；本地 EventBus 不使用 JSON 编码，二进制 payload 不会被 Base64/UTF-8 破坏
                .put("payload", message.payload().bytes)
                .put("node", Application.nodeId)
                .put("timestamp", System.currentTimeMillis())
            logger.debug("Publishing rule engine event: topic={}, client={}", actualTopic, client.clientId)
            publishRuleEvent(json)
        } catch (e: Exception) {
            logger.warn("Client: ${client.clientId} - Failed to bridge publish event to rule engine", e)
        }
    }

    /**
     * Bridge MQTT subscribe event to rule engine via EventBus
     */
    private fun publishRuleEngineSubscribeEvent(client: MqttClient, subscriptions: List<MqttTopicSubscription>) {
        if (RuleFactory.ruleCount == 0) return
        try {
            for (subscription in subscriptions) {
                val json = JsonObject()
                    .put("eventType", "session.subscribed")
                    .put("clientid", client.clientId)
                    .put("topic_filter", subscription.topicName())
                    .put("qos", subscription.qualityOfService().value())
                    .put("node", Application.nodeId)
                    .put("timestamp", System.currentTimeMillis())
                publishRuleEvent(json)
            }
        } catch (e: Exception) {
            logger.warn("Client: ${client.clientId} - Failed to bridge subscribe event to rule engine", e)
        }
    }

    private fun publishClientRuleEvent(client: MqttClient, eventType: String, topicFilter: String? = null) {
        if (RuleFactory.ruleCount == 0) return
        try {
            val json = JsonObject()
                .put("eventType", eventType)
                .put("clientid", client.clientId)
                .put("node", Application.nodeId)
                .put("timestamp", System.currentTimeMillis())
            if (topicFilter != null) json.put("topic_filter", topicFilter)
            publishRuleEvent(json)
        } catch (e: Exception) {
            logger.warn("Client: {} - Failed to bridge {} to rule engine", client.clientId, eventType, e)
        }
    }

    private fun publishRuleEvent(event: JsonObject) {
        synchronized(publisherLifecycleLock) {
            if (cleared) return
            ruleEnginePublisher.publisher.publish(event)
        }
    }

    private class SharedRuleEnginePublisher(val publisher: RuleEngineEventPublisher) {
        var owners = 1
        var closing = false
    }

    companion object {
        private val ruleEnginePublishers = ConcurrentHashMap<EventBus, SharedRuleEnginePublisher>()

        private fun sharedRuleEnginePublisher(eventBus: EventBus): SharedRuleEnginePublisher =
            requireNotNull(ruleEnginePublishers.compute(eventBus) { _, existing ->
                if (existing != null) {
                    check(!existing.closing) { "The previous rule event publisher is still draining" }
                    existing.owners++
                    existing
                } else {
                    SharedRuleEnginePublisher(RuleEngineEventPublisher(
                        eventBus = eventBus,
                        maxInFlight = Application.config.verticles.rules.maxInFlight,
                        metrics = Application.metricsCollector
                    ))
                }
            })

        private fun releaseRuleEnginePublisher(eventBus: EventBus, owned: SharedRuleEnginePublisher): Future<Void> {
            var lastOwner = false
            ruleEnginePublishers.computeIfPresent(eventBus) { _, current ->
                check(current === owned) { "Rule event publisher ownership changed before release" }
                current.owners--
                if (current.owners == 0) {
                    current.closing = true
                    lastOwner = true
                }
                current
            }
            if (!lastOwner) return Future.succeededFuture()

            // Keep the sealed entry until its requests drain: a replacement must
            // not bypass the shared in-flight bound while an old publisher lives.
            val completion = Promise.promise<Void>()
            owned.publisher.close().onComplete { result ->
                ruleEnginePublishers.remove(eventBus, owned)
                if (result.succeeded()) completion.tryComplete() else completion.tryFail(result.cause())
            }
            return completion.future()
        }
    }

}











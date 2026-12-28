package com.wind.taiyi.common

import com.wind.taiyi.utils.MqttPropertyWrapper
import com.wind.taiyi.utils.MqttPropertyWrapper.copy
import com.wind.taiyi.utils.MqttPropertyWrapper.getMaximumPacketSize
import com.wind.taiyi.utils.MqttPropertyWrapper.getSessionExpiryInterval
import com.wind.taiyi.utils.MqttPropertyWrapper.getSingleIntegerProp
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleIntegerProp
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleStringProp
import com.wind.taiyi.utils.MqttPropertyWrapper.setSubscriptionIdentifiers
import com.wind.taiyi.utils.MqttPropertyWrapper.withoutTopicAlias
import com.wind.taiyi.utils.RateLimiter
import com.wind.taiyi.utils.MetricsCollector
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.MqttWill
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.codes.MqttDisconnectReasonCode
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicBoolean
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.cancellation.CancellationException
import com.wind.taiyi.Application
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.storage.SessionWillSpec
import com.wind.taiyi.storage.SessionOutboundCapacityExceededException
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.PublicationDeliveryBatchItem
import com.wind.taiyi.storage.PublicationDeliveryIdentity
import com.wind.taiyi.storage.PublicationDeliveryResult
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.MqttPropertiesCodec
import com.wind.taiyi.codec.currentMessage
import com.wind.taiyi.codec.expiresAtMillis
import io.vertx.core.json.JsonObject
import com.wind.taiyi.codec.MqttPropertiesJson
import com.wind.taiyi.utils.awaitStorageOperation
import com.wind.taiyi.utils.BlockingTaskRejectedException
import io.vertx.kotlin.coroutines.coAwait

private const val OUTBOUND_ACKNOWLEDGEMENT_BATCH_SIZE = 256
private const val INBOUND_PUBREL_BATCH_SIZE = 256
private const val INBOUND_QOS2_PUBLISH_BATCH_SIZE = 128
private const val OUTBOUND_PERSIST_BATCH_SIZE = 256
private const val PUBLICATION_DELIVERY_COALESCE_BATCH_SIZE = 1024
private enum class OutboundSendState { RESERVED, QUEUED, REPLAY }

/**
 * 会话状态。
 *
 * 注意：这里的可变容器**会被多线程访问**，不能使用普通 HashMap：
 * - 写：连接自己的 event loop（SUBSCRIBE / UNSUBSCRIBE）
 * - 写：SessionMaintainVerticle 在会话恢复时 putAll（维护 verticle 线程）
 * - 读：分发路径按过滤器查询 QoS 与订阅标识（其他连接的 event loop）
 *
 * 普通 HashMap 在这种"一边写一边遍历"下会读到 null 元素甚至抛
 * ConcurrentModificationException（实测可稳定复现 NPE），且没有
 * happens-before 保证 —— 读线程可能长期看不到新写入的订阅。
 * ConcurrentHashMap 的读是无锁的（热路径不退化），迭代是弱一致的。
 */
data class ClientSession(
    var willMessage: MqttWill? = null,
    val subscriptions: MutableMap<String, MqttTopicSubscription> = ConcurrentHashMap(),
    // Iteration takes this map's monitor; packet identifiers do not encode wire order.
    val inflightMessages: MutableMap<Int, InflightMessage> = Collections.synchronizedMap(linkedMapOf()),
    val topicAlias: MutableMap<Int, String> = ConcurrentHashMap(),
    val subscriptionIds: MutableMap<String, Int> = ConcurrentHashMap(),
    val createdAt: Long = System.currentTimeMillis(),
    var lastAccessTime: Long = System.currentTimeMillis(),
    val expiryInterval: Int = TimeConstant.SESSION_EXPIRY_INTERVAL    // Session expiration time (default 24 hours)
) {
    fun clear() {
        inflightMessages.clear()
        subscriptions.clear()
        topicAlias.clear()
        subscriptionIds.clear()
        willMessage = null
    }
}

internal class SubscriberDisconnectedException(clientId: String) :
    IllegalStateException("Subscriber $clientId is disconnected")

class MqttClient(
    var endpoint: MqttEndpoint,
    val vertx: Vertx,
    val rateLimiter: RateLimiter,
    maxPendingWrites: Int = MqttDefaults.CLIENT_CHANNEL_CAPACITY,
    private val inboundFlowControl: MqttInboundFlowControl? = null
) {
    private val logger = LoggerFactory.getLogger(MqttClient::class.java)
    private val lifecycleLock = Any()
    private val endpointCloseLock = Any()
    private var resourcesClosed = false
    private val endpointClosed = AtomicBoolean(false)
    private val transportClosed = CompletableDeferred<Long>()
    private val readyForDelivery = CompletableDeferred<Boolean>()
    private var connectionMetricMarked = false
    private var connectionMetricCollector: MetricsCollector? = null
    private val gracefulDisconnect = AtomicBoolean(false)
    private val protocolDisconnectCause = AtomicReference<SessionTerminationCause?>()
    private val terminationStarted = AtomicBoolean(false)
    @Volatile private var terminationFinished = CompletableDeferred<Unit>()
    private var eventProcessorJob: Job? = null
    private var ownerEventHandler: (suspend (MqttClient, ClientEvent) -> Unit)? = null
    internal val inboundQos2Mutex = Mutex()
    internal val sessionMutationMutex = Mutex()
    private val outboundWriteMutex = Mutex()
    private val outboundAdmissionLock = Any()
    private val inboundPressureLock = Any()
    private var pendingClientEvents = 0
    private var inboundReadsPaused = false
    private val inboundHighWaterMark = minOf(256, MqttDefaults.CLIENT_CHANNEL_CAPACITY / 2)
    private val pendingOutboundWrites = linkedSetOf<CompletableDeferred<Unit>>()
    private val pendingOutboundPersists = ArrayDeque<PendingOutboundPersist>()
    private var outboundPersistDrainerJob: Job? = null
    private val pendingPublicationDeliveries = ArrayDeque<PendingPublicationDelivery>()
    private var publicationDeliveryDrainerJob: Job? = null
    private var retainedReplayJob: Job? = null
    private var retainedWriteSlot: CompletableDeferred<Unit>? = null
    private var retainedInflightProgress: CompletableDeferred<Unit>? = null
    private var retainedSubscriptionChange: CompletableDeferred<Unit>? = null
    // Only identifiers and connection state live here; payloads remain in the owned inflight records.
    // The admission lock also covers synchronous packet-id reservation before a writer starts.
    private val outboundSendStates = linkedMapOf<Int, OutboundSendState>()
    // A restored PUBREL is sent without consuming this connection's PUBLISH quota.
    private val sentOutboundPacketIds = hashMapOf<Int, Boolean>()
    private val outboundWriteFailure = AtomicReference<Exception?>()
    private val outboundWriteLimit = maxPendingWrites.coerceIn(1, MqttDefaults.CLIENT_CHANNEL_CAPACITY)
    private var outboundSealed = false
    val createdAt: Long = System.currentTimeMillis()
    val clientId: String = endpoint.clientIdentifier()
    val connectionId: String = UUID.randomUUID().toString()
    @Volatile var sessionOwner: SessionOwner? = null
        private set
    private var ownedSessionStorage: OwnedSessionStorage? = null
    val cleanSession = endpoint.isCleanSession
    var protocolVersion = endpoint.protocolVersion()
    // Send quota belongs to this network connection, never to the restored session.
    private val peerReceiveMaximum = if (protocolVersion == 5) {
        endpoint.connectProperties()?.getSingleIntegerProp(MqttPropertyWrapper.MqttPropType.RECEIVE_MAXIMUM) ?: 65535
    } else 65535
    private val peerMaximumPacketSize = if (protocolVersion == 5) {
        endpoint.connectProperties()?.getMaximumPacketSize()?.let(Integer::toUnsignedLong)
    } else null
    private var outboundSendQuota = peerReceiveMaximum
    val requestedSessionExpiryIntervalSeconds: Long = if (protocolVersion == 5) {
        endpoint.connectProperties()?.getSessionExpiryInterval()?.let(Integer::toUnsignedLong) ?: 0L
    } else if (cleanSession) 0L else 0xFFFFFFFFL
    /** A transient session ends with this connection, so its outbound state needs no durable recovery. */
    val persistentSession: Boolean get() = !(protocolVersion == 4 && cleanSession)
    val sessionWill = endpoint.will()?.takeIf { it.isWillFlag }?.let(SessionWillSpec::from)
    var finalSessionExpiryIntervalSeconds: Long? = null
        private set
    val session = ClientSession(
        willMessage = endpoint.will()?.takeIf { it.isWillFlag }
    )
    // Refresh count, each time a session is saved to the storage, it is reset to 0.
    val refreshCount = AtomicInteger(0)
    // 下行 messageId 生成器：按 MQTT 规范，messageId 只需在单条连接内唯一，
    // 因此使用每连接独立计数器 —— 避免全局 AtomicInteger 在高并发下的缓存行争用，
    // 也避免复用上游发布者的 id（那是发布者连接内的编号，复用到订阅端会与其他
    // 发布者的同号消息冲突，导致下行 inflight 记录互相覆盖、消息丢失）。
    private val messageIdGen = AtomicInteger(1)
    // Use Dispatchers.Default for background processing (avoids event loop blocking)
    lateinit var clientScope: CoroutineScope
    // Create bounded event channel (prevents memory overflow from message backlog)
    lateinit var eventChannel: Channel<ClientEvent>

    init {
        initScope()
        setWill(endpoint.will())
    }

    private fun initScope() {
        clientScope = CoroutineScope(SupervisorJob() + vertx.dispatcher())
        eventChannel = Channel(MqttDefaults.CLIENT_CHANNEL_CAPACITY, onUndeliveredElement = { completeClientEvent() })
    }

    private fun setWill(will: MqttWill?){
        if (will != null && will.isWillFlag) {
            session.willMessage = will
        }
    }

    fun isConnected(): Boolean = !endpointClosed.get() && endpoint.isConnected

    internal fun markReadyForDelivery() {
        readyForDelivery.complete(true)
    }

    internal suspend fun awaitReadyForDelivery(): Boolean = readyForDelivery.await()

    fun bindSessionOwner(owner: SessionOwner, storage: OwnedSessionStorage) {
        check(owner.clientId == clientId && owner.connectionId == connectionId) { "Session owner does not match this connection" }
        check(sessionOwner == null) { "Session ownership is already bound" }
        ownedSessionStorage = storage
        sessionOwner = owner
    }

    /** Install the complete replay order before this connection's owner becomes visible. */
    fun installRestoredOutbound(messages: List<InflightMessage>) = synchronized(outboundAdmissionLock) {
        synchronized(session.inflightMessages) {
            session.inflightMessages.clear()
            outboundSendStates.clear()
            messages.forEach { message ->
                session.inflightMessages[message.messageId] = message
                outboundSendStates[message.messageId] = if (message.status == InflightStatus.WAITING_FOR_FIRST_SEND) {
                    OutboundSendState.QUEUED
                } else OutboundSendState.REPLAY
            }
        }
    }

    /** Start one writer for the already installed replay queue after CONNACK. */
    fun resumePendingOutbound(): Future<Unit> = submitOutbound {
        drainPendingOutbound(clientScope.coroutineContext.job)
    }

    fun connectRequest(nodeId: String, nodeBootId: UUID) = SessionConnectRequest(
        clientId, nodeId, nodeBootId, connectionId, protocolVersion, cleanSession,
        requestedSessionExpiryIntervalSeconds, sessionWill
    )

    fun clearSession() {
        session.clear()
    }

    fun cancelScope() {
        closeResources()
    }

    /** Request closure once; returning does not confirm that the socket has closed. */
    fun closeEndpoint() {
        stopOutboundWrites()
        inboundFlowControl?.sealReading()
        if (endpointClosed.get()) return
        synchronized(endpointCloseLock) {
            if (endpointClosed.get()) return
            try {
                endpoint.close()
            } catch (failure: Exception) {
                // Vert.x may finish native cleanup before publishing the transport callback.
                // Only its exact already-closed rejection confirms a redundant request;
                // the caller must still await the separate transport acknowledgement.
                val alreadyClosed = failure is IllegalArgumentException &&
                    failure.message == "MQTT endpoint is closed" && !endpoint.isConnected
                if (!endpointClosed.get() && !alreadyClosed) throw failure
            }
            endpointClosed.set(true)
        }
    }

    fun markTransportClosed(closedAtMillis: Long = System.currentTimeMillis()) {
        stopOutboundWrites()
        inboundFlowControl?.sealReading()
        endpointClosed.set(true)
        transportClosed.complete(closedAtMillis)
        readyForDelivery.complete(false)
    }

    /** The first observed socket-close time, independent of final persistence completion. */
    suspend fun awaitTransportClosed(): Long = transportClosed.await()

    /** Release only connection-owned resources; session state is flushed before it is cleared. */
    fun closeResources() {
        synchronized(lifecycleLock) {
            if (resourcesClosed) return
            resourcesClosed = true
            readyForDelivery.complete(false)
            sealOutboundAdmission()
            inboundFlowControl?.sealReading()
            eventChannel.cancel()
            clientScope.cancel()
            releaseConnectionMetricLocked()
        }
    }

    /** Duplicate transport termination notifications share the same completion, including failure. */
    suspend fun terminateOnce(action: suspend () -> Unit) {
        withContext(NonCancellable) {
            val (attempt, execute) = synchronized(lifecycleLock) {
                if (terminationFinished.isCancelled) terminationFinished = CompletableDeferred()
                terminationFinished to terminationStarted.compareAndSet(false, true)
            }
            if (execute) {
                try {
                    action()
                    synchronized(lifecycleLock) { ownerEventHandler = null }
                    attempt.complete(Unit)
                } catch (failure: Throwable) {
                    synchronized(lifecycleLock) {
                        attempt.completeExceptionally(failure)
                        terminationStarted.set(false)
                    }
                }
            }
            attempt.await()
        }
    }

    /** Finish the accepted connection before a new connection can load its final snapshot. */
    suspend fun finishBeforeReplacement(fallback: suspend () -> Unit) {
        val (processor, enteredAttempt) = synchronized(lifecycleLock) { eventProcessorJob to terminationFinished }
        if (processor == null && sessionOwner == null) {
            // A pending CONNECT has no accepted session to persist.
            closeResources()
            closeEndpoint()
            awaitTransportClosed()
            return
        }

        val closeFailure = runCatching { closeEndpoint() }
            .onFailure { logger.warn("Client: {} - Failed to close endpoint before replacement", clientId, it) }
            .exceptionOrNull()
        if (processor?.isActive == true) {
            trySendEvent(ClientEvent.Close)
            // The actor owns its first finalization. A failed attempt is reported to
            // this waiter; a later explicit handoff/drain call can retry it.
            processor.join()
            enteredAttempt.await()
        } else if (!terminationFinished.isCompleted || terminationFinished.isCancelled) {
            // A bound pre-CONNACK runtime, or a failed old actor, still owns its data.
            // Retrying uses the same sealed snapshot and the store's idempotent commit.
            clientScope.launch(start = CoroutineStart.UNDISPATCHED) {
                try {
                    withContext(NonCancellable) { fallback() }
                } catch (failure: Throwable) {
                    terminationFinished.completeExceptionally(failure)
                }
            }
            terminationFinished.await()
        } else {
            terminationFinished.await()
        }
        if (closeFailure != null && !transportClosed.isCompleted) throw closeFailure
        awaitTransportClosed()
    }

    internal val hasStartedEventProcessor: Boolean
        get() = synchronized(lifecycleLock) { eventProcessorJob != null }

    /** Management commands must use the accepted connection's own termination handler. */
    suspend fun terminateAndJoin() {
        val handler = synchronized(lifecycleLock) {
            check(eventProcessorJob != null) { "Connection is still being established" }
            ownerEventHandler
        }
        terminateAndJoin {
            if (terminationFinished.isCompleted && !terminationFinished.isCancelled) terminationFinished.await()
            else requireNotNull(handler) { "Connection termination handler is unavailable" }(this, ClientEvent.Close)
        }
    }

    /** External deployment shutdown boundary; never call from the connection's event processor. */
    suspend fun terminateAndJoin(fallback: suspend () -> Unit) {
        val processor = synchronized(lifecycleLock) { eventProcessorJob }
        check(processor == null || currentCoroutineContext()[Job] !== processor) {
            "A connection event processor cannot join itself"
        }
        withContext(NonCancellable) {
            var completed = false
            try {
                finishBeforeReplacement(fallback)
                completed = true
            } finally {
                // A failed owned finalization still owns its frozen session data. Keep
                // its scope, admission slot and deployment tracking until a retry succeeds.
                if (completed || sessionOwner == null) {
                    closeResources()
                    clientScope.coroutineContext.job.join()
                }
            }
        }
    }

    val isGracefulDisconnect: Boolean
        get() = gracefulDisconnect.get()

    fun markGracefulDisconnect() {
        protocolDisconnectCause.compareAndSet(null, SessionTerminationCause.NORMAL_DISCONNECT)
        gracefulDisconnect.set(terminationCause == SessionTerminationCause.NORMAL_DISCONNECT)
    }

    val terminationCause: SessionTerminationCause
        get() = protocolDisconnectCause.get() ?: SessionTerminationCause.CONNECTION_LOST

    fun markConnectionMetricActive() {
        synchronized(lifecycleLock) {
            if (resourcesClosed || connectionMetricMarked) return
            connectionMetricMarked = true
            connectionMetricCollector = Application.metricsCollector
            connectionMetricCollector?.incrementConnections()
        }
    }

    fun releaseConnectionMetric() {
        synchronized(lifecycleLock) { releaseConnectionMetricLocked() }
    }

    private fun releaseConnectionMetricLocked() {
        connectionMetricCollector?.decrementConnections()
        connectionMetricCollector = null
    }

    fun clean() {
        clearSession()
    }

    fun getSubscriptionCount(): Int = session.subscriptions.size
    fun getSubscription(topicFilter: String): MqttTopicSubscription? = session.subscriptions[topicFilter]

    /**
     * 当前订阅的**只读视图**（弱一致性迭代，不复制）。
     *
     * 不返回拷贝是有意为之：分发热路径上每个订阅者每条消息都会遍历一次，
     * 复制会带来一次数组分配 + 拷贝；而且在并发订阅/退订时，
     * ConcurrentHashMap 的弱一致性迭代器不会像 HashMap 那样读到 null 元素
     * 或抛 ConcurrentModificationException。
     *
     * 调用方只能遍历，不要依赖"某一时刻的快照"语义。
     */
    fun getSubscriptions(): Collection<MqttTopicSubscription> = session.subscriptions.values

    fun addSubscription(subscription: MqttTopicSubscription) {
        session.subscriptions[subscription.topicName()] = subscription
        signalRetainedSubscriptionChange()
    }

    fun removeSubscription(topicFilter: String): MqttTopicSubscription? {
        session.subscriptionIds.remove(topicFilter)
        return session.subscriptions.remove(topicFilter)?.also { signalRetainedSubscriptionChange() }
    }

    internal fun retainedSubscriptionChanged(): Deferred<Unit> = synchronized(outboundAdmissionLock) {
        retainedSubscriptionChange ?: CompletableDeferred<Unit>().also { retainedSubscriptionChange = it }
    }

    private fun signalRetainedSubscriptionChange() {
        val change = synchronized(outboundAdmissionLock) {
            retainedSubscriptionChange.also { retainedSubscriptionChange = null }
        }
        change?.complete(Unit)
    }

    fun addInflightMessage(inflightMessage: InflightMessage) = synchronized(session.inflightMessages) {
        val previous = session.inflightMessages[inflightMessage.messageId]
        if (previous != null && previous.status != InflightStatus.WAITING_FOR_PUBCOMP &&
            inflightMessage.status == InflightStatus.WAITING_FOR_PUBCOMP) {
            session.inflightMessages.remove(inflightMessage.messageId)
        }
        session.inflightMessages[inflightMessage.messageId] = inflightMessage
    }

    fun getInflightMessage(messageId: Int): InflightMessage? = session.inflightMessages[messageId]

    fun getInflightMessages(): List<InflightMessage> = synchronized(session.inflightMessages) {
        session.inflightMessages.values.toList()
    }

    fun removeInflightMessage(messageId: Int): InflightMessage? {
        return session.inflightMessages.remove(messageId)
    }

    fun getAliasTopic(alias: Int): String? = session.topicAlias[alias]

    fun addAliasTopic(alias: Int, topic: String) {
        session.topicAlias[alias] = topic
    }

    fun getSubscriptionId(topicFilter: String): Int? = session.subscriptionIds[topicFilter]

    fun addSubscriptionId(topicFilter: String, subscriptionId: Int) {
        session.subscriptionIds[topicFilter] = subscriptionId
    }

    fun getExpiryInterval(): Int = session.expiryInterval

    fun getLastAccessTime(): Long = session.lastAccessTime

    fun refreshLastAccessTime() {
        session.lastAccessTime = System.currentTimeMillis()
        refreshCount.incrementAndGet()
    }

    /**
     * 分配本连接的下行 messageId（1..65535 循环）。
     *
     * MQTT 协议要求 messageId 在单条连接内唯一，因此按连接维护独立计数器即可。
     */
    private fun reserveOutbound(message: MqttPublishMessage, qos: MqttQoS, topic: String,
        expiresAtMillis: Long?): InflightMessage = synchronized(outboundAdmissionLock) {
        check(session.inflightMessages.size < outboundWriteLimit) { "Subscriber $clientId outbound inflight capacity exhausted" }
        repeat(65535) {
            val id = messageIdGen.getAndUpdate { if (it == 65535) 1 else it + 1 }
            if (!session.inflightMessages.containsKey(id)) {
                val record = InflightMessage(id, message, qos, topic, expiresAtMillis = expiresAtMillis,
                    status = if (qos == MqttQoS.EXACTLY_ONCE) InflightStatus.WAITING_FOR_PUBREC else InflightStatus.WAITING_FOR_PUBACK)
                if (session.inflightMessages.putIfAbsent(id, record) == null) {
                    outboundSendStates[id] = OutboundSendState.RESERVED
                    sentOutboundPacketIds.remove(id)
                    return@synchronized record
                }
            }
        }
        throw IllegalStateException("Subscriber $clientId has no available packet identifier")
    }

    internal fun hasRetainedReplay(): Boolean = synchronized(outboundAdmissionLock) {
        retainedReplayJob != null
    }

    internal fun startRetainedReplay(operation: suspend () -> Unit) {
        val job = synchronized(outboundAdmissionLock) {
            if (outboundSealed || outboundWriteFailure.get() != null || !clientScope.isActive) return
            check(retainedReplayJob == null) { "Subscriber $clientId already has a retained replay" }
            clientScope.launch(start = CoroutineStart.LAZY) { operation() }.also { retainedReplayJob = it }
        }
        job.invokeOnCompletion {
            synchronized(outboundAdmissionLock) {
                if (retainedReplayJob === job) retainedReplayJob = null
            }
        }
        job.start()
    }

    internal fun sealOutboundAdmission() {
        synchronized(outboundAdmissionLock) { outboundSealed = true }
        stopRetainedReplay()
    }

    // Transport termination stops writes independently of the ordered ACK/final-drain seal.
    private fun stopOutboundWrites() {
        if (outboundWriteFailure.get() == null) {
            outboundWriteFailure.compareAndSet(null, SubscriberDisconnectedException(clientId))
        }
        stopRetainedReplay()
    }

    private fun stopRetainedReplay() {
        val (job, writeSlot, inflightProgress) = synchronized(outboundAdmissionLock) {
            Triple(retainedReplayJob, retainedWriteSlot, retainedInflightProgress).also {
                retainedWriteSlot = null
                retainedInflightProgress = null
            }
        }
        job?.cancel()
        writeSlot?.cancel()
        inflightProgress?.cancel()
        signalRetainedSubscriptionChange()
    }

    private fun ensureOutboundTransport() {
        outboundWriteFailure.get()?.let { throw it }
        if (!isConnected()) throw SubscriberDisconnectedException(clientId)
    }

    /** Stop admission, await every registered physical write, then freeze all nested payloads. */
    internal suspend fun sealAndDrainOutbound(): List<InflightMessage> {
        val entered = synchronized(outboundAdmissionLock) {
            outboundSealed = true
            pendingOutboundWrites.toList()
        }
        entered.forEach { it.await() }
        return outboundWriteMutex.withLock {
            synchronized(outboundAdmissionLock) {
                outboundSendStates.clear()
                sentOutboundPacketIds.clear()
            }
            getInflightMessages().map { record ->
                record.copy(message = JsonPublishMessage.from(record.message).toMqttPublishMessage())
            }
        }
    }

    internal suspend fun <T> withOutboundState(operation: suspend () -> T): T = outboundWriteMutex.withLock {
        check(!synchronized(outboundAdmissionLock) { outboundSealed }) { "Subscriber $clientId is terminating" }
        withContext(NonCancellable) { operation() }
    }

    /** Called under the outbound state lock, only after a matching terminal ACK commits. */
    internal fun completeOutboundAcknowledgement(packetId: Int) {
        forgetOutbound(packetId, returnQuota = true)
    }

    private fun forgetOutbound(packetId: Int, returnQuota: Boolean = false) {
        val progress = synchronized(outboundAdmissionLock) {
            session.inflightMessages.remove(packetId)
            outboundSendStates.remove(packetId)
            val consumedQuota = sentOutboundPacketIds.remove(packetId) == true
            if (returnQuota && consumedQuota) outboundSendQuota = minOf(peerReceiveMaximum, outboundSendQuota + 1)
            retainedInflightProgress.also { retainedInflightProgress = null }
        }
        progress?.complete(Unit)
    }

    private fun markOutboundSent(packetId: Int, consumesQuota: Boolean = false) = synchronized(outboundAdmissionLock) {
        outboundSendStates.remove(packetId)
        sentOutboundPacketIds[packetId] = consumesQuota || sentOutboundPacketIds[packetId] == true
    }

    internal fun queueOutboundRelease(packetId: Int, firstPubRec: Boolean): Unit = synchronized(outboundAdmissionLock) {
        if (firstPubRec) outboundSendStates.remove(packetId)
        outboundSendStates.putIfAbsent(packetId, OutboundSendState.QUEUED)
    }

    internal fun canAcknowledgeOutbound(packetId: Int): Boolean = synchronized(outboundAdmissionLock) {
        when (outboundSendStates[packetId]) {
            OutboundSendState.RESERVED, OutboundSendState.QUEUED -> false
            else -> true
        }
    }

    internal fun isUnsentOutboundExpired(message: InflightMessage, now: Long): Boolean = synchronized(outboundAdmissionLock) {
        val state = outboundSendStates[message.messageId]
        (state == OutboundSendState.QUEUED || state == OutboundSendState.REPLAY) &&
            message.status != InflightStatus.WAITING_FOR_PUBCOMP && message.expiresAtMillis?.let { it <= now } == true
    }

    /** Called with the outbound state lock; never waits for a remote acknowledgement. */
    internal suspend fun drainPendingOutbound(callerJob: Job) {
        while (true) {
            callerJob.ensureActive()
            if (!isConnected()) return
            val readyBatch = synchronized(outboundAdmissionLock) {
                var selected: MutableList<Pair<Int, OutboundSendState>>? = null
                var remainingQuota = outboundSendQuota
                for ((packetId, state) in outboundSendStates) {
                    if (state == OutboundSendState.RESERVED) continue
                    val record = session.inflightMessages[packetId]
                    val isPubRel = record?.status == InflightStatus.WAITING_FOR_PUBCOMP
                    if (remainingQuota <= 0 && !isPubRel) continue
                    val canPipeline = state == OutboundSendState.QUEUED &&
                        record != null &&
                        record.status != InflightStatus.WAITING_FOR_PUBCOMP &&
                        record.status != InflightStatus.WAITING_FOR_FIRST_SEND &&
                        record.expiresAtMillis == null &&
                        peerMaximumPacketSize == null
                    if (selected == null) {
                        selected = arrayListOf(packetId to state)
                        if (!canPipeline) break
                        remainingQuota--
                    } else if (canPipeline && selected.size < OUTBOUND_PERSIST_BATCH_SIZE) {
                        selected.add(packetId to state)
                        remainingQuota--
                    } else {
                        break
                    }
                }
                selected
            } ?: return

            if (readyBatch.size == 1) {
                val (packetId, state) = readyBatch[0]
                val current = session.inflightMessages[packetId]
                if (current == null) {
                    synchronized(outboundAdmissionLock) { outboundSendStates.remove(packetId) }
                    continue
                }
                sendInflightLocked(current, replay = state == OutboundSendState.REPLAY)
            } else {
                ensureOutboundTransport()
                val writes = ArrayList<Future<Int>>(readyBatch.size)
                for ((packetId, _) in readyBatch) {
                    val current = session.inflightMessages[packetId]
                    if (current == null) {
                        synchronized(outboundAdmissionLock) { outboundSendStates.remove(packetId) }
                        continue
                    }
                    outboundSendQuota--
                    val future = endpoint.publish(
                        current.actualTopic,
                        current.message.payload(),
                        current.effectiveQos,
                        current.message.isDup,
                        current.message.isRetain,
                        current.messageId,
                        current.message.properties()?.withoutTopicAlias()
                    ).onSuccess {
                        markOutboundSent(current.messageId, consumesQuota = true)
                        com.wind.taiyi.verticles.sharding.DistributionStats.recordMqttPublishDone()
                    }
                    writes.add(future)
                }
                if (writes.isNotEmpty()) {
                    Future.all(writes).coAwait()
                }
            }
        }
    }

    /** The bounded ledger owns writes independently of any caller waiting on their Future. */
    private fun <T> submitOutbound(
        register: () -> Unit = {},
        onFull: (() -> T)? = null,
        operation: suspend () -> T
    ): Future<T> {
        val completed = try {
            synchronized(outboundAdmissionLock) {
                outboundWriteFailure.get()?.let { throw it }
                check(!outboundSealed && clientScope.isActive) { "Subscriber $clientId is terminating" }
                if (pendingOutboundWrites.size >= outboundWriteLimit) {
                    val recover = checkNotNull(onFull) { "Subscriber $clientId outbound write capacity exhausted" }
                    return Future.succeededFuture(recover())
                }
                checkNotNull(sessionOwner) { "Subscriber $clientId has no session owner" }
                checkNotNull(ownedSessionStorage) { "Subscriber $clientId has no owned session storage" }
                register()
                CompletableDeferred<Unit>().also { pendingOutboundWrites.add(it) }
            }
        } catch (failure: Exception) {
            if (outboundWriteFailure.compareAndSet(null, failure)) {
                logger.warn("Client: {} - Outbound admission rejected", clientId, failure)
                runCatching { closeEndpoint() }.onFailure { logger.warn("Client: {} - Failed to close rejected subscriber", clientId, it) }
            }
            return Future.failedFuture(failure)
        }
        val promise = Promise.promise<T>()
        val writer = clientScope.launch {
            try {
                val value = outboundWriteMutex.withLock {
                    try {
                        ensureOutboundTransport()
                        withContext(NonCancellable) { operation() }
                    } catch (failure: Exception) {
                        // This refusal is raised before the storage transaction commits. The
                        // target must stay usable so its existing exchanges can return capacity.
                        if (failure is SessionOutboundCapacityExceededException) throw failure
                        // Install the first failure before another queued writer can take the lock.
                        if (outboundWriteFailure.compareAndSet(null, failure)) {
                            if (failure !is CancellationException) {
                                logger.error("Client: {} - Outbound write failed", clientId, failure)
                            }
                            runCatching { closeEndpoint() }.onFailure {
                                logger.warn("Client: {} - Failed to close rejected outbound connection", clientId, it)
                            }
                        }
                        throw failure
                    }
                }
                promise.tryComplete(value)
            } catch (cancelled: CancellationException) {
                promise.tryFail(cancelled)
                throw cancelled
            } catch (failure: Exception) {
                promise.tryFail(failure)
            }
        }
        writer.invokeOnCompletion { failure ->
            if (failure != null) promise.tryFail(failure)
            val writeSlot = synchronized(outboundAdmissionLock) {
                pendingOutboundWrites.remove(completed)
                retainedWriteSlot.also { retainedWriteSlot = null }
            }
            completed.complete(Unit)
            writeSlot?.complete(Unit)
        }
        return promise.future()
    }

    /** Retries reuse the exchange identity; MQTT 5 retransmits only on a new connection. */
    fun replayInflight(message: InflightMessage): Future<Int> = submitOutbound {
        val current = session.inflightMessages[message.messageId] ?: return@submitOutbound -1
        if (current != message) return@submitOutbound -1
        val state = synchronized(outboundAdmissionLock) {
            if (protocolVersion == 5 && message.messageId in sentOutboundPacketIds) null
            else outboundSendStates.getOrPut(message.messageId) { OutboundSendState.REPLAY }
        }
        if (state == null || state == OutboundSendState.RESERVED || state == OutboundSendState.QUEUED) return@submitOutbound -1
        drainPendingOutbound(clientScope.coroutineContext.job)
        if (synchronized(outboundAdmissionLock) { message.messageId in sentOutboundPacketIds }) message.messageId else -1
    }

    private suspend fun sendInflightLocked(current: InflightMessage, replay: Boolean): Int {
        val now = System.currentTimeMillis()
        val deadline = current.expiresAtMillis
        // After PUBREC commits, expiry must not interrupt the PUBREL/PUBCOMP handshake.
        val sendsPublish = current.status != InflightStatus.WAITING_FOR_PUBCOMP
        val expired = deadline != null && deadline <= now
        if (sendsPublish && (expired || !fitsOutboundPublish(current.actualTopic, current.effectiveQos, current.message,
                current.message.properties()?.withoutTopicAlias()))) {
            awaitStorageOperation {
                requireNotNull(ownedSessionStorage).removeInflight(requireNotNull(sessionOwner), InflightDirection.OUTBOUND, current.messageId)
            }
            forgetOutbound(current.messageId)
            return -1
        }
        val firstSend = current.status == InflightStatus.WAITING_FOR_FIRST_SEND
        val retried = when {
            firstSend -> current.copy(status = InflightStatus.WAITING_FOR_PUBACK, lastSendAt = now)
            replay -> current.copy(retryCount = current.retryCount + 1, lastSendAt = now)
            else -> current
        }
        if (replay || firstSend) {
            awaitStorageOperation {
                requireNotNull(ownedSessionStorage).saveInflight(requireNotNull(sessionOwner), InflightDirection.OUTBOUND, retried)
            }
            session.inflightMessages[retried.messageId] = retried
        }
        ensureOutboundTransport()
        return if (retried.status == InflightStatus.WAITING_FOR_PUBCOMP) {
            endpoint.publishRelease(retried.messageId)
            markOutboundSent(retried.messageId)
            retried.messageId
        } else {
            val sendAt = System.currentTimeMillis()
            if (deadline != null && deadline <= sendAt) {
                awaitStorageOperation {
                    requireNotNull(ownedSessionStorage).removeInflight(requireNotNull(sessionOwner), InflightDirection.OUTBOUND, retried.messageId)
                }
                forgetOutbound(retried.messageId)
                return -1
            }
            val replayMessage = if (deadline != null) {
                val remaining = ((deadline - sendAt + 999) / 1_000).toInt()
                val serialized = JsonPublishMessage.from(retried.message)
                serialized.copy(properties = serialized.properties?.copy()?.apply {
                    forEach { property ->
                        (property as JsonObject).apply { if (getInteger("id") == 2) put("val", remaining) }
                    }
                }).toMqttPublishMessage()
            } else retried.message
            outboundSendQuota--
            val written = endpoint.publish(retried.actualTopic, replayMessage.payload(), retried.effectiveQos,
                replay || replayMessage.isDup, replayMessage.isRetain, retried.messageId,
                replayMessage.properties()?.withoutTopicAlias()).coAwait()
            markOutboundSent(retried.messageId, consumesQuota = true)
            com.wind.taiyi.verticles.sharding.DistributionStats.recordMqttPublishDone()
            written
        }
    }

    fun expireInflight(packetId: Int): Future<Boolean> = submitOutbound {
        val current = session.inflightMessages[packetId] ?: return@submitOutbound false
        if (current.status != InflightStatus.PENDING && current.status != InflightStatus.FAILED &&
            !isUnsentOutboundExpired(current, System.currentTimeMillis())) return@submitOutbound false
        val removed = awaitStorageOperation {
            requireNotNull(ownedSessionStorage).removeInflight(requireNotNull(sessionOwner), InflightDirection.OUTBOUND, packetId)
        }
        forgetOutbound(packetId)
        removed
    }

    /**
     * 下发消息到本连接。
     *
     * messageId 必须由服务端独立分配，不能复用上游（发布者）的 messageId：
     * MQTT 协议中 messageId 仅在单条连接内唯一，而一个订阅端可能同时收到
     * 来自多个发布者的消息 —— 复用会导致下行 inflight 记录互相覆盖，
     * 订阅端回传的 PUBACK/PUBREC 匹配不到对应消息，进而丢消息
     * （QoS 2 会因等不到 PUBREL 而永久卡住）。
     *
     * QoS > 0 时在此统一登记 inflight，保证 inflight 的 key 与实际下发的
     * messageId 一致（由调用方登记容易出现 key 不匹配的缺陷）。
     *
     * @return 分配的 messageId；未创建下行交换时返回 -1
     */
    fun publishMessage(message: MqttPublishMessage, effectiveQos: MqttQoS, isDup: Boolean = false,
        actualTopic: String = message.topicName(), isRetain: Boolean = message.isRetain,
        properties: MqttProperties? = message.properties(), expiresAtMillis: Long? = message.expiresAtMillis()
    ): Int = publishMessageOperation(message, effectiveQos, isDup, actualTopic, isRetain, properties, expiresAtMillis, null)

    /** QoS 1/2 complete after durable acceptance (and a write when quota allows); QoS 0 after the write. */
    fun publishMessageFuture(message: MqttPublishMessage, effectiveQos: MqttQoS,
        actualTopic: String = message.topicName(), properties: MqttProperties? = message.properties(),
        isRetain: Boolean = message.isRetain, expiresAtMillis: Long? = message.expiresAtMillis()
    ): Future<Int> {
        var result: Future<Int>? = null
        publishMessageOperation(message, effectiveQos, false, actualTopic, isRetain, properties, expiresAtMillis) { result = it }
        return checkNotNull(result)
    }

    /**
     * Return a progress signal when the peer's send window or either outbound
     * capacity is full. The replay can resume after releasing the connection actor.
     */
    internal fun tryPublishRetainedReplay(
        message: MqttPublishMessage, effectiveQos: MqttQoS, properties: MqttProperties?, expiresAtMillis: Long?
    ): Future<Deferred<Unit>?> {
        if (expiresAtMillis != null && expiresAtMillis <= System.currentTimeMillis()) return Future.succeededFuture()
        val topic = message.topicName()
        val frozen = freezeOutboundPublish(message, effectiveQos, topic, false, true, properties)
        if (!fitsFrozenOutbound(topic, effectiveQos, frozen, expiresAtMillis)) return Future.succeededFuture()
        return submitOutbound<Deferred<Unit>?>(onFull = {
            retainedWriteSlot ?: CompletableDeferred<Unit>().also { retainedWriteSlot = it }
        }) {
            if (effectiveQos == MqttQoS.AT_MOST_ONCE) {
                writeUntrackedOutboundLocked(topic, frozen, effectiveQos, false, true, expiresAtMillis)
                return@submitOutbound null
            }

            drainPendingOutbound(clientScope.coroutineContext.job)
            if (expiresAtMillis != null && expiresAtMillis <= System.currentTimeMillis()) return@submitOutbound null
            val record = synchronized(outboundAdmissionLock) {
                if (outboundSendQuota == 0 || session.inflightMessages.size >= outboundWriteLimit) {
                    return@submitOutbound retainedInflightProgressLocked()
                }
                reserveOutbound(frozen, effectiveQos, topic, expiresAtMillis)
            }
            try {
                persistOutboundLocked(record)
            } catch (capacity: SessionOutboundCapacityExceededException) {
                return@submitOutbound synchronized(outboundAdmissionLock) {
                    val canReleaseBytes = synchronized(session.inflightMessages) {
                        session.inflightMessages.keys.any { outboundSendStates[it] != OutboundSendState.RESERVED }
                    }
                    if (!canReleaseBytes) throw capacity
                    retainedInflightProgressLocked()
                }
            }
            ensureOutboundTransport()
            drainPendingOutbound(clientScope.coroutineContext.job)
            null
        }
    }

    private fun retainedInflightProgressLocked(): Deferred<Unit> =
        retainedInflightProgress ?: CompletableDeferred<Unit>().also { retainedInflightProgress = it }

    /** Enqueue an ordered local publication batch under one admission boundary. */
    fun publishPublicationDeliveryBatch(
        deliveries: List<Pair<DurablePublication, PublicationDeliveryTarget>>
    ): List<Future<PublicationDeliveryResult>> {
        if (deliveries.isEmpty()) return emptyList()
        val promises = ArrayList<Promise<PublicationDeliveryResult>>(deliveries.size)
        var drainerToStart: Job? = null
        try {
            synchronized(outboundAdmissionLock) {
                outboundWriteFailure.get()?.let { throw it }
                check(!outboundSealed && clientScope.isActive) { "Subscriber $clientId is terminating" }
                checkNotNull(sessionOwner) { "Subscriber $clientId has no session owner" }
                checkNotNull(ownedSessionStorage) { "Subscriber $clientId has no owned session storage" }
                if (pendingOutboundWrites.size + deliveries.size > outboundWriteLimit) {
                    throw IllegalStateException("Subscriber $clientId outbound write capacity exhausted")
                }
                if (publicationDeliveryDrainerJob == null) {
                    drainerToStart = createPublicationDeliveryDrainerLocked()
                }
                for ((publication, target) in deliveries) {
                    val promise = Promise.promise<PublicationDeliveryResult>()
                    val done = CompletableDeferred<Unit>()
                    pendingOutboundWrites.add(done)
                    pendingPublicationDeliveries.addLast(PendingPublicationDelivery(publication, target, promise, done))
                    promises.add(promise)
                }
            }
        } catch (failure: Exception) {
            if (outboundWriteFailure.compareAndSet(null, failure)) {
                logger.warn("Client: {} - Outbound admission rejected", clientId, failure)
                runCatching { closeEndpoint() }.onFailure { logger.warn("Client: {} - Failed to close rejected subscriber", clientId, it) }
            }
            return deliveries.map { Future.failedFuture(failure) }
        }
        drainerToStart?.start()
        return promises.map { it.future() }
    }

    /** Durable acceptance and per-target deduplication precede the first physical write. */
    fun publishPublicationDelivery(publication: DurablePublication, target: PublicationDeliveryTarget): Future<PublicationDeliveryResult> {
        val promise = Promise.promise<PublicationDeliveryResult>()
        var drainerToStart: Job? = null
        try {
            synchronized(outboundAdmissionLock) {
                outboundWriteFailure.get()?.let { throw it }
                check(!outboundSealed && clientScope.isActive) { "Subscriber $clientId is terminating" }
                if (pendingOutboundWrites.size >= outboundWriteLimit) {
                    throw IllegalStateException("Subscriber $clientId outbound write capacity exhausted")
                }
                checkNotNull(sessionOwner) { "Subscriber $clientId has no session owner" }
                checkNotNull(ownedSessionStorage) { "Subscriber $clientId has no owned session storage" }
                CompletableDeferred<Unit>().also { done ->
                    pendingOutboundWrites.add(done)
                    pendingPublicationDeliveries.addLast(PendingPublicationDelivery(publication, target, promise, done))
                    if (publicationDeliveryDrainerJob == null) {
                        drainerToStart = createPublicationDeliveryDrainerLocked()
                    }
                }
            }
        } catch (failure: Exception) {
            if (outboundWriteFailure.compareAndSet(null, failure)) {
                logger.warn("Client: {} - Outbound admission rejected", clientId, failure)
                runCatching { closeEndpoint() }.onFailure { logger.warn("Client: {} - Failed to close rejected subscriber", clientId, it) }
            }
            return Future.failedFuture(failure)
        }
        drainerToStart?.start()
        return promise.future()
    }

    private fun buildDeliveryMessage(publication: DurablePublication, target: PublicationDeliveryTarget, base: MqttPublishMessage): MqttPublishMessage {
        val rawProperties = base.properties()?.withoutTopicAlias()
        val properties = when {
            protocolVersion != 5 -> null
            target.subscriptionIdentifiers.isNotEmpty() -> (rawProperties?.copy() ?: MqttProperties()).apply {
                setSubscriptionIdentifiers(target.subscriptionIdentifiers)
            }
            else -> rawProperties?.takeUnless { it.isEmpty() }?.copy()
        }
        return JsonPublishMessage.from(base).copy(
            qosLevel = target.effectiveQos,
            isDup = false,
            isRetain = target.isRetain,
            properties = properties?.let(MqttPropertiesJson::toJson)
        ).toMqttPublishMessage()
    }

    private fun createPublicationDeliveryDrainerLocked(): Job {
        lateinit var drainer: Job
        drainer = clientScope.launch(start = CoroutineStart.LAZY) {
            while (true) {
                val batch = synchronized(outboundAdmissionLock) {
                    if (pendingPublicationDeliveries.isEmpty()) {
                        if (publicationDeliveryDrainerJob === drainer) publicationDeliveryDrainerJob = null
                        return@launch
                    }
                    val count = minOf(pendingPublicationDeliveries.size, PUBLICATION_DELIVERY_COALESCE_BATCH_SIZE)
                    ArrayList<PendingPublicationDelivery>(count).also { list ->
                        repeat(count) { list.add(pendingPublicationDeliveries.removeFirst()) }
                    }
                }
                try {
                    outboundWriteMutex.withLock {
                        try {
                            ensureOutboundTransport()
                            withContext(NonCancellable) {
                                processPublicationDeliveryBatchLocked(batch)
                            }
                        } catch (failure: Exception) {
                            if (outboundWriteFailure.compareAndSet(null, failure)) {
                                if (failure !is CancellationException) {
                                    logger.error("Client: {} - Outbound write failed", clientId, failure)
                                }
                                runCatching { closeEndpoint() }.onFailure {
                                    logger.warn("Client: {} - Failed to close rejected outbound connection", clientId, it)
                                }
                            }
                            throw failure
                        }
                    }
                } catch (cancelled: CancellationException) {
                    failPendingPublicationDeliveries(batch, cancelled, drainQueue = true)
                    throw cancelled
                } catch (failure: Exception) {
                    failPendingPublicationDeliveries(batch, failure, drainQueue = true)
                } finally {
                    finishPendingWrites(batch.map { it.completed })
                }
            }
        }
        publicationDeliveryDrainerJob = drainer
        drainer.invokeOnCompletion { failure ->
            val leftover = synchronized(outboundAdmissionLock) {
                if (publicationDeliveryDrainerJob !== drainer) return@invokeOnCompletion
                publicationDeliveryDrainerJob = null
                if (pendingPublicationDeliveries.isEmpty()) emptyList()
                else ArrayList<PendingPublicationDelivery>(pendingPublicationDeliveries.size).also { list ->
                    while (pendingPublicationDeliveries.isNotEmpty()) list.add(pendingPublicationDeliveries.removeFirst())
                }
            }
            if (leftover.isNotEmpty()) {
                val cause = failure ?: IllegalStateException("Subscriber $clientId delivery drainer terminated")
                leftover.forEach { it.promise.tryFail(cause) }
                finishPendingWrites(leftover.map { it.completed })
            }
        }
        return drainer
    }

    private suspend fun processPublicationDeliveryBatchLocked(batch: List<PendingPublicationDelivery>) {
        drainPendingOutbound(clientScope.coroutineContext.job)
        val storage = requireNotNull(ownedSessionStorage)
        val owner = requireNotNull(sessionOwner)

        class PreparedDelivery(
            val pending: PendingPublicationDelivery,
            val qos: MqttQoS,
            val oversized: Boolean,
            val candidate: InflightMessage?,
            val deliveryMsg: MqttPublishMessage?,
            val hasExpiry: Boolean,
            var accepted: Boolean = false
        )

        val prepared = ArrayList<PreparedDelivery>(batch.size)
        try {
            for (item in batch) {
                val publication = item.publication
                val target = item.target
                val qos = MqttQoS.valueOf(target.effectiveQos)
                val identity = PublicationDeliveryIdentity(publication.publicationId, target.clientId, target.sessionId)
                val expiresAt = publication.expiresAtMillis()
                val rawJson = publication.publication
                val rawMessage: MqttPublishMessage?
                val builtMessage: MqttPublishMessage
                if (protocolVersion != 5 && rawJson.properties == null) {
                    builtMessage = rawJson.copy(qosLevel = target.effectiveQos, isDup = false,
                        isRetain = target.isRetain).toMqttPublishMessage()
                    rawMessage = builtMessage
                } else {
                    rawMessage = publication.currentMessage()
                    val baseForSizing = rawMessage ?: rawJson.toMqttPublishMessage()
                    builtMessage = buildDeliveryMessage(publication, target, baseForSizing)
                }
                val oversized = peerMaximumPacketSize != null &&
                    !fitsOutboundPublish(builtMessage.topicName(), qos, builtMessage, builtMessage.properties())
                var candidate: InflightMessage? = null
                if (!oversized && qos != MqttQoS.AT_MOST_ONCE) {
                    val reserved = synchronized(outboundAdmissionLock) {
                        if (outboundSendQuota == 0 || session.inflightMessages.size >= outboundWriteLimit) null
                        else reserveOutbound(builtMessage, qos, publication.publication.topicName, expiresAt)
                    }
                    if (reserved == null) {
                        item.promise.tryComplete(PublicationDeliveryResult.RETRY)
                        continue
                    }
                    candidate = reserved.copy(deliveryIdentity = identity, expiresAtMillis = expiresAt)
                    session.inflightMessages[reserved.messageId] = candidate
                }
                val deliveryMsg = if (oversized || rawMessage == null) null else builtMessage
                prepared.add(PreparedDelivery(item, qos, oversized, candidate, deliveryMsg, expiresAt != null))
            }
            if (prepared.isEmpty()) return

            var enteredStorage = false
            val results: List<PublicationDeliveryResult> = try {
                awaitStorageOperation {
                    enteredStorage = true
                    if (prepared.size == 1) {
                        val single = prepared[0]
                        listOf(
                            if (single.oversized) storage.skipPublicationDelivery(single.pending.publication, single.pending.target, owner)
                            else storage.acceptPublicationDelivery(single.pending.publication, single.pending.target, owner, single.candidate)
                        )
                    } else {
                        val batchItems = prepared.map { entry ->
                            PublicationDeliveryBatchItem(
                                entry.pending.publication,
                                entry.pending.target,
                                owner,
                                entry.candidate,
                                skip = entry.oversized
                            )
                        }
                        storage.acceptPublicationDeliveryBatch(batchItems)
                    }
                }
            } catch (rejected: BlockingTaskRejectedException) {
                if (enteredStorage) throw rejected
                prepared.forEach { it.pending.promise.tryComplete(PublicationDeliveryResult.RETRY) }
                return
            }

            val acceptedWrites = ArrayList<Future<Int>>(prepared.size)
            for (i in prepared.indices) {
                val entry = prepared[i]
                val result = results[i]
                if (result == PublicationDeliveryResult.ACCEPTED) {
                    entry.accepted = true
                    val currentMessage = if (entry.hasExpiry) {
                        entry.pending.publication.currentMessage()?.let { buildDeliveryMessage(entry.pending.publication, entry.pending.target, it) }
                    } else {
                        entry.deliveryMsg
                    }
                    if (currentMessage != null) {
                        ensureOutboundTransport()
                        if (entry.qos != MqttQoS.AT_MOST_ONCE) outboundSendQuota--
                        val writeFuture = endpoint.publish(
                            currentMessage.topicName(),
                            currentMessage.payload(),
                            entry.qos,
                            false,
                            entry.pending.target.isRetain,
                            entry.candidate?.messageId ?: 0,
                            currentMessage.properties()
                        ).onSuccess {
                            entry.candidate?.let { markOutboundSent(it.messageId, consumesQuota = true) }
                            com.wind.taiyi.verticles.sharding.DistributionStats.recordMqttPublishDone()
                        }
                        acceptedWrites.add(writeFuture)
                    } else {
                        entry.candidate?.let { expired ->
                            if (persistentSession) {
                                awaitStorageOperation {
                                    storage.removeInflight(owner, InflightDirection.OUTBOUND, expired.messageId)
                                }
                            }
                            forgetOutbound(expired.messageId)
                        }
                    }
                }
            }
            if (acceptedWrites.isNotEmpty()) {
                Future.all(acceptedWrites).coAwait()
            }
            for (i in prepared.indices) {
                prepared[i].pending.promise.tryComplete(results[i])
            }
        } finally {
            prepared.forEach { entry ->
                if (!entry.accepted) entry.candidate?.let { forgetOutbound(it.messageId) }
            }
        }
    }

    private fun failPendingPublicationDeliveries(batch: List<PendingPublicationDelivery>, cause: Throwable, drainQueue: Boolean) {
        batch.forEach { it.promise.tryFail(cause) }
        if (!drainQueue) return
        val extra = synchronized(outboundAdmissionLock) {
            if (pendingPublicationDeliveries.isEmpty()) emptyList()
            else ArrayList<PendingPublicationDelivery>(pendingPublicationDeliveries.size).also { list ->
                while (pendingPublicationDeliveries.isNotEmpty()) list.add(pendingPublicationDeliveries.removeFirst())
            }
        }
        if (extra.isNotEmpty()) {
            extra.forEach { it.promise.tryFail(cause) }
            finishPendingWrites(extra.map { it.completed })
        }
    }

    private fun publishMessageOperation(message: MqttPublishMessage, effectiveQos: MqttQoS, isDup: Boolean,
        actualTopic: String, isRetain: Boolean, properties: MqttProperties?, expiresAtMillis: Long?,
        resultHandler: ((Future<Int>) -> Unit)?
    ): Int {
        val disconnected = outboundWriteFailure.get()
            ?: if (!isConnected()) SubscriberDisconnectedException(clientId) else null
        if (disconnected != null) {
            resultHandler?.invoke(Future.failedFuture(disconnected))
            return -1
        }
        if (expiresAtMillis != null && expiresAtMillis <= System.currentTimeMillis()) {
            resultHandler?.invoke(Future.succeededFuture(0))
            return -1
        }

        // The caller may reuse a Buffer or its properties as soon as this method returns.
        val frozen = freezeOutboundPublish(message, effectiveQos, actualTopic, isDup, isRetain, properties)
        if (!fitsFrozenOutbound(actualTopic, effectiveQos, frozen, expiresAtMillis)) {
            resultHandler?.invoke(Future.succeededFuture(0))
            return -1
        }
        if (effectiveQos == MqttQoS.AT_MOST_ONCE) {
            val result = submitOutbound {
                writeUntrackedOutboundLocked(actualTopic, frozen, effectiveQos, isDup, isRetain, expiresAtMillis)
            }
            resultHandler?.invoke(result)
            return -1
        }

        val promise = Promise.promise<Int>()
        var inflight: InflightMessage? = null
        var drainerToStart: Job? = null
        try {
            synchronized(outboundAdmissionLock) {
                outboundWriteFailure.get()?.let { throw it }
                check(!outboundSealed && clientScope.isActive) { "Subscriber $clientId is terminating" }
                if (pendingOutboundWrites.size >= outboundWriteLimit) {
                    throw IllegalStateException("Subscriber $clientId outbound write capacity exhausted")
                }
                checkNotNull(sessionOwner) { "Subscriber $clientId has no session owner" }
                checkNotNull(ownedSessionStorage) { "Subscriber $clientId has no owned session storage" }
                val reserved = reserveOutbound(frozen, effectiveQos, actualTopic, expiresAtMillis)
                inflight = reserved
                val done = CompletableDeferred<Unit>()
                pendingOutboundWrites.add(done)
                pendingOutboundPersists.addLast(PendingOutboundPersist(reserved, promise, done))
                if (outboundPersistDrainerJob == null) {
                    drainerToStart = createOutboundPersistDrainerLocked()
                }
            }
        } catch (failure: Exception) {
            if (outboundWriteFailure.compareAndSet(null, failure)) {
                logger.warn("Client: {} - Outbound admission rejected", clientId, failure)
                runCatching { closeEndpoint() }.onFailure { logger.warn("Client: {} - Failed to close rejected subscriber", clientId, it) }
            }
            resultHandler?.invoke(Future.failedFuture(failure))
            return -1
        }
        drainerToStart?.start()
        resultHandler?.invoke(promise.future())
        return inflight?.messageId ?: -1
    }

    private fun createOutboundPersistDrainerLocked(): Job {
        lateinit var drainer: Job
        drainer = clientScope.launch(start = CoroutineStart.LAZY) {
            while (true) {
                val batch = synchronized(outboundAdmissionLock) {
                    if (pendingOutboundPersists.isEmpty()) {
                        if (outboundPersistDrainerJob === drainer) outboundPersistDrainerJob = null
                        return@launch
                    }
                    val count = minOf(pendingOutboundPersists.size, OUTBOUND_PERSIST_BATCH_SIZE)
                    ArrayList<PendingOutboundPersist>(count).also { list ->
                        repeat(count) { list.add(pendingOutboundPersists.removeFirst()) }
                    }
                }
                try {
                    outboundWriteMutex.withLock {
                        try {
                            ensureOutboundTransport()
                            withContext(NonCancellable) {
                                val succeeded = persistOutboundBatchLocked(batch)
                                if (succeeded.isNotEmpty()) {
                                    ensureOutboundTransport()
                                    drainPendingOutbound(clientScope.coroutineContext.job)
                                    succeeded.forEach { it.promise.tryComplete(it.record.messageId) }
                                }
                            }
                        } catch (failure: Exception) {
                            if (failure is SessionOutboundCapacityExceededException) throw failure
                            if (outboundWriteFailure.compareAndSet(null, failure)) {
                                if (failure !is CancellationException) {
                                    logger.error("Client: {} - Outbound write failed", clientId, failure)
                                }
                                runCatching { closeEndpoint() }.onFailure {
                                    logger.warn("Client: {} - Failed to close rejected outbound connection", clientId, it)
                                }
                            }
                            throw failure
                        }
                    }
                } catch (cancelled: CancellationException) {
                    failPendingOutboundPersists(batch, cancelled, drainQueue = true)
                    throw cancelled
                } catch (capacity: SessionOutboundCapacityExceededException) {
                    batch.forEach { it.promise.tryFail(capacity) }
                } catch (failure: Exception) {
                    failPendingOutboundPersists(batch, failure, drainQueue = true)
                } finally {
                    finishPendingWrites(batch.map { it.completed })
                }
            }
        }
        outboundPersistDrainerJob = drainer
        drainer.invokeOnCompletion { failure ->
            val leftover = synchronized(outboundAdmissionLock) {
                if (outboundPersistDrainerJob !== drainer) return@invokeOnCompletion
                outboundPersistDrainerJob = null
                if (pendingOutboundPersists.isEmpty()) emptyList()
                else ArrayList<PendingOutboundPersist>(pendingOutboundPersists.size).also { list ->
                    while (pendingOutboundPersists.isNotEmpty()) list.add(pendingOutboundPersists.removeFirst())
                }
            }
            if (leftover.isNotEmpty()) {
                val cause = failure ?: IllegalStateException("Subscriber $clientId outbound drainer terminated")
                leftover.forEach { it.promise.tryFail(cause) }
                finishPendingWrites(leftover.map { it.completed })
            }
        }
        return drainer
    }

    private suspend fun persistOutboundBatchLocked(batch: List<PendingOutboundPersist>): List<PendingOutboundPersist> {
        if (batch.size == 1) {
            persistOutboundLocked(batch[0].record)
            return batch
        }
        if (!persistentSession) {
            markRecordsQueuedLocked(batch.map { it.record })
            return batch
        }
        val storage = requireNotNull(ownedSessionStorage)
        val owner = requireNotNull(sessionOwner)
        val records = batch.map { it.record }
        return try {
            awaitStorageOperation {
                storage.saveInflightBatch(owner, InflightDirection.OUTBOUND, records)
            }
            markRecordsQueuedLocked(records)
            batch
        } catch (_: SessionOutboundCapacityExceededException) {
            // Fall back to per-record admission so valid packets succeed and only overflowing packets fail cleanly.
            val succeeded = ArrayList<PendingOutboundPersist>(batch.size)
            for (item in batch) {
                try {
                    persistOutboundLocked(item.record)
                    succeeded.add(item)
                } catch (capacity: SessionOutboundCapacityExceededException) {
                    item.promise.tryFail(capacity)
                }
            }
            succeeded
        }
    }

    private fun markRecordsQueuedLocked(records: List<InflightMessage>) {
        synchronized(outboundAdmissionLock) {
            synchronized(session.inflightMessages) {
                for (record in records) {
                    session.inflightMessages.remove(record.messageId)
                    session.inflightMessages[record.messageId] = record
                }
            }
            for (record in records) {
                outboundSendStates.remove(record.messageId)
                outboundSendStates[record.messageId] = OutboundSendState.QUEUED
            }
        }
    }

    private fun failPendingOutboundPersists(batch: List<PendingOutboundPersist>, cause: Throwable, drainQueue: Boolean) {
        batch.forEach { it.promise.tryFail(cause) }
        if (!drainQueue) return
        val extra = synchronized(outboundAdmissionLock) {
            if (pendingOutboundPersists.isEmpty()) emptyList()
            else ArrayList<PendingOutboundPersist>(pendingOutboundPersists.size).also { list ->
                while (pendingOutboundPersists.isNotEmpty()) list.add(pendingOutboundPersists.removeFirst())
            }
        }
        if (extra.isNotEmpty()) {
            extra.forEach { it.promise.tryFail(cause) }
            finishPendingWrites(extra.map { it.completed })
        }
    }

    private fun finishPendingWrites(completedList: List<CompletableDeferred<Unit>>) {
        val writeSlot = synchronized(outboundAdmissionLock) {
            completedList.forEach { pendingOutboundWrites.remove(it) }
            retainedWriteSlot.also { retainedWriteSlot = null }
        }
        completedList.forEach { it.complete(Unit) }
        writeSlot?.complete(Unit)
    }

    private class PendingOutboundPersist(
        val record: InflightMessage,
        val promise: Promise<Int>,
        val completed: CompletableDeferred<Unit>
    )

    private class PendingPublicationDelivery(
        val publication: DurablePublication,
        val target: PublicationDeliveryTarget,
        val promise: Promise<PublicationDeliveryResult>,
        val completed: CompletableDeferred<Unit>
    )

    private fun freezeOutboundPublish(
        message: MqttPublishMessage, qos: MqttQoS, topic: String, isDup: Boolean, isRetain: Boolean,
        properties: MqttProperties?
    ): MqttPublishMessage =
        JsonPublishMessage.from(message).copy(
            qosLevel = qos.value(), isDup = isDup, isRetain = isRetain, topicName = topic,
            properties = properties?.takeIf { protocolVersion == 5 }?.withoutTopicAlias()
                ?.takeUnless { it.isEmpty() }?.let(MqttPropertiesJson::toJson)
        ).toMqttPublishMessage()

    private fun fitsFrozenOutbound(
        topic: String, qos: MqttQoS, message: MqttPublishMessage, expiresAtMillis: Long?
    ): Boolean {
        if (peerMaximumPacketSize == null) return true
        // QoS 0 writes can add an expiry property. Its value always occupies four bytes.
        val properties = if (qos == MqttQoS.AT_MOST_ONCE && expiresAtMillis != null) {
            message.properties()?.copy()?.apply {
                setSingleIntegerProp(MqttPropertyWrapper.MqttPropType.PUBLICATION_EXPIRY_INTERVAL, 0)
            }
        } else message.properties()
        return fitsOutboundPublish(topic, qos, message, properties)
    }

    private suspend fun persistOutboundLocked(record: InflightMessage) {
        if (persistentSession) {
            try {
                awaitStorageOperation {
                    requireNotNull(ownedSessionStorage).saveInflight(requireNotNull(sessionOwner), InflightDirection.OUTBOUND, record)
                }
            } catch (capacity: SessionOutboundCapacityExceededException) {
                forgetOutbound(record.messageId)
                throw capacity
            }
        }
        synchronized(outboundAdmissionLock) {
            // Reservation can precede another writer's commit. First-send order
            // follows durable acceptance, which is serialized by the writer lock.
            synchronized(session.inflightMessages) {
                session.inflightMessages.remove(record.messageId)
                session.inflightMessages[record.messageId] = record
            }
            outboundSendStates.remove(record.messageId)
            outboundSendStates[record.messageId] = OutboundSendState.QUEUED
        }
    }

    private suspend fun writeUntrackedOutboundLocked(
        topic: String, frozen: MqttPublishMessage, qos: MqttQoS, isDup: Boolean, isRetain: Boolean, expiresAtMillis: Long?
    ): Int {
        ensureOutboundTransport()
        val sendAt = System.currentTimeMillis()
        if (expiresAtMillis != null && expiresAtMillis <= sendAt) return 0
        val sendProperties = if (expiresAtMillis != null && protocolVersion == 5) {
            frozen.properties()?.copy()?.apply {
                setSingleIntegerProp(
                    MqttPropertyWrapper.MqttPropType.PUBLICATION_EXPIRY_INTERVAL,
                    ((expiresAtMillis - sendAt + 999) / 1_000).toInt()
                )
            }
        } else frozen.properties()
        val written = endpoint.publish(topic, frozen.payload(), qos, isDup, isRetain, 0, sendProperties).coAwait()
        com.wind.taiyi.verticles.sharding.DistributionStats.recordMqttPublishDone()
        return written
    }

    private fun fitsOutboundPublish(topic: String, qos: MqttQoS, message: MqttPublishMessage, properties: MqttProperties?): Boolean {
        val maximum = peerMaximumPacketSize ?: return true
        return MqttPropertiesCodec.publishPacketSize(topic, qos != MqttQoS.AT_MOST_ONCE, message.payload().length(), properties) <= maximum
    }

    internal fun subscriptionAckExceedsPeerLimit(filterCount: Int): Boolean {
        val maximum = peerMaximumPacketSize ?: return false
        return MqttPropertiesCodec.minimumSubscriptionAckPacketSize(filterCount) > maximum
    }

    /**
     * Start the event processor
     * Each client starts a coroutine as an event processor.
     */
    fun startEventProcessor(handler: suspend (client: MqttClient, event: ClientEvent) -> Unit) {
        // Launch dedicated message processing coroutine
        synchronized(lifecycleLock) {
            check(!resourcesClosed && clientScope.isActive) { "A closed client cannot restart its event processor" }
            ownerEventHandler = handler
            eventProcessorJob = clientScope.launch {
                var carriedEvent: ClientEvent? = null
                try {
                    while (true) {
                        if (carriedEvent != null) {
                            // A terminal empty channel cannot yield another event here.
                            // Keep normal close() draining, but discard prefetched work on cancel.
                            @OptIn(DelicateCoroutinesApi::class)
                            val terminal = eventChannel.isClosedForReceive
                            if (terminal) {
                                val cause = eventChannel.tryReceive().exceptionOrNull()
                                if (cause is CancellationException) throw cause
                            }
                        }
                        val event = carriedEvent ?: eventChannel.receiveCatching().let { received ->
                            received.exceptionOrNull()?.let { throw it }
                            received.getOrNull()
                        } ?: break
                        carriedEvent = null
                        var acknowledgements: MutableList<ClientEvent>? = null
                        var pubRelIds: MutableList<Int>? = null
                        var qos2Publishes: MutableList<ClientEvent.Publish>? = null
                        try {
                            // Unaccepted PUBLISH packets can be retried by the peer. A closed
                            // transport must not fan them out while decoded ACKs await Close.
                            if (event is ClientEvent.Publish && outboundWriteFailure.get() != null) {
                                currentCoroutineContext().ensureActive()
                                continue
                            }
                            if (event.isOutboundAcknowledgement()) {
                                for (index in 1 until OUTBOUND_ACKNOWLEDGEMENT_BATCH_SIZE) {
                                    val next = eventChannel.tryReceive().getOrNull() ?: break
                                    if (!next.isOutboundAcknowledgement()) {
                                        carriedEvent = next
                                        break
                                    }
                                    val batch = acknowledgements ?: arrayListOf(event).also { acknowledgements = it }
                                    batch.add(next)
                                }
                            } else if (event is ClientEvent.PubRel) {
                                for (index in 1 until INBOUND_PUBREL_BATCH_SIZE) {
                                    val next = eventChannel.tryReceive().getOrNull() ?: break
                                    if (next !is ClientEvent.PubRel) {
                                        carriedEvent = next
                                        break
                                    }
                                    val batch = pubRelIds ?: arrayListOf(event.messageId).also { pubRelIds = it }
                                    batch.add(next.messageId)
                                }
                            } else if (event is ClientEvent.Publish && event.message.qosLevel() == MqttQoS.EXACTLY_ONCE && !event.message.isDup) {
                                for (index in 1 until INBOUND_QOS2_PUBLISH_BATCH_SIZE) {
                                    val next = eventChannel.tryReceive().getOrNull() ?: break
                                    if (next !is ClientEvent.Publish || next.message.qosLevel() != MqttQoS.EXACTLY_ONCE || next.message.isDup) {
                                        carriedEvent = next
                                        break
                                    }
                                    val batch = qos2Publishes ?: arrayListOf(event).also { qos2Publishes = it }
                                    batch.add(next)
                                }
                            }
                            // Adjacent outbound ACKs, inbound PUBRELs, or non-dup QoS 2 PUBLISHes
                            // share a lock/transaction without overtaking any other event type.
                            val ackBatch = acknowledgements
                            val pubRelBatch = pubRelIds
                            val qos2Batch = qos2Publishes
                            val dispatchedEvent = when {
                                ackBatch != null -> ClientEvent.OutboundAcknowledgements(ackBatch)
                                pubRelBatch != null -> ClientEvent.InboundPubRels(pubRelBatch)
                                qos2Batch != null -> ClientEvent.InboundQos2Publishes(qos2Batch)
                                else -> event
                            }
                            handler(this@MqttClient, dispatchedEvent)
                            currentCoroutineContext().ensureActive()
                        } catch (failure: Throwable) {
                            // Seal before returning credits, including self-thrown
                            // cancellation while the actor's Job is still active.
                            inboundFlowControl?.sealReading()
                            throw failure
                        } finally {
                            val completedCount = acknowledgements?.size ?: pubRelIds?.size ?: qos2Publishes?.size ?: 1
                            repeat(completedCount) { completeClientEvent() }
                        }
                    }
                } catch (e: CancellationException) {
                    logger.debug("Client: {} - Event processor cancelled", clientId)
                    throw e
                } catch (e: Exception) {
                    logger.error("Client: $clientId - Event processor failed unexpectedly", e)
                } finally {
                    inboundFlowControl?.sealReading()
                    eventChannel.cancel()
                    if (carriedEvent != null) {
                        completeClientEvent()
                        carriedEvent = null
                    }
                    val needsTermination = synchronized(lifecycleLock) {
                        !resourcesClosed && !terminationStarted.get() && !terminationFinished.isCompleted
                    }
                    if (needsTermination) {
                        // The closed channel cannot deliver a later socket Close.
                        // Finish through the same owned termination path.
                        withContext(NonCancellable) {
                            runCatching { handler(this@MqttClient, ClientEvent.Close) }
                                .onFailure {
                                    logger.error("Client: {} - Final termination failed after event processor exit", clientId, it)
                                }
                        }
                    }
                }
            }
        }
    }

    fun setupClientHandlers() {
        // Publish handler
        endpoint.publishHandler { message ->
            trySendEvent(ClientEvent.Publish(message))
        }

        // Subscribe handler
        endpoint.subscribeHandler { message ->
            trySendEvent(ClientEvent.Subscribe(message))
        }

        // Unsubscribe handler
        endpoint.unsubscribeHandler { message ->
            trySendEvent(ClientEvent.Unsubscribe(message ))
        }

        // QoS 1 PUBACK handler
        endpoint.publishAcknowledgeHandler { messageId ->
            trySendEvent(ClientEvent.PubAck(messageId))
        }

        // QoS 2 PUBREL handler
        endpoint.publishReleaseHandler { messageId ->
            trySendEvent(ClientEvent.PubRel(messageId))
        }

        // QoS 2 PUBREC handler
        endpoint.publishReceivedMessageHandler { message ->
            trySendEvent(ClientEvent.PubRec(message.messageId(), message.code().value().toInt() and 0xFF))
        }

        // QoS 2 PUBCOMP handler
        endpoint.publishCompletionHandler { messageId ->
            trySendEvent(ClientEvent.PubComp(messageId))
        }

        // Disconnect handler
        endpoint.disconnectMessageHandler { message ->
            // Vert.x closes after this callback, ahead of its later socket close callback.
            endpointClosed.set(true)
            val expiry = message.properties()?.getSessionExpiryInterval()?.let(Integer::toUnsignedLong)
            if (requestedSessionExpiryIntervalSeconds == 0L && expiry != null && expiry > 0L) {
                endpoint.disconnect(MqttDisconnectReasonCode.PROTOCOL_ERROR, null)
                trySendEvent(ClientEvent.Close)
                return@disconnectMessageHandler
            }
            finalSessionExpiryIntervalSeconds = expiry
            val cause = when (message.code()) {
                MqttDisconnectReasonCode.NORMAL -> SessionTerminationCause.NORMAL_DISCONNECT
                MqttDisconnectReasonCode.WITH_WILL_MESSAGE -> SessionTerminationCause.DISCONNECT_WITH_WILL
                else -> SessionTerminationCause.CONNECTION_LOST
            }
            protocolDisconnectCause.compareAndSet(null, cause)
            gracefulDisconnect.set(terminationCause == SessionTerminationCause.NORMAL_DISCONNECT)
            trySendEvent(ClientEvent.Disconnect("Client actively disconnected"))
        }

        // Close handler
        endpoint.closeHandler {
            markTransportClosed()
            trySendEvent(ClientEvent.Close)
        }
    }

    /**
     * Attempt to send event to client event channel
     * Core logic: First validate rate limiting → then send event
     */
    private fun trySendEvent(event: ClientEvent) {
        // Core event rate limit validation
        if (!validateCoreEventRateLimit(event)) {
            return // Rate limit validation failed, return directly (event rejected)
        }

        // 2. Rate limit passed or non-core event: send to event channel
        val sendResult = synchronized(inboundPressureLock) {
            // Include the active handler: its storage/write may suspend while the
            // socket decodes another batch. Pause before the bounded channel fills.
            pendingClientEvents++
            if (pendingClientEvents >= inboundHighWaterMark && !inboundReadsPaused) {
                inboundReadsPaused = true
                inboundFlowControl?.pauseReading()
            }
            eventChannel.trySend(event).also { if (!it.isSuccess) completeClientEvent() }
        }
        when {
            sendResult.isSuccess -> Unit // Event sent successfully, no additional processing required
            sendResult.isClosed -> logger.debug("Client: $clientId - Event channel is closed.")
            sendResult.isFailure -> {
                // Keep capacity finite while the actor waits for storage or retained delivery.
                // Discard queued events while the current handler finishes before its final flush.
                logger.warn("Client: {} - Event channel capacity exhausted; closing connection", clientId)
                val cancellation = CancellationException("Client event channel capacity exhausted")
                inboundFlowControl?.sealReading()
                eventChannel.cancel(cancellation)
                val processor = synchronized(lifecycleLock) { eventProcessorJob }
                runCatching { closeEndpoint() }
                    .onFailure { logger.warn("Client: {} - Failed to close overloaded connection", clientId, it) }
                if (processor == null) closeResources()
            }
        }
    }

    private fun completeClientEvent() {
        synchronized(inboundPressureLock) {
            check(pendingClientEvents > 0) { "Client event completed without admission" }
            pendingClientEvents--
            if (pendingClientEvents <= inboundHighWaterMark / 2 && inboundReadsPaused) {
                inboundReadsPaused = false
                inboundFlowControl?.resumeReading()
            }
        }
    }


    /**
     * Core event rate limiting validation
     * @return true: validation passed; false: validation failed (event rejected)
     */
    private fun validateCoreEventRateLimit(event: ClientEvent): Boolean {
        // Non-core events pass directly (early return to reduce nesting)
        if (!event.isCore()) {
            return true
        }

        // Core event: attempt to acquire token (rate limiting validation)
        if (rateLimiter.tryAcquire()) {
            return true // Sufficient tokens, validation passed
        }

        // Insufficient tokens, warning log
        logger.warn(
            "Client: $clientId - Core event rejected (rate limit exceeded, " +
            "reject count: ${rateLimiter.getConsecutiveRejectCount()}, " +
            "max allowed: ${rateLimiter.getMaxTokensPerSecond()} msg/s)."
        )

        // Disconnect client when threshold is reached
        if (rateLimiter.isExceedRejectThreshold()) {
            disconnectDueToRateLimit()
        }

        return false // Validation failed
    }


    private fun disconnectDueToRateLimit() {
        val maxRate = rateLimiter.getMaxTokensPerSecond()
        val reasonString = "Message rate exceeded (max allowed: $maxRate msg/s)"
        val reasonCode = MqttDisconnectReasonCode.MESSAGE_RATE_TOO_HIGH

        try {
            if (endpoint.isConnected) {
                val properties = if (protocolVersion == 5) MqttProperties().apply {
                    setSingleStringProp(MqttPropertyWrapper.MqttPropType.REASON_STRING, reasonString)
                } else null
                endpoint.disconnect(reasonCode, properties)
            }

            trySendEvent(ClientEvent.Close)

            logger.warn("Client: $clientId - Disconnected due to rate limit: $reasonString")
        } catch (e: Exception) {
            logger.error("client: $clientId - Failed to disconnect (rate limit)", e)
        }
    }

}




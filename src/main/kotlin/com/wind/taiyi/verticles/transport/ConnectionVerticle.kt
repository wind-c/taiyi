package com.wind.taiyi.verticles.transport

import com.wind.taiyi.Application
import com.wind.taiyi.utils.configureTls
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.CoroutineEventBusSupport
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.impl.PathAwareMqttServer
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.eventbus.Message
import io.vertx.core.json.JsonObject
import org.slf4j.LoggerFactory
import com.wind.taiyi.common.*
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerChain
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.verticles.transport.handler.connect.ClientCreateHandler
import com.wind.taiyi.verticles.transport.handler.connect.ConnectAuthHandler
import com.wind.taiyi.verticles.transport.handler.connect.ConnectMessage
import com.wind.taiyi.verticles.transport.handler.connect.DeviceInfoSaveHandler
import kotlinx.coroutines.launch
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.sync.Semaphore
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import com.wind.taiyi.utils.awaitStorageOperation

/**
 * Handles MQTT client connections and local message distribution
 * Uses MqttClient.kt's built-in session management
 */
class ConnectionVerticle : CoroutineVerticle(), CoroutineEventBusSupport {
    private companion object {
        const val MAX_MANAGEMENT_TERMINATIONS = 32
    }

    private val logger = LoggerFactory.getLogger(ConnectionVerticle::class.java)

    // Client management
    private var clientManager = Application.clientManager
    // Storage manager
    private var storageManager = Application.storageManager
    // MQTT Config
    private var mqttConfig = Application.config.mqtt
    // Authentication and authorization manager
    private var authManager = AuthManager(storageManager, mqttConfig.maxClientIdLength)
    private val nodeId = Application.nodeId
    private val nodeBootId = storageManager.nodeBootId
    private lateinit var managementJob: Job
    private val managementConsumers = mutableListOf<MessageConsumer<String>>()
    private val managementTerminations = Semaphore(MAX_MANAGEMENT_TERMINATIONS)

    // MQTT server
    private lateinit var mqttServer: MqttServer
    private lateinit var webSocketServer: MqttServer

    // MQTT message handler
    private lateinit var mqttMessageProcessor: MqttMessageProcessor

    private lateinit var connectHandlerChain: HandlerChain<ConnectMessage>
    private val ownedClients = ConcurrentHashMap.newKeySet<MqttClient>()
    private lateinit var handshakeScope: CoroutineScope
    private lateinit var backgroundScope: CoroutineScope
    @Volatile private var stopping = false

    override suspend fun start() {
        logger.info("Starting ConnectionVerticle...")
        handshakeScope = CoroutineScope(coroutineContext + SupervisorJob(coroutineContext.job))
        backgroundScope = CoroutineScope(coroutineContext + SupervisorJob(coroutineContext.job))
        managementJob = SupervisorJob(coroutineContext.job)

        try {
            startServers()
        } catch (failure: Exception) {
            val cleanup = runCatching { stop() }.exceptionOrNull()
            coroutineContext.job.cancel()
            if (cleanup != null) {
                throw IllegalStateException("Failed to start MQTT connection deployment", failure).apply {
                    addSuppressed(cleanup)
                }
            }
            throw failure
        }
    }

    private suspend fun startServers() {
        val pathErrors = mqttConfig.websocket.validationErrors()
        require(pathErrors.isEmpty()) { pathErrors.joinToString("; ") }

        // Create MQTT message handler FIRST before accepting any connections
        mqttMessageProcessor = MqttMessageProcessor(
            vertx,
            clientManager,
            authManager,
            storageManager,
            mqttConfig,
            backgroundScope
        )

        if (!Application.config.vertx.cluster.enabled) {
            mqttMessageProcessor.subTreeManager.initialize()
        }

        // Connect handler chain: assembled in the order of "Authentication → Create client → Save device info"
        connectHandlerChain = HandlerChain<ConnectMessage>(
            MessageType.CONNECT,
            mutableListOf(
                ConnectAuthHandler(authManager, mqttConfig),
                ClientCreateHandler(vertx, authManager, mqttConfig, mqttMessageProcessor.subTreeManager,
                    onClientCreated = ::trackClient,
                    clientManager = clientManager,
                    onClientAccepted = mqttMessageProcessor::handleClientConnected,
                    handler = ::handleClientEvent),
                DeviceInfoSaveHandler(storageManager)
            )
        )

        // Register management and ACL consumers before accepting MQTT connections.
        setupEventBusConsumers()

        // Setup TCP MQTT server
        setupTcpMqttServer()

        // Setup WebSocket MQTT server
        setupWebSocketMqttServer()

        logger.info("ConnectionVerticle started successfully")
    }

    override suspend fun stop() {
        logger.info("Stopping ConnectionVerticle...")

        stopping = true
        // Keep references even when cancellation completes a pending handshake or an actor.
        val clientsToClose = ownedClients.toMutableSet()
        withContext(NonCancellable) {
            val failures = mutableListOf<Exception>()
            suspend fun finish(action: suspend () -> Unit) {
                try {
                    action()
                } catch (e: Exception) {
                    failures.add(e)
                }
            }
            managementConsumers.forEach { consumer -> finish { consumer.unregister().coAwait() } }
            managementConsumers.clear()
            if (::managementJob.isInitialized) finish { managementJob.cancelAndJoin() }
            // An accepted CONNECT may still be saving its online record. Finish that write
            // before closing sockets and persisting the final offline state.
            if (::handshakeScope.isInitialized) finish { handshakeScope.coroutineContext.job.cancelAndJoin() }
            // A previously admitted handshake may have finished while management commands
            // drained. Preserve the first set and include every runtime accepted since then.
            clientsToClose.addAll(ownedClients)
            if (::mqttServer.isInitialized) finish { mqttServer.close().coAwait() }
            if (::webSocketServer.isInitialized) finish { webSocketServer.close().coAwait() }
            if (::mqttMessageProcessor.isInitialized) {
                finish { clientManager.closeClients(clientsToClose, mqttMessageProcessor::handleClientClose) }
                finish { mqttMessageProcessor.clear().coAwait() }
            }
            if (::backgroundScope.isInitialized) finish { backgroundScope.coroutineContext.job.cancelAndJoin() }
            if (failures.isNotEmpty()) {
                throw IllegalStateException("Failed to stop MQTT connection deployment", failures.first()).apply {
                    failures.drop(1).forEach { addSuppressed(it) }
                }
            }
        }
        logger.info("ConnectionVerticle stopped successfully")
    }

    private fun trackClient(client: MqttClient) {
        ownedClients.add(client)
        client.clientScope.coroutineContext.job.invokeOnCompletion { ownedClients.remove(client) }
    }

    private fun acceptEndpoint(endpoint: MqttEndpoint, inboundFlowControl: MqttInboundFlowControl) {
        if (stopping) {
            inboundFlowControl.sealReading()
            endpoint.close()
            return
        }
        // A coalesced packet must wait until the asynchronous CONNECT chain accepts.
        inboundFlowControl.pauseReading()
        val admission = clientManager.tryAcquireConnection()
        if (admission == null) {
            inboundFlowControl.sealReading()
            runCatching { endpoint.reject(authManager.getServerUnavailableCode(endpoint.protocolVersion())) }
                .onFailure {
                    logger.warn("Failed to reject excess MQTT connection", it)
                    closePendingEndpoint(endpoint, inboundFlowControl)
                }
            return
        }
        val started = AtomicBoolean(false)
        val handshake = handshakeScope.launch {
            started.set(true)
            handleClientConnection(ConnectMessage(endpoint, admission, inboundFlowControl))
        }
        handshake.invokeOnCompletion {
            // A cancelled dispatcher may never run the coroutine body or its finally block.
            if (!started.get()) closePendingEndpoint(endpoint, inboundFlowControl)
            admission.finishHandshake()
        }
    }

    private fun closePendingEndpoint(endpoint: MqttEndpoint, inboundFlowControl: MqttInboundFlowControl?) {
        inboundFlowControl?.sealReading()
        runCatching { endpoint.close() }
            .onFailure { logger.warn("Failed to close pending MQTT connection", it) }
    }

    private fun connectionTimeoutMillis(): Long =
        mqttConfig.connectionTimeout.toLong().takeIf { it > 0 } ?: MqttDefaults.CONNECTION_TIMEOUT.toLong()

    // Vert.x expects seconds for the idle timeout before receiving a complete CONNECT.
    private fun connectIdleTimeoutSeconds(): Int = ((connectionTimeoutMillis() + 999) / 1_000).toInt()

    private suspend fun setupTcpMqttServer() {
        val receiveBufferSize = maxOf(mqttConfig.tcp.receiveBufferSize, mqttConfig.maxMessageSize)
        val sendBufferSize = maxOf(mqttConfig.tcp.sendBufferSize, mqttConfig.maxMessageSize)

        val options = MqttServerOptions().apply {
            port = mqttConfig.tcp.port
            host = mqttConfig.tcp.host
            maxMessageSize = mqttConfig.maxMessageSize
            maxClientIdLength = mqttConfig.maxClientIdLength
            timeoutOnConnect = connectIdleTimeoutSeconds()
            // 显式设置 TCP 缓冲：默认使用操作系统值（Linux 通常 64KB），
            // 在高并发小包场景下易成为吞吐瓶颈
            if (receiveBufferSize > 0) {
                setReceiveBufferSize(receiveBufferSize)
            }
            if (sendBufferSize > 0) {
                setSendBufferSize(sendBufferSize)
            }
        }

        options.configureTls(mqttConfig.tcp.ssl)
        mqttServer = PathAwareMqttServer(vertx, options, mqttConfig.websocket.path, mqttConfig.maxTopicAlias)
            .inboundEndpointHandler(::acceptEndpoint)
        // 必须显式传 host：无参 listen() 内部只取 options.getPort()，会丢弃 options.host，
        // 导致实际绑定 127.0.0.1，Docker/K8s 端口转发无法访问
        mqttServer.listen(options.port, options.host).coAwait()
        logger.info("TCP MQTT server listening on ${options.host}:${options.port}")
    }

    private suspend fun setupWebSocketMqttServer() {
        val receiveBufferSize = maxOf(mqttConfig.tcp.receiveBufferSize, mqttConfig.maxMessageSize)
        val sendBufferSize = maxOf(mqttConfig.tcp.sendBufferSize, mqttConfig.maxMessageSize)

        val options = MqttServerOptions().apply {
            port = mqttConfig.websocket.port
            host = mqttConfig.websocket.host
            maxMessageSize = mqttConfig.maxMessageSize
            maxClientIdLength = mqttConfig.maxClientIdLength
            timeoutOnConnect = connectIdleTimeoutSeconds()
            isUseWebSocket = true
            // 同 TCP 端点：显式设置 TCP 缓冲
            if (receiveBufferSize > 0) {
                setReceiveBufferSize(receiveBufferSize)
            }
            if (sendBufferSize > 0) {
                setSendBufferSize(sendBufferSize)
            }
        }

        options.configureTls(mqttConfig.websocket.ssl)
        webSocketServer = PathAwareMqttServer(vertx, options, mqttConfig.websocket.path, mqttConfig.maxTopicAlias)
            .inboundEndpointHandler(::acceptEndpoint)
        // 同 TCP：显式传 host，避免被绑定到 127.0.0.1
        webSocketServer.listen(options.port, options.host).coAwait()
        logger.info("WebSocket MQTT server listening on ${options.host}:${options.port}")
    }

    private suspend fun setupEventBusConsumers() {
        managementConsumers += vertx.eventBus().coConsumer<String>(EventBusAddress.clientStatusAddr(nodeId), managementJob) { message ->
            if (stopping) {
                message.fail(503, "Connection management is stopping")
            } else {
                val client = message.body()?.let(clientManager::getClient)
                if (client != null && !SessionOwnerHeaders.matches(message.headers(), client.sessionOwner)) {
                    message.fail(404, "Requested connection is no longer current")
                    return@coConsumer
                }
                message.reply(JsonObject().put("clientId", message.body())
                    .put("online", client != null && client.hasStartedEventProcessor && client.isConnected())
                    .apply { if (client != null) put("connectedAt", client.createdAt) })
            }
        }
        // Consumer for client kick requests
        managementConsumers += vertx.eventBus().coConsumer<String>(EventBusAddress.clientKickAddr(nodeId), managementJob) { message ->
            if (stopping) {
                message.fail(503, "Connection management is stopping")
                return@coConsumer
            }
            val client = message.body()?.let(clientManager::getClient)
            if (client == null) {
                message.fail(404, "Client is not connected")
            } else if (!SessionOwnerHeaders.matches(message.headers(), client.sessionOwner)) {
                message.fail(404, "Requested connection is no longer current")
            } else if (!client.hasStartedEventProcessor) {
                message.fail(503, "Connection is still being established")
            } else if (!managementTerminations.tryAcquire()) {
                message.fail(503, "Connection management capacity is exhausted")
            } else {
                try {
                    client.terminateAndJoin()
                    currentCoroutineContext().ensureActive()
                    message.reply(true)
                } catch (cancelled: CancellationException) {
                    message.fail(503, "Connection management is stopping")
                } catch (failure: Exception) {
                    logger.error("Client: {} - Management termination failed", client.clientId, failure)
                    message.fail(500, "Client termination failed")
                } finally {
                    // A caller timeout cannot release capacity while physical termination is still running.
                    managementTerminations.release()
                }
            }
        }
        managementConsumers += vertx.eventBus().coConsumer<String>(
            EventBusAddress.sessionHandoffAddr(nodeId, nodeBootId), managementJob
        ) { message -> handleSessionHandoff(message) }
        // Consumer for publish ACL cache invalidation.
        // ACL rules live in the shared Ignite cache, so a rule change on any node must
        // invalidate the permission cache on every node (otherwise stale allow/deny
        // decisions would be reused until the client reconnects).
        managementConsumers += vertx.eventBus().coConsumer<String>(EventBusAddress.ACL_CACHE_INVALIDATE, managementJob) { message ->
            val clientId = message.body()
            authManager.clearPublishAclCache(clientId)
        }
        managementConsumers.forEach { it.completion().coAwait() }
    }

    private suspend fun handleSessionHandoff(message: Message<String>) {
        if (stopping) {
            message.fail(503, "Connection management is stopping")
            return
        }
        val owner = runCatching { SessionOwnerHeaders.read(message.headers()) }.getOrElse {
            message.fail(400, "A complete connection owner is required")
            return
        }
        if (owner.clientId != message.body() || owner.nodeId != nodeId || owner.nodeBootId != nodeBootId) {
            message.fail(409, "Requested connection belongs to another node incarnation")
            return
        }
        if (!managementTerminations.tryAcquire()) {
            message.fail(503, "Connection management capacity is exhausted")
            return
        }
        try {
            val completed = clientManager.withSessionPreparation(owner.clientId) {
                val client = clientManager.getClient(owner.clientId)
                if (client == null) {
                    // Absence from the runtime map alone is not a close acknowledgement.
                    awaitStorageOperation { storageManager.ownedSessionStorage.hasCompletedDisconnection(owner) }
                } else if (client.sessionOwner != owner) {
                    false
                } else {
                    client.terminateAndJoin { mqttMessageProcessor.handleClientClose(client) }
                    true
                }
            }
            currentCoroutineContext().ensureActive()
            if (completed) message.reply(true)
            else message.fail(409, "Requested connection has not completed its handoff")
        } catch (cancelled: CancellationException) {
            message.fail(503, "Connection management is stopping")
            throw cancelled
        } catch (failure: Exception) {
            logger.error("Client: {} - Session handoff failed", owner.clientId, failure)
            message.fail(500, "Session handoff failed")
        } finally {
            managementTerminations.release()
        }
    }

    private suspend fun handleClientConnection(message: ConnectMessage) {
        val endpoint = message.endpoint
        val clientId = endpoint.clientIdentifier()
        try {
            val handshakeJob = currentCoroutineContext().job
            endpoint.closeHandler {
                message.inboundFlowControl?.sealReading()
                handshakeJob.cancel(CancellationException("Connection closed during authentication"))
            }
            withTimeout(connectionTimeoutMillis()) {
                // Start the connection processing chain
                connectHandlerChain.execute(ChainContext(null, message))
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Client: $clientId - Failed to handle connection", e)
            Application.metricsCollector?.incrementConnectionErrors()
        } finally {
            // A cancelled request can leave its physical activation running in the
            // session service. Keep this handshake owned until that operation finishes.
            withContext(NonCancellable) {
                clientManager.withSessionPreparation(clientId) { }
                if (message.admission?.hasClient != true && !message.rejected) {
                    closePendingEndpoint(endpoint, message.inboundFlowControl)
                }
            }
        }
    }

    /**
     * Handle client event (delegates to message handler)
     */
    private suspend fun handleClientEvent(client: MqttClient, event: ClientEvent) {
        try {
            when (event) {
                is ClientEvent.Publish -> mqttMessageProcessor.handlePublish(client, event.message, event.receivedAtMillis)
                is ClientEvent.Subscribe -> mqttMessageProcessor.handleSubscribe(client, event.message)
                is ClientEvent.Unsubscribe -> mqttMessageProcessor.handleUnsubscribe(client, event.message)
                is ClientEvent.PubAck -> mqttMessageProcessor.handlePubAck(client, event.messageId)
                is ClientEvent.PubRel -> mqttMessageProcessor.handlePubRel(client, event.messageId)
                is ClientEvent.PubRec -> mqttMessageProcessor.handlePubRec(client, event.messageId, event.reasonCode)
                is ClientEvent.PubComp -> mqttMessageProcessor.handlePubComp(client, event.messageId)
                is ClientEvent.OutboundAcknowledgements -> mqttMessageProcessor.handleOutboundAcknowledgements(client, event.events)
                is ClientEvent.InboundPubRels -> mqttMessageProcessor.handlePubRels(client, event.messageIds)
                is ClientEvent.InboundQos2Publishes -> mqttMessageProcessor.handleQos2PublishBatch(client, event.events)
                is ClientEvent.Disconnect -> mqttMessageProcessor.handleDisconnect(client, event.reason)
                ClientEvent.Close -> mqttMessageProcessor.handleClientClose(client)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (event is ClientEvent.Disconnect || event == ClientEvent.Close ||
                event.isOutboundAcknowledgement() || event is ClientEvent.OutboundAcknowledgements) throw e
            // Isolate event processing failures (doesn't affect other events)
            logger.error("Failed to process ${event.javaClass.simpleName} event for client ${client.clientId}", e)
        }
    }


}




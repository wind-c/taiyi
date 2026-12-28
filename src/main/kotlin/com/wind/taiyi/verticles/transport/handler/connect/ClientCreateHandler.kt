package com.wind.taiyi.verticles.transport.handler.connect

import com.wind.taiyi.Application
import com.wind.taiyi.codec.MqttPropertiesCodec
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientEvent
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.MqttDefaults
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.utils.MqttPropertyWrapper.setAssignedClientIdentifier
import com.wind.taiyi.utils.MqttPropertyWrapper.getMaximumPacketSize
import com.wind.taiyi.utils.MqttPropertyWrapper.setMaximumPacketSize
import com.wind.taiyi.utils.MqttPropertyWrapper.setReceiveMaximum
import com.wind.taiyi.utils.MqttPropertyWrapper.setTopicAliasMaximum
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import io.netty.handler.codec.mqtt.MqttConnectReturnCode
import io.netty.handler.codec.mqtt.MqttProperties
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.atomic.AtomicLong

/**
 * 创建客户端处理器
 */
class ClientCreateHandler(
    private val vertx: Vertx,
    private val authManager: AuthManager,
    private val mqttConfig: MqttServerConfig,
    private val subTreeManager: SubscriptionTreeManager,
    private val onClientCreated: (MqttClient) -> Unit = {},
    private val clientManager: ClientManager = Application.clientManager,
    private val onClientAccepted: (MqttClient) -> Unit = {},
    private val handler: suspend (client: MqttClient, event: ClientEvent) -> Unit
) : StepHandler<ConnectMessage>() {
    override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) {
        val endpoint = context.message.endpoint
        val clientId = endpoint.clientIdentifier()
        val protocolVersion = endpoint.protocolVersion()
        val connAckProperties = if (protocolVersion == 5) {
            val maximum = endpoint.connectProperties()?.getMaximumPacketSize()?.let(Integer::toUnsignedLong)
            val assignedId = clientId.takeIf { context.message.inboundFlowControl?.clientIdentifierAssigned == true }
            var properties = connAckProperties(assignedId, includeDefaults = true)
            if (maximum != null && MqttPropertiesCodec.connAckPacketSize(properties) > maximum) {
                properties = connAckProperties(assignedId, includeDefaults = false)
                if (MqttPropertiesCodec.connAckPacketSize(properties) > maximum) {
                    // Keep the current session intact when a successful CONNACK cannot fit.
                    context.terminate()
                    context.message.rejected = true
                    context.message.inboundFlowControl?.sealReading()
                    if (MqttPropertiesCodec.connAckPacketSize(MqttProperties.NO_PROPERTIES) <= maximum) {
                        endpoint.reject(MqttConnectReturnCode.CONNECTION_REFUSED_IMPLEMENTATION_SPECIFIC)
                    } else {
                        endpoint.close()
                    }
                    return
                }
            }
            properties
        } else null
        var client: MqttClient? = null
        var accepted = false
        val closedAt = AtomicLong(0)
        val handshakeJob = currentCoroutineContext().job

        suspend fun finishFailedConnection() = withContext(NonCancellable) {
            // A timed-out request may still own a physical activation worker. Wait before
            // deciding whether this connection acquired an owner that must be finalized.
            clientManager.withSessionPreparation(clientId) { }
            client?.let { current ->
                if (current.sessionOwner != null || current.hasStartedEventProcessor) {
                    current.terminateAndJoin { handler(current, ClientEvent.Close) }
                } else {
                    clientManager.removeClient(current)
                }
            }
        }

        try {
            // A transport may close while waiting for the old connection's final flush.
            endpoint.closeHandler {
                context.message.inboundFlowControl?.sealReading()
                val observedAt = System.currentTimeMillis()
                closedAt.compareAndSet(0, observedAt)
                client?.markTransportClosed(closedAt.get())
                handshakeJob.cancel(CancellationException("Connection closed during session preparation"))
            }
            val sessionPresent = withTimeout(connectionTimeoutMillis()) {
                val created = clientManager.createClientAfterTermination(endpoint, vertx, context.message.inboundFlowControl) { old ->
                    handler(old, ClientEvent.Close)
                }
                // Keep cleanup able to see the new runtime if this timeout expires on return.
                client = created
                closedAt.get().takeIf { it != 0L }?.let(created::markTransportClosed)
                context.message.admission?.attachClient(created)
                onClientCreated(created)
                prepareSession(created)
            }
            val connectedClient = requireNotNull(client)
            currentCoroutineContext().ensureActive()
            check(clientManager.getClient(clientId) === connectedClient && connectedClient.clientScope.isActive) {
                "Connection replaced during session preparation"
            }
            check(closedAt.get() == 0L) { "Transport closed during session preparation" }

            connectedClient.sessionMutationMutex.withLock {
                currentCoroutineContext().ensureActive()
                check(clientManager.getClient(clientId) === connectedClient && connectedClient.clientScope.isActive && closedAt.get() == 0L) {
                    "Connection replaced or closed before acceptance"
                }
                val owner = requireNotNull(connectedClient.sessionOwner) { "CONNACK requires an activated session owner" }
                // Closing uses this same mutation lock, so it cannot retire the route
                // and then have a still-running handshake publish that old route again.
                connectedClient.startEventProcessor(handler)
                connectedClient.setupClientHandlers()
                subTreeManager.restore(owner, connectedClient.getSubscriptions().map { it.topicName() },
                    persistent = !Application.isCluster && connectedClient.requestedSessionExpiryIntervalSeconds > 0)

                if (connAckProperties != null) {
                    endpoint.accept(sessionPresent, connAckProperties)
                } else {
                    endpoint.accept(sessionPresent)
                }
                accepted = true
                connectedClient.markReadyForDelivery()
                onClientAccepted(connectedClient)
                context.message.inboundFlowControl?.resumeReading()
            }

            connectedClient.markConnectionMetricActive()

            // MQTT resumes unacknowledged exchanges only after CONNACK. The existing
            // owner writer preserves packet IDs and sends DUP PUBLISH or PUBREL by state.
            if (sessionPresent) connectedClient.resumePendingOutbound().coAwait()

            debug(clientId, "Connected successfully")
            // 继续执行下一个处理器
            next()

        } catch (e: CancellationException) {
            context.terminate()
            runCatching { finishFailedConnection() }.onFailure { e.addSuppressed(it) }
            if (closedAt.get() == 0L) runCatching { client?.closeEndpoint() ?: endpoint.close() }
                .onFailure { e.addSuppressed(it) }
            throw e
        } catch (e: Exception) {
            context.terminate()
            runCatching { finishFailedConnection() }.onFailure { e.addSuppressed(it) }
            error(clientId, "Failed to handle connection", e)
            if (closedAt.get() == 0L) {
                if (accepted || client?.sessionOwner != null) client?.closeEndpoint() ?: endpoint.close()
                else {
                    endpoint.reject(authManager.getServerUnavailableCode(protocolVersion))
                    context.message.rejected = true
                }
            }
        }
    }

    private fun connAckProperties(assignedId: String?, includeDefaults: Boolean): MqttProperties = MqttProperties().apply {
        setMaximumPacketSize(mqttConfig.maxMessageSize.takeIf { it > 0 } ?: MqttDefaults.MAX_MESSAGE_SIZE)
        val receiveMaximum = mqttConfig.maxReceivePending.takeIf { it > 0 } ?: MqttDefaults.RECEIVE_MAXIMUM
        if (includeDefaults || receiveMaximum != 65_535) {
            setReceiveMaximum(receiveMaximum)
        }
        if (includeDefaults || mqttConfig.maxTopicAlias != 0) {
            setTopicAliasMaximum(mqttConfig.maxTopicAlias)
        }
        assignedId?.let { setAssignedClientIdentifier(it) }
    }

    private suspend fun prepareSession(client: MqttClient): Boolean {
        return vertx.eventBus().request<Boolean>(
            EventBusAddress.MQTT_SESSION_PREPARE,
            client.clientId,
            DeliveryOptions().setLocalOnly(true)
                .setSendTimeout(connectionTimeoutMillis())
                .addHeader("taiyi.connectionId", client.connectionId)
        ).coAwait().body()
    }

    private fun connectionTimeoutMillis(): Long =
        mqttConfig.connectionTimeout.toLong().takeIf { it > 0 } ?: MqttDefaults.CONNECTION_TIMEOUT.toLong()

}

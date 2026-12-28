package com.wind.taiyi.verticles.transport.handler.subscribe

import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.storage.RetainedMessage
import com.wind.taiyi.storage.RetainedReplayPage
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.MqttPropertyWrapper.addSubscriptionIdentifier
import com.wind.taiyi.utils.MqttPropertyWrapper.copyWithoutSubscriptionIdentifiers
import com.wind.taiyi.utils.MqttPropertyWrapper.getSubscriptionId
import com.wind.taiyi.utils.awaitStorageOperation
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption.RetainedHandlingPolicy
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.codes.MqttSubAckReasonCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.withLock

/** Find the first replay page before SUBACK, then continue on the same connection. */
class SubscribeRetainedHandler(
    private val storageManager: StorageManager
) : StepHandler<MqttSubscribeMessage>() {

    override suspend fun handle(context: ChainContext<MqttSubscribeMessage>, next: suspend () -> Unit) {
        context as SubscribeChainContext
        val client = requireNotNull(context.client)
        val clientId = client.clientId
        currentCoroutineContext().ensureActive()

        val requests = replayRequests(client, context.validSubscriptions)
        val replay = try {
            prepareReplay(client, context, requests)
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: Exception) {
            currentCoroutineContext().ensureActive()
            if (!client.isConnected()) {
                context.terminate()
                return
            }
            if (failure is BlockingTaskRejectedException) {
                warn(clientId, "Retained replay capacity exhausted")
                reject(context, MqttSubAckReasonCode.QUOTA_EXCEEDED, "Retained replay capacity exhausted")
            } else {
                error(clientId, "Retained replay query failed", failure)
                reject(context, MqttSubAckReasonCode.IMPLEMENTATION_SPECIFIC_ERROR, "Retained replay unavailable")
            }
            return
        }

        currentCoroutineContext().ensureActive()
        if (!client.isConnected()) {
            context.terminate()
            return
        }
        if (replay != null && client.hasRetainedReplay()) {
            reject(context, MqttSubAckReasonCode.QUOTA_EXCEEDED, "Retained replay already in progress")
            return
        }
        next()
        if (replay == null || context.isTerminated() || context.isDeferred()) return

        try {
            replay.send(inEvent = true)
            if (replay.hasRemaining) {
                // The event processor must be free to handle the ACK that opens the window.
                client.startRetainedReplay {
                    try {
                        replay.send(inEvent = false)
                    } catch (cancelled: CancellationException) {
                        throw cancelled
                    } catch (failure: Exception) {
                        error(clientId, "Retained replay continuation failed", failure)
                        client.closeEndpoint()
                    }
                }
            }
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: Exception) {
            context.terminate()
            error(clientId, "Retained replay failed", failure)
            client.closeEndpoint()
        }
    }

    private fun reject(context: SubscribeChainContext, code: MqttSubAckReasonCode, reason: String) {
        context.rejectAcceptedSubscriptions(code, reason)
        context.subscribeAcknowledge()
        context.terminate()
    }

    private fun replayRequests(client: MqttClient, subscriptions: List<MqttTopicSubscription>): List<ReplayRequest> {
        val latest = subscriptions.associateBy { it.topicName() }
        val acceptedFilters = hashSetOf<String>()
        return subscriptions.mapNotNull { subscription ->
            val filter = subscription.topicName()
            val alreadyAccepted = !acceptedFilters.add(filter)
            if (shouldReplay(client, subscription, alreadyAccepted)) {
                ReplayRequest(subscription, latest.getValue(filter))
            } else null
        }
    }

    private suspend fun prepareReplay(
        client: MqttClient, context: SubscribeChainContext, requests: List<ReplayRequest>
    ): Replay? {
        for (index in requests.indices) {
            val page = readPage(requests[index].filter, null)
            if (page.messages.isEmpty() && page.nextTopic == null) continue
            val subscriptionId = if (client.protocolVersion == 5) context.message.properties()?.getSubscriptionId() else null
            // The remaining filters share the post-SUBACK page loop.
            return Replay(client, requests.subList(index, requests.size), subscriptionId, page)
        }
        return null
    }

    private class ReplayRequest(val requested: MqttTopicSubscription, val committed: MqttTopicSubscription) {
        val filter: String get() = requested.topicName()
    }

    private inner class Replay(
        private val client: MqttClient,
        private val requests: List<ReplayRequest>,
        private val subscriptionId: Int?,
        firstPage: RetainedReplayPage
    ) {
        private var requestIndex = 0
        private var messageIndex = 0
        private var afterTopic: String? = null
        private var page: RetainedReplayPage? = firstPage

        val hasRemaining: Boolean get() = requestIndex < requests.size

        suspend fun send(inEvent: Boolean) {
            while (hasRemaining) {
                currentCoroutineContext().ensureActive()
                val request = requests[requestIndex]
                if (!inEvent && !client.sessionMutationMutex.withLock { isCurrent(request) }) {
                    finishFilter()
                    continue
                }
                val batch = page ?: readPage(request.filter, afterTopic, waitForCapacity = !inEvent).also { page = it }
                while (messageIndex < batch.messages.size) {
                    val retained = batch.messages[messageIndex]
                    if (inEvent) {
                        if (trySend(request, retained) != null) return
                    } else if (!sendWhenReady(request, retained)) {
                        finishFilter()
                        break
                    }
                    messageIndex++
                }
                if (page == null) continue // The subscription was removed or replaced.
                page = null
                messageIndex = 0
                afterTopic = batch.nextTopic
                if (afterTopic == null) {
                    requestIndex++
                }
                if (inEvent) return
            }
        }

        private fun finishFilter() {
            page = null
            messageIndex = 0
            afterTopic = null
            requestIndex++
        }

        private fun isCurrent(request: ReplayRequest): Boolean =
            client.getSubscription(request.filter) === request.committed

        private suspend fun sendWhenReady(request: ReplayRequest, retained: RetainedMessage): Boolean {
            while (true) {
                val wait = client.sessionMutationMutex.withLock {
                    if (!isCurrent(request)) return false
                    val capacity = trySend(request, retained) ?: return true
                    capacity to client.retainedSubscriptionChanged()
                }
                select<Unit> {
                    wait.first.onAwait { }
                    wait.second.onAwait { }
                }
            }
        }

        private suspend fun trySend(request: ReplayRequest, retained: RetainedMessage): Deferred<Unit>? {
            currentCoroutineContext().ensureActive()
            val message = retained.message
            val effectiveQos = MqttQoS.valueOf(minOf(request.requested.qualityOfService().value(), message.qosLevel().value()))
            val properties = if (client.protocolVersion == 5) {
                (message.properties()?.copyWithoutSubscriptionIdentifiers() ?: MqttProperties()).apply {
                    subscriptionId?.let { addSubscriptionIdentifier(it) }
                }
            } else null
            return client.tryPublishRetainedReplay(message, effectiveQos, properties, retained.expiresAtMillis).coAwait()
        }
    }

    private fun shouldReplay(client: MqttClient, subscription: MqttTopicSubscription, alreadyAccepted: Boolean): Boolean {
        if (client.protocolVersion != 5) return true
        return when (subscription.subscriptionOption()?.retainHandling()) {
            RetainedHandlingPolicy.SEND_AT_SUBSCRIBE_IF_NOT_YET_EXISTS ->
                !alreadyAccepted && client.getSubscription(subscription.topicName()) == null
            RetainedHandlingPolicy.DONT_SEND_AT_SUBSCRIBE -> false
            RetainedHandlingPolicy.SEND_AT_SUBSCRIBE, null -> true
        }
    }

    private suspend fun readPage(filter: String, afterTopic: String?, waitForCapacity: Boolean = false): RetainedReplayPage =
        awaitStorageOperation(waitForCapacity) {
            storageManager.retainedMessageStorage.readRetainedPage(filter, afterTopic, REPLAY_PAGE_SIZE)
        }

    private companion object {
        const val REPLAY_PAGE_SIZE = 16
    }
}

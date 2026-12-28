package com.wind.taiyi.verticles.transport.handler.subscribe

import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.utils.MqttPropertyWrapper.getSubscriptionId
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.awaitStorageOperation
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.codes.MqttSubAckReasonCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext

/**
 * 订阅保存处理器：仅保存Auth步骤筛选后的合法订阅项
 * 保存到订阅树、存储、会话
 */
class SubscribeSaveHandler(
    private val subTreeManager: SubscriptionTreeManager,
    private val storageManager: StorageManager
) : StepHandler<MqttSubscribeMessage>() {

    override suspend fun handle(context: ChainContext<MqttSubscribeMessage>, next: suspend () -> Unit) {
        context as SubscribeChainContext
        val client = requireNotNull(context.client)
        val message = context.message
        val validSubs = context.validSubscriptions.toList()
        val owner = requireNotNull(client.sessionOwner) { "Subscription requires an owned session" }
        val subscriptionId = if (client.protocolVersion == 5) message.properties()?.getSubscriptionId() else null
        val records = validSubs.map { subscription ->
            SubscriptionRecord.from(client.clientId, subscription).copy(
                nodeId = owner.nodeId, sessionOwner = owner, subscriptionIdentifier = subscriptionId
            )
        }
        currentCoroutineContext().ensureActive()
        val result = runCatching {
            withContext(NonCancellable) {
                awaitStorageOperation {
                    storageManager.ownedSessionStorage.subscribe(owner, records)
                }
                // Once storage succeeds, publish its local view before cancellation
                // can start final session persistence. This commit does not suspend.
                validSubs.forEach { subscription ->
                    val topicFilter = subscription.topicName()
                    val alreadySubscribed = client.session.subscriptions.containsKey(topicFilter)
                    client.addSubscription(subscription)
                    client.session.subscriptionIds.remove(topicFilter)
                    subscriptionId?.let { client.addSubscriptionId(topicFilter, it) }
                    subTreeManager.subscribe(owner, topicFilter,
                        persistent = !Application.isCluster && client.requestedSessionExpiryIntervalSeconds > 0)
                    if (!alreadySubscribed) Application.metricsCollector?.incrementSubscriptions()
                    debug(client.clientId, "Subscribed topic filter: $topicFilter (message: ${message.messageId()})")
                }
            }
        }
        currentCoroutineContext().ensureActive()
        try {
            result.exceptionOrNull()?.rethrowIfCancelledOrOverloaded()
            result.getOrThrow()
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (_: BlockingTaskRejectedException) {
            context.rejectAcceptedSubscriptions(MqttSubAckReasonCode.QUOTA_EXCEEDED, "Subscription storage capacity exhausted")
            context.terminate()
            context.subscribeAcknowledge()
            return
        } catch (failure: Exception) {
            context.validSubscriptions.clear()
            context.terminate()
            error(client.clientId, "Failed to save subscriptions", failure)
            client.closeEndpoint()
            return
        }
        next()
    }
}


package com.wind.taiyi.verticles.transport.handler.unsubscribe

import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.TopicMatcher
import com.wind.taiyi.utils.awaitStorageOperation
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import io.vertx.mqtt.messages.codes.MqttUnsubAckReasonCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext

internal const val UNSUBSCRIBE_REASON_CODES = "unsubscribeReasonCodes"

/**
 * 取消订阅移除处理器：仅移除Auth步骤筛选后的合法取消topics
 * 从订阅树、存储、会话中移除
 */
class UnsubscribeRemoveHandler(
    private val subTreeManager: SubscriptionTreeManager,
    private val storageManager: StorageManager
) : StepHandler<MqttUnsubscribeMessage>() {

    override suspend fun handle(context: ChainContext<MqttUnsubscribeMessage>, next: suspend () -> Unit) {
        val client = requireNotNull(context.client)
        val clientId = client.clientId
        val owner = requireNotNull(client.sessionOwner) { "Unsubscribe requires an owned session" }
        val validTopics = requireNotNull(context.getAttribute<Set<String>>("validTopics"))
        val reasons = mutableMapOf<String, MqttUnsubAckReasonCode>()
        context.message.topics().forEach { topic ->
            if (reasons.containsKey(topic)) return@forEach
            if (topic !in validTopics) {
                reasons[topic] = if (TopicMatcher.isValidTopicFilter(topic)) {
                    MqttUnsubAckReasonCode.NOT_AUTHORIZED
                } else {
                    MqttUnsubAckReasonCode.TOPIC_FILTER_INVALID
                }
                return@forEach
            }
            currentCoroutineContext().ensureActive()
            val existed = client.session.subscriptions.containsKey(topic)
            val result = runCatching {
                withContext(NonCancellable) {
                    awaitStorageOperation { storageManager.ownedSessionStorage.unsubscribe(owner, topic) }
                    val removed = client.removeSubscription(topic)
                    subTreeManager.unsubscribe(owner, topic, removePersistent = true)
                    if (removed != null) Application.metricsCollector?.decrementSubscriptions()
                }
            }
            currentCoroutineContext().ensureActive()
            try {
                result.exceptionOrNull()?.rethrowIfCancelledOrOverloaded()
                result.getOrThrow()
                reasons[topic] = if (existed) MqttUnsubAckReasonCode.SUCCESS else MqttUnsubAckReasonCode.NO_SUBSCRIPTION_EXISTED
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (_: BlockingTaskRejectedException) {
                if (client.protocolVersion != 5) {
                    context.terminate()
                    client.closeEndpoint()
                    return
                }
                reasons[topic] = MqttUnsubAckReasonCode.IMPLEMENTATION_SPECIFIC_ERROR
            } catch (failure: Exception) {
                context.terminate()
                error(clientId, "Failed to remove subscription: $topic", failure)
                client.closeEndpoint()
                return
            }
        }
        context.setAttribute(UNSUBSCRIBE_REASON_CODES, context.message.topics().map { reasons.getValue(it) })
        debug(clientId, "Unsubscribe storage results are ready (message: ${context.message.messageId()})")
        next()
    }
}


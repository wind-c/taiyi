package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.StaleSessionOwnerException
import com.wind.taiyi.codec.replyException
import com.wind.taiyi.codec.replyFailure
import com.wind.taiyi.codec.replySuccess
import com.wind.taiyi.common.EventBusAddress
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.Message
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.CoroutineEventBusSupport
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory

/**
 * 分片事件总线处理器
 * 负责处理所有事件总线相关的通信
 */
class ShardingEventBusProcessor(
    private val vertx: Vertx,
    private val currentNodeId: String,
    private val coroutineScope: CoroutineScope,
    private val treeManager: ShardingTreeManager
) : CoroutineEventBusSupport {
    private val requestJob = SupervisorJob(coroutineScope.coroutineContext[Job])
    override val coroutineContext = coroutineScope.coroutineContext + requestJob
    private val logger = LoggerFactory.getLogger(ShardingEventBusProcessor::class.java)
    private val consumers = mutableListOf<MessageConsumer<*>>()
    private val stopMutex = Mutex()
    @Volatile private var stopping = false

    suspend fun registerRemoteHandlers() {
        consumers += vertx.eventBus().coConsumer<JsonObject>(EventBusAddress.addSubscriptionAddr(currentNodeId), requestJob
        ) { message ->
            handleRemoteMessage(
                message,
                { clientId, topicFilter, nodeId, owner ->
                    treeManager.addSubscription(clientId, topicFilter, nodeId, owner)
                },
                buildForwardAddr = { targetNode ->
                    EventBusAddress.addSubscriptionAddr(targetNode)
                }
            )
        }

        consumers += vertx.eventBus().coConsumer<JsonObject>(
          EventBusAddress.removeSubscriptionAddr(currentNodeId), requestJob
        ) { message ->
            handleRemoteMessage(
                message,
                { clientId, topicFilter, nodeId, owner ->
                    treeManager.removeSubscription(clientId, topicFilter, nodeId, owner)
                },
                buildForwardAddr = { targetNode ->
                    EventBusAddress.removeSubscriptionAddr(targetNode)
                }
            )
        }

        consumers += vertx.eventBus().coConsumer<String>(
            EventBusAddress.findSubscribersAddr(currentNodeId), requestJob
        ) { message ->
            if (stopping) {
                message.fail(503, "Subscription sharding is stopping")
                return@coConsumer
            }
            if (treeManager.readyRouting() == null) {
                message.fail(503, "Shard subscriptions are being rebuilt")
                return@coConsumer
            }
            try {
                val topic = message.body()
                val subscribers = treeManager.findSubscribers(topic)
                val jsonResult = JsonObject()
                subscribers.forEach { (nodeId, clientIds) ->
                    jsonResult.put(nodeId, clientIds.toList())
                }
                message.reply(jsonResult)
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                logger.error("Error finding subscribers for topic: ${message.body()}", e)
                message.fail(EventBusResponse.INTERNAL_ERROR, e.message)
            }
        }
        consumers.forEach { it.completion().coAwait() }
    }

    suspend fun stop() = withContext(NonCancellable) {
        stopping = true
        stopMutex.withLock {
            val failures = mutableListOf<Throwable>()
            consumers.forEach { consumer ->
                runCatching { consumer.unregister().coAwait() }.onFailure { failures.add(it) }
            }
            consumers.clear()
            requestJob.cancelAndJoin()
            if (failures.isNotEmpty()) {
                throw IllegalStateException("Failed to unregister sharding consumers", failures.first()).apply {
                    failures.drop(1).forEach { addSuppressed(it) }
                }
            }
        }
    }

    suspend fun handleRemoteMessage(
        message: Message<JsonObject>,
        handleSubscription: suspend (clientId: String, topicFilter: String, nodeId: String, owner: SessionOwner) -> Pair<Boolean, String?>,
        buildForwardAddr: (targetNode: String) -> String
    ) {
        if (stopping) {
            message.fail(503, "Subscription sharding is stopping")
            return
        }
        val request = message.body()
        val clientId = request.getString(ShardingConstants.CLIENT_ID)
        val topicFilter = request.getString(ShardingConstants.TOPIC_FILTER)
        val nodeId = request.getString(ShardingConstants.NODE_ID) // 订阅者所在节点
        if (clientId.isNullOrEmpty() || topicFilter.isNullOrEmpty() || nodeId.isNullOrEmpty()) {
            message.fail(400, "Subscription requires clientId, topicFilter and nodeId")
            return
        }
        val owner = runCatching {
            SessionOwnerJson.decode(requireNotNull(request.getJsonObject(ShardingConstants.SESSION_OWNER)))
                .also { require(it.clientId == clientId && it.nodeId == nodeId) }
        }.getOrElse {
            message.fail(400, "Invalid subscription SessionOwner")
            return
        }

        val (success, targetNode) = try {
            handleSubscription(clientId, topicFilter, nodeId, owner)
        } catch (failure: StaleSessionOwnerException) {
            message.fail(409, "Subscription owner is no longer current")
            return
        }
        if (success) { // 本地节点，添加成功
            // 本地节点处理成功
            message.replySuccess(
                data = JsonObject()
                  .put("targetNodeId", currentNodeId)
                  .put("clientId", clientId)
                  .put("topicFilter", topicFilter)
            )
        } else { // 转发到目标节点
            if (targetNode == null) {
                message.replyFailure(
                    code = EventBusResponse.TARGET_NOT_FOUND,
                    reason = "Target node not found for topic: $topicFilter"
                )
            } else {
                val forwardResult = forwardMessage(buildForwardAddr(targetNode), request)
                if (forwardResult.success) {
                    // 转发成功,返回转发后的结果
                    message.replySuccess(
                        data = forwardResult.data,
                        metadata = mapOf(
                            "forwarded" to true,
                            "targetNodeId" to targetNode
                        )
                    )
                } else {
                    // 转发失败
                    message.replyFailure(
                        code = EventBusResponse.FORWARD_FAILED,
                        reason = "Failed to forward to node: $targetNode",
                        retryable = forwardResult.isRetryable()
                    )
                }
            }
        }
    }

    suspend fun forwardMessage(
        busAddress: String,
        message: JsonObject,
        maxRetries: Int = 2,
        timeoutMs: Long = 2000
    ): EventBusResponse {
        val topicFilter = message.getString("topicFilter")
        var lastError: EventBusResponse? = null

        repeat(maxRetries) { attempt ->
            try {
                val deliveryOptions = DeliveryOptions().setSendTimeout(timeoutMs)
                val response = vertx.eventBus()
                    .request<JsonObject>(busAddress, message, deliveryOptions)
                    .coAwait()

                val parsedResponse = EventBusResponse.fromJsonObject(response.body())
                if (parsedResponse.success) {
                    return parsedResponse
                }

                lastError = parsedResponse
                logger.warn("Forward topicFilter: $topicFilter to $busAddress failed (attempt: ${attempt + 1}): ${parsedResponse.error?.reason}")
            } catch (e: ReplyException) {
                logger.error("EventBus error forwarding topicFilter: $topicFilter to $busAddress (attempt: ${attempt + 1})", e)
                lastError = EventBusResponse.fromReplyException(e)
                // 如果是不可重试的错误,直接返回
                if (lastError.error?.retryable == false) {
                    return lastError
                }
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                logger.error(
                    "Unexpected error forwarding topicFilter: $topicFilter to $busAddress (attempt: ${attempt + 1})",
                    e
                )
                lastError = EventBusResponse.fromException(e, EventBusResponse.FORWARD_FAILED)
            }
        }

        return lastError ?: EventBusResponse.failure(
            code = EventBusResponse.FORWARD_FAILED,
            reason = "Failed to forward after $maxRetries attempts",
            retryable = false
        )
    }

}

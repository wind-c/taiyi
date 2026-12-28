package com.wind.taiyi.verticles.sharding.handler

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.SessionOwnerJson
import kotlinx.coroutines.CancellationException
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.sharding.ShardingConstants
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.MqttUnsubscribeMessage

class UnsubscribeShardingHandler(
    private val vertx: Vertx,
    private val shardingKeyGenerator: ShardingKeyGenerator,
    private val consistentHasher: ConsistentHasher
) : StepHandler<MqttUnsubscribeMessage>() {

    override suspend fun handle(context: ChainContext<MqttUnsubscribeMessage>, next: suspend () -> Unit) {
        val client = requireNotNull(context.client)
        val owner = requireNotNull(client.sessionOwner) { "Unsubscription requires the current SessionOwner" }
        val message = context.message
        val validTopics = requireNotNull(context.getAttribute<Set<String>>("validTopics"))
        // 遍历合法取消topic，执行移除逻辑
        validTopics.forEach { topicFilter ->
            val shardKey = shardingKeyGenerator.generateShardKey(topicFilter)
            consistentHasher.getNode(shardKey)?.let { targetNodeId ->
                val request = JsonObject(
                    mapOf(
                        ShardingConstants.TOPIC_FILTER to topicFilter,
                        ShardingConstants.CLIENT_ID to client.clientId,
                        ShardingConstants.NODE_ID to owner.nodeId,
                        ShardingConstants.SESSION_OWNER to SessionOwnerJson.encode(owner)
                    )
                )

                // 使用 request() 替代 send(),并处理响应
                val response = sendUnsubscribeRequest(
                    address = EventBusAddress.removeSubscriptionAddr(targetNodeId),
                    request = request,
                    topicFilter = topicFilter
                )

                if (response.success) {
                    debug(client.clientId, "Unsubscribe message: ${message.messageId()} sent to sharding node $targetNodeId successfully")
                } else {
                    logger.warn("Client: ${client.clientId} - Failed to distribute unsubscribe for topic: $topicFilter " +
                        "(error: ${response.error?.reason})"
                    )
                }
            } ?: run {
                // 取消订阅项没有被分片，保存到当前节点
            }
        }

        // 继续处理下一个步骤
        next()
    }

    /**
     * 发送取消订阅请求并处理响应
     */
    private suspend fun sendUnsubscribeRequest(
        address: String,
        request: JsonObject,
        topicFilter: String,
        timeoutMs: Long = 2000
    ): EventBusResponse {
        return try {
            val deliveryOptions = DeliveryOptions().setSendTimeout(timeoutMs)
            val reply = vertx.eventBus()
              .request<JsonObject>(address, request, deliveryOptions)
              .coAwait()
            EventBusResponse.fromJsonObject(reply.body())
        } catch (e: ReplyException) {
            logger.error("EventBus error for topic: $topicFilter to $address", e)
            EventBusResponse.fromReplyException(e)
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.error("Unexpected error for topic: $topicFilter to $address", e)
            EventBusResponse.fromException(e, EventBusResponse.INTERNAL_ERROR)
        }
    }
}

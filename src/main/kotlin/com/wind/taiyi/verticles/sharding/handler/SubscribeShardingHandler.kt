package com.wind.taiyi.verticles.sharding.handler

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.SessionOwnerJson
import kotlinx.coroutines.CancellationException
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeChainContext
import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.sharding.ShardingConstants
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.MqttSubscribeMessage

class SubscribeShardingHandler(
    private val vertx: Vertx,
    private val shardingKeyGenerator: ShardingKeyGenerator,
    private val consistentHasher: ConsistentHasher
) : StepHandler<MqttSubscribeMessage>() {

    internal override val runsBeforeDefaultTail: Boolean get() = true

    override suspend fun handle(context: ChainContext<MqttSubscribeMessage>, next: suspend () -> Unit) {
        context as SubscribeChainContext
        val client = requireNotNull(context.client)
        val message = context.message
        val owner = requireNotNull(client.sessionOwner) { "Subscription requires the current SessionOwner" }
        val validSubs = context.validSubscriptions

        info(client.clientId, "SubscribeShardingHandler invoked for ${validSubs.size} subscriptions")

        for (subscription in validSubs) {
            val topicFilter = subscription.topicName()
            val shardKey = shardingKeyGenerator.generateShardKey(topicFilter)
            val targetNodeId = consistentHasher.getNode(shardKey)
            
            info(client.clientId, "Topic $topicFilter -> shardKey=$shardKey -> targetNodeId=$targetNodeId, nodeId=${Application.nodeId}")
            
            if (targetNodeId != null) {
                val request = JsonObject(
                    mapOf(
                        ShardingConstants.TOPIC_FILTER to topicFilter,
                        ShardingConstants.CLIENT_ID to client.clientId,
                        ShardingConstants.NODE_ID to owner.nodeId,
                        ShardingConstants.SESSION_OWNER to SessionOwnerJson.encode(owner)
                    )
                )

                val response = sendSubscriptionRequest(
                    address = EventBusAddress.addSubscriptionAddr(targetNodeId),
                    request = request,
                    topicFilter = topicFilter
                )

                if (response.success) {
                    info(client.clientId, "Subscribe message: ${message.messageId()} sent to sharding node $targetNodeId successfully")
                    if (response.metadata?.get("forwarded") == true) {
                        val forwardedTo = response.metadata["targetNodeId"]
                        info(client.clientId, "Subscription was forwarded to node: $forwardedTo")
                    }
                    continue
                }
                logger.warn("Client: ${client.clientId} - Failed to distribute subscription for topic: $topicFilter " +
                    "(error code: ${response.error?.code}, reason: ${response.error?.reason})")
            } else {
                logger.warn("Client: ${client.clientId} - No shard owner for topic: $topicFilter")
            }
            // The session owns the stored subscription. Reconnect can recover it without a false SUBACK.
            context.terminate()
            client.closeEndpoint()
            return
        }

        next()
    }

    private suspend fun sendSubscriptionRequest(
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

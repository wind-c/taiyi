package com.wind.taiyi.storage

import com.wind.taiyi.Application
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.impl.MqttTopicSubscriptionImpl

/**
 * Subscription storage interface
 * Defines MQTT subscription relationship operations including add/remove/query, node matching, and cache optimization, adapted for subscription management in distributed scenarios
 */
interface SubscriptionStorage {

    /**
     * Add subscription relationship
     * Returns after the storage mutation completes; storage failures are propagated.
     * @param clientId Subscription client ID
     * @param subscription MQTT subscription object (including topic filter, QoS and other configurations)
     */
    fun addSubscription(clientId: String, subscription: MqttTopicSubscription)

    /**
     * Add multiple subscription relationships
     * Returns after the storage mutations complete; failures may leave a partial batch and are propagated.
     * @param clientId Subscription client ID
     * @param subs List of MQTT subscription objects (including topic filter, QoS and other configurations)
     */
    fun batchAddSubscriptions(clientId: String, subs: List<MqttTopicSubscription>)

    /**
     * Remove subscription for specified topic of specified client
     * Returns after the deletion completes; storage failures are propagated.
     * @param clientId Subscription client ID
     * @param topicFilter Topic filter to be removed
     */
    fun removeSubscription(clientId: String, topicFilter: String)

    /**
     * Remove all subscription relationships for specified client
     * @param clientId Subscription client ID
     */
    fun removeSubscriptionsByClient(clientId: String)

    /**
     * Get node ID set corresponding to subscriptions based on exact topic
     * @param topic Exact matching topic (no wildcards)
     * @return Set of all node IDs that subscribe to this topic, returns empty set if no match
     */
    fun getNodeIdsByTopic(topic: String): Set<String>

    /**
     * Get all subscription relationships for specified client ID
     * @param clientId Client ID
     * @return List of subscription records for this client, returns empty list if no subscriptions
     */
    fun getSubscriptionsByClient(clientId: String): List<SubscriptionRecord>

    /**
     * Get all subscription relationships on specified node ID
     * @param nodeId Node ID
     * @return List of subscription records for this node, returns empty list if no subscriptions
     */
    fun getSubscriptionsByNode(nodeId: String): List<SubscriptionRecord>

    /**
     * Get all subscription relationships on specified node ID, aggregate clientIds for subscriptions with same topicFilter and nodeId
     * @param localNodeId Node ID
     * @return List of all subscription records under this node, returns empty list if no subscriptions
     */
    fun getSubscriptionsByTopicNode(localNodeId: String): List<SubscriptionAggInfo>

    /**
     * Get all subscription relationships
     * @return Map from topic filter to every client ID subscribing to that filter
     */
    fun getAllSubscriptions(): Map<String, Set<String>>

    /**
     * Get all shard keys
     * @return Set of all shard keys, returns empty set if no subscriptions
     */
    fun getAllShardKeys(): Set<String>

    /**
     * Get all subscription relationships under specified shard key
     * @param shardKey Shard key
     * @return List of all subscription records under this shard key, returns empty list if no subscriptions
     */
    fun getSubscriptionsByShardKey(shardKey: String): List<SubscriptionRecord>

    /**
     * Get all subscription relationships under specified shard key, aggregate clientIds for subscriptions with same topicFilter and nodeId
     * @param shardKey Shard key
     * @return List of all subscription records under this shard key, returns empty list if no subscriptions
     */
    fun getSubscriptionsAggByShardKey(shardKey: String): List<SubscriptionAggInfo>

}

data class SubscriptionRecord(
    val id: String,
    val clientId: String,
    val topicFilter: String,
    val qos: Int,
    val nodeId: String,
    val shardKey: String,
    val noLocal: Boolean = false,           // MQTT 5.0: Do not receive messages published by oneself
    val retainAsPublished: Boolean = false, // MQTT 5.0: Keep original retain flag
    val retainHandling: Int = 0,            // MQTT 5.0: Retain handling method
    val createdAt: Long = System.currentTimeMillis(),
    val sessionOwner: SessionOwner? = null,
    val subscriptionIdentifier: Int? = null
) {
    companion object {
        fun from(clientId: String, subscription: MqttTopicSubscription): SubscriptionRecord {
            return SubscriptionRecord(
                id = generateId(clientId, subscription.topicName()),
                clientId = clientId,
                topicFilter = subscription.topicName(),
                qos = subscription.qualityOfService().value(),
                nodeId = Application.nodeId,
                shardKey = generateShardKey(subscription.topicName()),
                noLocal = subscription.subscriptionOption()?.isNoLocal?: false,
                retainAsPublished = subscription.subscriptionOption()?.isRetainAsPublished?: false,
                retainHandling = subscription.subscriptionOption()?.retainHandling()?.value()?: 0
            )
        }

        fun generateId(clientId: String, topicFilter: String): String {
            return "$clientId:$topicFilter"
        }

        fun generateShardKey(topicFilter: String): String {
            return Application.shardKeyGenerator.generateShardKey(topicFilter) ?: ""
        }
    }

    fun to(): MqttTopicSubscription {
        return MqttTopicSubscriptionImpl(
            topicFilter,
            MqttSubscriptionOption(
                MqttQoS.valueOf(qos),
                noLocal,
                retainAsPublished,
                MqttSubscriptionOption.RetainedHandlingPolicy.valueOf(retainHandling)
            )
        )
    }
}

data class SubscriptionAggInfo(
    val topicFilter: String,
    val nodeId: String,
    val clientIds: MutableSet<String>,
    val clientOwners: MutableMap<String, SessionOwner> = mutableMapOf()
) {
    // These groups live in a Set while their membership changes.
    override fun equals(other: Any?): Boolean = other is SubscriptionAggInfo &&
        topicFilter == other.topicFilter && nodeId == other.nodeId
    override fun hashCode(): Int = 31 * topicFilter.hashCode() + nodeId.hashCode()
}

package com.wind.taiyi.storage

import io.vertx.mqtt.MqttTopicSubscription
import com.wind.taiyi.utils.TopicMatcher

/** Routing views of the owned session source; legacy writes cannot bypass its owner fence. */
class OwnedSubscriptionStorage(private val sessions: OwnedSessionStorage) : SubscriptionStorage {
    private fun legacyWrite(): Nothing = throw UnsupportedOperationException("Subscriptions require the current SessionOwner")
    override fun addSubscription(clientId: String, subscription: MqttTopicSubscription): Unit = legacyWrite()
    override fun batchAddSubscriptions(clientId: String, subs: List<MqttTopicSubscription>): Unit = legacyWrite()
    override fun removeSubscription(clientId: String, topicFilter: String): Unit = legacyWrite()
    override fun removeSubscriptionsByClient(clientId: String): Unit = legacyWrite()

    override fun getNodeIdsByTopic(topic: String): Set<String> = sessions.currentSubscriptions()
        .filter { TopicMatcher.matches(it.topicFilter, topic) }.mapTo(mutableSetOf()) { it.nodeId }
    override fun getSubscriptionsByClient(clientId: String): List<SubscriptionRecord> =
        sessions.currentSubscriptions(clientId = clientId, onlineOnly = false)
    override fun getSubscriptionsByNode(nodeId: String): List<SubscriptionRecord> =
        sessions.currentSubscriptions(nodeId = nodeId)
    override fun getSubscriptionsByTopicNode(localNodeId: String): List<SubscriptionAggInfo> =
        aggregate(sessions.currentSubscriptions().filter { it.nodeId != localNodeId })
    override fun getAllSubscriptions(): Map<String, Set<String>> = sessions.currentSubscriptions()
        .groupBy { it.topicFilter }.mapValues { (_, records) -> records.mapTo(mutableSetOf()) { it.clientId } }
    override fun getAllShardKeys(): Set<String> = sessions.currentSubscriptions().mapTo(mutableSetOf()) { it.shardKey }
    override fun getSubscriptionsByShardKey(shardKey: String): List<SubscriptionRecord> =
        sessions.currentSubscriptions(shardKey = shardKey)
    override fun getSubscriptionsAggByShardKey(shardKey: String): List<SubscriptionAggInfo> =
        aggregate(getSubscriptionsByShardKey(shardKey))

    private fun aggregate(records: List<SubscriptionRecord>): List<SubscriptionAggInfo> =
        records.groupBy { it.topicFilter to it.nodeId }.map { (key, subscriptions) ->
            SubscriptionAggInfo(key.first, key.second,
                subscriptions.mapTo(mutableSetOf()) { it.clientId },
                subscriptions.mapNotNull { record -> record.sessionOwner?.let { record.clientId to it } }.toMap().toMutableMap())
        }
}

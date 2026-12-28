package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.common.TopicFilterTree
import com.wind.taiyi.common.TopicTreeStats
import com.wind.taiyi.storage.StorageManager
import io.vertx.core.internal.logging.LoggerFactory
import kotlin.collections.iterator

class RuleTopicFilterTree(val storageManager: StorageManager) {
    private val logger = LoggerFactory.getLogger(RuleTopicFilterTree::class.java)
    private val topicTree = TopicFilterTree<String>() // Use Rule ID as subscriber

    fun subscribe(ruleId: String, topicFilter: String): Boolean {
        topicTree.addSubscription(topicFilter, ruleId)
            .also{ success ->
                if (!success) {
                    logger.warn("Rule $ruleId repeatedly binds to topic filter: $topicFilter")
                }
            }
        // Adding topicFilter to the local tree is always successful
        return true
    }

    fun unsubscribe(ruleId: String, topicFilter: String): Boolean {
        topicTree.removeSubscription(topicFilter, ruleId)
            .also { success ->
                if (!success) {
                    logger.warn("Rule $ruleId unbinds from non-existent topic filter: $topicFilter")
                }
            }
        // Removing topicFilter from the local tree is always successful
        return true
    }

    fun findMatches(topic: String): MutableMap<String, MutableList<String>> {
        return topicTree.findMatchingSubscribers1(topic)
    }

    /**
     * Rebuild the rule tree, used to restore rule relationships after node restart
     */
    fun rebuildTopicTree() {
        val rules = storageManager.ruleStorage.getAllEnabledRules()
        for (rule in rules) {
            if (rule.eventType.usesTopicFilter) {
                topicTree.addSubscription(rule.topicFilter, rule.ruleId)
            }
        }
    }

    fun getTreeStatistics(): TopicTreeStats {
        return topicTree.getStats()
    }

    /**
     * Drop all local rule subscriptions. Used when the whole rule set is reloaded
     * after a cluster-wide configuration change.
     */
    fun clear() {
        topicTree.clear()
    }

}

package com.wind.taiyi.storage

data class SubscribeAclRule(
    val clientId: String,
    val topicPattern: String,
    val allowed: Boolean,
    val createdAt: Long = System.currentTimeMillis(),
    val id: String? = null,
)

/**
 * Subscribe ACL storage interface
 * Defines management and verification operations for client subscription permission rules
 */
interface SubscribeAclStorage {
    /**
     * Save subscription ACL rule
     * @param rule ACL rule
     */
    fun saveAclRule(rule: SubscribeAclRule)

    /**
     * Get ACL rule for specified client and topic pattern
     * @param clientId Client ID
     * @param topicPattern Topic pattern
     * @return ACL rule, returns null if not exists
     */
    fun getAclRule(clientId: String, topicPattern: String): SubscribeAclRule?

    /**
     * Remove ACL rule for specified client and topic pattern
     * @param clientId Client ID
     * @param topicPattern Topic pattern
     * @return Whether deletion was successful
     */
    fun removeAclRule(clientId: String, topicPattern: String): Boolean

    /**
     * Remove specified ACL rule
     * @param id Rule ID
     * @return Whether deletion was successful
     */
    fun removeAclRuleById(id: String): Boolean

    /**
     * Update ACL rule for specified client and topic pattern
     * @param clientId Client ID
     * @param topicPattern Topic pattern
     * @param allowed Whether subscription is allowed
     * @return Whether update was successful
     */
    fun updateAclRule(clientId: String, topicPattern: String, allowed: Boolean): Boolean

    /**
     * Update ACL rule by rule ID
     * @param id Rule ID
     * @param allowed Whether subscription is allowed
     * @return Whether update was successful
     */
    fun updateAclRuleById(id: String, allowed: Boolean): Boolean

    /**
     * Get all ACL rules for specified client
     * @param clientId Client ID
     * @return ACL rules map (key: topic pattern, value: rule)
     */
    fun getClientAclRules(clientId: String): Map<String, SubscribeAclRule>

    /**
     * Get all subscription ACL rules for specified client (simplified version)
     * @param clientId Client unique identifier
     * @return ACL rules list, each element is Pair<topicPattern, allowed>
     */
    fun getSimpleAclRulesByClient(clientId: String): List<Pair<String, Boolean>>

    /**
     * Get all subscription ACL rules
     * @return All ACL rules
     */
    fun getAllAclRules(): List<SubscribeAclRule>
}

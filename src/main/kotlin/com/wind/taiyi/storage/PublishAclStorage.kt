package com.wind.taiyi.storage

data class PublishAclRule(
    val clientId: String,
    val topicPattern: String,
    val allowed: Boolean,
    val createdAt: Long = System.currentTimeMillis(),
    val id: String? = null,
)

/**
 * Publish ACL storage interface
 * Defines permission management operations for clients publishing messages to topics
 */
interface PublishAclStorage {

    /**
     * Save publish ACL rule
     * @param rule ACL rule object
     */
    fun saveAclRule(rule: PublishAclRule)

    /**
     * Get ACL rule for specified client and topic pattern
     * @param clientId Client unique identifier
     * @param topicPattern Topic pattern
     * @return Matching ACL rule, returns null if not exists
     */
    fun getAclRule(clientId: String, topicPattern: String): PublishAclRule?

    /**
     * Remove ACL rule for specified client and topic pattern
     * @param clientId Client unique identifier
     * @param topicPattern Topic pattern
     * @return Removal result: true indicates rule exists and was successfully deleted, false indicates rule does not exist
     */
    fun removeAclRule(clientId: String, topicPattern: String): Boolean

    /**
     * Update ACL rule for specified client and topic pattern
     * @param clientId Client unique identifier
     * @param topicPattern Topic pattern
     * @param allowed New permission value
     * @return Update result: true indicates rule exists and was successfully updated, false indicates rule does not exist
     */
    fun updateAclRule(clientId: String, topicPattern: String, allowed: Boolean): Boolean

    /**
     * Update ACL rule by rule ID
     * @param id Rule ID
     * @param allowed Whether publishing is allowed
     * @return Whether update was successful
     */
    fun updateAclRuleById(id: String, allowed: Boolean): Boolean

    /**
     * Get all publish ACL rules for specified client
     * @param clientId Client unique identifier
     * @return ACL rules map: key is rule storage key, value is rule object
     */
    fun getClientAclRules(clientId: String): Map<String, PublishAclRule>

    /**
     * Get all publish ACL rules for specified client (simplified version)
     * @param clientId Client unique identifier
     * @return ACL rules list: each element is Pair<topicPattern, allowed>
     */
    fun getSimpleAclRulesByClient(clientId: String): List<Pair<String, Boolean>>

    /**
     * Get all publish ACL rules
     * Query, materialization and record conversion failures propagate to the caller.
     * @return List of all ACL rules; empty only after a successful read with no rules
     */
    fun getAllAclRules(): List<PublishAclRule>
}

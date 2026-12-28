package com.wind.taiyi.storage

import com.wind.taiyi.common.InflightMessage

/**
 * Inflight message storage interface
 * Used to manage unacknowledged messages by clients (Inflight Messages)
 */
interface InflightMessageStorage {

    // Positive cache keys retain the existing outbound format. Negative keys
    // form a disjoint inbound namespace; MQTT packet identifiers remain positive.
    fun saveInboundQos2Message(clientId: String, message: InflightMessage): Boolean {
        require(message.messageId in 1..65535)
        return saveInflightMessage(clientId, -message.messageId, message)
    }

    fun getInboundQos2Message(clientId: String, messageId: Int): InflightMessage? {
        require(messageId in 1..65535)
        return getInflightMessage(clientId, -messageId)
    }

    fun removeInboundQos2Message(clientId: String, messageId: Int): Boolean {
        require(messageId in 1..65535)
        return removeInflightMessage(clientId, -messageId)
    }

    /**
     * Save inflight message
     * @param clientId Client ID
     * @param messageId storage key: positive for outbound; inbound uses the dedicated methods above
     * @param inflightMessage Inflight message object
     */
    fun saveInflightMessage(clientId: String, messageId: Int, inflightMessage: InflightMessage): Boolean

    /**
     * Get specified inflight message
     * @param clientId Client ID
     * @param messageId Message ID
     * @return Inflight message object, returns null if not exists
     */
    fun getInflightMessage(clientId: String, messageId: Int): InflightMessage?

    /**
     * Remove specified inflight message
     * @param clientId Client ID
     * @param messageId Message ID
     * @return Returns true if message exists and is successfully deleted, otherwise returns false
     */
    fun removeInflightMessage(clientId: String, messageId: Int): Boolean

    /**
     * Get outbound in-flight messages for a client; excludes the reserved inbound namespace.
     * @param clientId Client ID
     * @return List of inflight messages
     */
    fun getInflightMessagesByClient(clientId: String): List<InflightMessage>

    /** Detect accepted inbound exchanges without loading or scanning the packet identifier space. */
    fun hasInboundQos2Messages(clientId: String): Boolean

    /**
     * Remove all inflight messages for a client
     * @param clientId Client ID
     */
    fun removeInflightMessagesByClient(clientId: String)

    /** Refreshing outbound state must preserve independently accepted inbound exchanges. */
    fun removeOutboundInflightMessagesByClient(clientId: String) {
        getInflightMessagesByClient(clientId).forEach { removeInflightMessage(clientId, it.messageId) }
    }
}

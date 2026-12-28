package com.wind.taiyi.storage

import com.wind.taiyi.common.ClientSession
import com.wind.taiyi.common.TimeConstant

/**
 * Session storage interface, defines basic operations for MQTT sessions
 */
interface SessionStorage {

    /**
     * Save session
     * @param clientId Client unique identifier
     * @param session Cache session object to be saved
     */
    fun saveSession(clientId: String, session: CachedSession)

    /**
     * Batch save session
     * @param sessions Cache session objects to be saved
     */
    fun batchSaveSession( sessions: Map<String, CachedSession>)

    /**
     * Get session
     * @param clientId Client unique identifier
     * @return Cached session object, returns null if not exists
     */
    fun getSession(clientId: String): CachedSession?

    /**
     * Remove session
     * @param clientId Client unique identifier
     * @return Returns true if session exists and is successfully deleted, otherwise returns false
     */
    fun removeSession(clientId: String): Boolean

    /**
     * Check if session exists
     * @param clientId Client unique identifier
     * @return Returns true if session exists, otherwise returns false
     */
    fun existsSession(clientId: String): Boolean

    /**
     * Get all sessions
     * @return Map containing all sessions, key is clientId, value is corresponding CachedSession
     */
    fun getAllSessions(): Map<String, CachedSession>
}

data class CachedSession(
    val topicAlias: MutableMap<Int, String> = mutableMapOf(),
    val subscriptionIds: MutableMap<String, Int> = mutableMapOf(),
    val createdAt: Long = System.currentTimeMillis(),
    var lastAccessTime: Long = System.currentTimeMillis(),
    val expiryInterval: Int = TimeConstant.SESSION_EXPIRY_INTERVAL
) {
    companion object {
        fun fromSession(clientSession: ClientSession): CachedSession {
            return CachedSession(
                topicAlias = clientSession.topicAlias.toMutableMap(),
                subscriptionIds = clientSession.subscriptionIds.toMutableMap(),
                createdAt = clientSession.createdAt,
                lastAccessTime = clientSession.lastAccessTime,
                expiryInterval = clientSession.expiryInterval
            )
        }
    }

    fun toSession(): ClientSession {
        return ClientSession(
            topicAlias = this.topicAlias.toMutableMap(),
            subscriptionIds = this.subscriptionIds.toMutableMap(),
            createdAt = this.createdAt,
            lastAccessTime = this.lastAccessTime,
            expiryInterval = this.expiryInterval
        )
    }

}
